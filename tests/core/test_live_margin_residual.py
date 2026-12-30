"""Unit tests for below-minimum Kraken Spot margin residual close policy."""

from dataclasses import replace
from decimal import Decimal
from typing import Literal
from typing import TypedDict
from typing import Unpack
from typing import cast

import pytest

from snapper.core.live_margin_residual import LIVE_MARGIN_RESIDUAL_AMBIGUOUS_OWNERSHIP
from snapper.core.live_margin_residual import LIVE_MARGIN_RESIDUAL_CAPABILITY_UNAVAILABLE
from snapper.core.live_margin_residual import LIVE_MARGIN_RESIDUAL_LIMITS_UNAVAILABLE
from snapper.core.live_margin_residual import LIVE_MARGIN_RESIDUAL_MULTIPLE_POSITIONS
from snapper.core.live_margin_residual import LIVE_MARGIN_RESIDUAL_OPPOSITE_SIDE_OPEN
from snapper.core.live_margin_residual import LIVE_MARGIN_RESIDUAL_ORDER_TYPE_UNSUPPORTED
from snapper.core.live_margin_residual import LIVE_MARGIN_RESIDUAL_OUTSTANDING_EXIT
from snapper.core.live_margin_residual import LIVE_MARGIN_RESIDUAL_POSITION_MISMATCH
from snapper.core.live_margin_residual import LIVE_MARGIN_RESIDUAL_QUANTITY_MISMATCH
from snapper.core.live_margin_residual import LIVE_MARGIN_RESIDUAL_STALE_SNAPSHOT
from snapper.core.live_margin_residual import BelowMinMarginClosePin
from snapper.core.live_margin_residual import MarginOpenPosition
from snapper.core.live_margin_residual import MarginResidualLimits
from snapper.core.live_margin_residual import MarginResidualOrderRequest
from snapper.core.live_margin_residual import MarginResidualOwnership
from snapper.core.live_margin_residual import MarginResidualSafetyState
from snapper.core.live_margin_residual import evaluate_below_min_margin_close
from snapper.core.live_margin_residual import parse_kraken_open_positions

_LIMITS = MarginResidualLimits(
    min_order_size=Decimal("0.00005"),
    min_notional=Decimal("0.50"),
    quantity_step=Decimal("0.00000001"),
)


def _short_pos(
    position_id: str = "P1",
    ordertxid: str = "O-SHORT-1",
    volume: str = "0.00003",
    closed: str = "0",
    status: str = "open",
) -> MarginOpenPosition:
    """Build a short BTC-EUR margin open position."""
    return MarginOpenPosition(
        position_id=position_id,
        ordertxid=ordertxid,
        instrument="BTC-EUR",
        side="sell",
        volume=Decimal(volume),
        closed=Decimal(closed),
        status=status,
    )


def _long_pos(
    position_id: str = "P2",
    ordertxid: str = "O-LONG-1",
    volume: str = "0.00003",
    closed: str = "0",
    status: str = "open",
) -> MarginOpenPosition:
    """Build a long BTC-EUR margin open position."""
    return MarginOpenPosition(
        position_id=position_id,
        ordertxid=ordertxid,
        instrument="BTC-EUR",
        side="buy",
        volume=Decimal(volume),
        closed=Decimal(closed),
        status=status,
    )


class _OrderOverrides(TypedDict, total=False):
    """Optional overrides for candidate margin close orders."""

    order_type: str
    price: str | None
    leverage: int | None
    reduce_only: bool
    post_only: bool
    expected_strategy_id: str | None
    expected_opening_ordertxid: str | None
    expected_owner_strategy: tuple[str | None] | None
    explicit_below_min: bool


class _StateOverrides(TypedDict, total=False):
    """Optional overrides for venue safety state."""

    snapshot_fresh: bool
    snapshot_account_matches: bool
    venue_positions_available: bool
    has_open_venue_orders_on_pair: bool
    has_unreadable_venue_orders_on_pair: bool
    has_sibling_reservations_on_pair: bool
    has_unresolved_order_guards_on_pair: bool
    has_contradicted_orders_on_pair: bool
    limits: MarginResidualLimits | None
    mark_price: Decimal | None
    venue_volume_zero_supported: bool


def _order(
    side: Literal["buy", "sell"] = "buy",
    quantity: str = "0.00003",
    **overrides: Unpack[_OrderOverrides],
) -> MarginResidualOrderRequest:
    """Build a candidate closing order request."""
    price = overrides.get("price")
    return MarginResidualOrderRequest(
        instrument="BTC-EUR",
        side=side,
        order_type=overrides.get("order_type", "market"),
        quantity=Decimal(quantity),
        price=None if price is None else Decimal(price),
        leverage=overrides.get("leverage", 2),
        reduce_only=overrides.get("reduce_only", True),
        post_only=overrides.get("post_only", False),
        expected_strategy_id=overrides.get("expected_strategy_id"),
        expected_opening_ordertxid=overrides.get("expected_opening_ordertxid"),
        expected_owner_strategy=overrides.get("expected_owner_strategy"),
        explicit_below_min=overrides.get("explicit_below_min", False),
    )


def _ownership(
    local_position: str = "-0.00003",
    *,
    owned_order_ids: frozenset[str] = frozenset({"O-SHORT-1"}),
    owner_strategies: frozenset[str | None] = frozenset({"manual_once"}),
    local_pool_financing: Literal["flat", "spot", "margin", "unknown", "conflict"] = "margin",
    local_position_behind_fills: bool = False,
) -> MarginResidualOwnership:
    """Build durable local ownership evidence."""
    return MarginResidualOwnership(
        owned_order_ids=owned_order_ids,
        owner_strategies=owner_strategies,
        local_position=Decimal(local_position),
        local_pool_financing=local_pool_financing,
        local_position_behind_fills=local_position_behind_fills,
    )


def _state(
    positions: tuple[MarginOpenPosition, ...] | None = None,
    **overrides: Unpack[_StateOverrides],
) -> MarginResidualSafetyState:
    """Build fresh venue safety state."""
    return MarginResidualSafetyState(
        snapshot_fresh=overrides.get("snapshot_fresh", True),
        snapshot_account_matches=overrides.get("snapshot_account_matches", True),
        venue_positions_available=overrides.get("venue_positions_available", True),
        venue_positions=(_short_pos(),) if positions is None else positions,
        has_open_venue_orders_on_pair=overrides.get("has_open_venue_orders_on_pair", False),
        has_unreadable_venue_orders_on_pair=overrides.get(
            "has_unreadable_venue_orders_on_pair", False
        ),
        has_sibling_reservations_on_pair=overrides.get("has_sibling_reservations_on_pair", False),
        has_unresolved_order_guards_on_pair=overrides.get(
            "has_unresolved_order_guards_on_pair", False
        ),
        has_contradicted_orders_on_pair=overrides.get("has_contradicted_orders_on_pair", False),
        limits=overrides.get("limits", _LIMITS),
        mark_price=overrides.get("mark_price", Decimal("80000")),
        venue_volume_zero_supported=overrides.get("venue_volume_zero_supported", True),
    )


def test_margin_open_position_and_pin_roundtrip_and_validation() -> None:
    """Validate MarginOpenPosition and BelowMinMarginClosePin roundtrip and error guards.

    Given: Valid and malformed ``MarginOpenPosition`` and ``BelowMinMarginClosePin`` documents.
    When: Each model is constructed, serialized, and decoded.
    Then: Valid records roundtrip losslessly while blank, non-finite, or corrupt fields fail closed.
    """
    pos = _long_pos(volume="0.00006", closed="0.00003")
    assert pos.remaining == Decimal("0.00003")
    assert pos.position_side == "long"
    assert MarginOpenPosition.from_document(pos.document()) == pos

    short_pos = _short_pos()
    assert short_pos.position_side == "short"
    assert MarginOpenPosition.from_document(short_pos.document()) == short_pos

    pin = BelowMinMarginClosePin("O-OPEN-1", "acct-a", "strat-1")
    assert BelowMinMarginClosePin.from_document(pin.document()) == pin
    manual_pin = BelowMinMarginClosePin("O-OPEN-1", "acct-a", None)
    assert BelowMinMarginClosePin.from_document(manual_pin.document()) == manual_pin

    with pytest.raises(ValueError, match="opening order"):
        BelowMinMarginClosePin(" ", "acct-a", None)
    with pytest.raises(ValueError, match="owner_strategy_id"):
        BelowMinMarginClosePin("O1", "acct-a", " ")
    with pytest.raises(ValueError, match="Missing owner_strategy_id"):
        BelowMinMarginClosePin.from_document({"opening_ordertxid": "O1", "account_id": "acct-a"})
    with pytest.raises(ValueError, match="Invalid owner_strategy_id"):
        BelowMinMarginClosePin.from_document(
            {"opening_ordertxid": "O1", "account_id": "acct-a", "owner_strategy_id": " "}
        )

    with pytest.raises(ValueError, match="non-blank"):
        MarginOpenPosition(" ", "O1", "BTC-EUR", "buy", Decimal("1"), Decimal("0"))
    with pytest.raises(ValueError, match="side"):
        MarginOpenPosition(
            "P1",
            "O1",
            "BTC-EUR",
            cast(Literal["buy", "sell"], "invalid"),
            Decimal("1"),
            Decimal("0"),
        )
    with pytest.raises(ValueError, match="volume"):
        MarginOpenPosition("P1", "O1", "BTC-EUR", "buy", Decimal("0"), Decimal("0"))
    with pytest.raises(ValueError, match="closed"):
        MarginOpenPosition("P1", "O1", "BTC-EUR", "buy", Decimal("1"), Decimal("2"))
    with pytest.raises(ValueError, match="side"):
        MarginOpenPosition.from_document(pos.document() | {"side": "hold"})
    with pytest.raises(ValueError, match="Invalid volume"):
        MarginOpenPosition.from_document(pos.document() | {"volume": True})
    with pytest.raises(ValueError, match="Invalid volume"):
        MarginOpenPosition.from_document(pos.document() | {"volume": "not-a-number"})
    with pytest.raises(ValueError, match="Invalid volume"):
        MarginOpenPosition.from_document(pos.document() | {"volume": "NaN"})
    with pytest.raises(ValueError, match="Invalid closed"):
        MarginOpenPosition.from_document(pos.document() | {"closed": "-1"})
    with pytest.raises(ValueError, match="positive"):
        MarginOpenPosition.from_document(pos.document() | {"volume": "0"})
    with pytest.raises(ValueError, match="Missing or invalid"):
        MarginOpenPosition.from_document(pos.document() | {"ordertxid": ""})


def test_parse_kraken_open_positions_valid_and_malformed() -> None:
    """Parse Kraken OpenPositions requiring explicit posstatus, vol_closed, and unique IDs.

    Given: Valid ``OpenPositions`` replies and replies missing ``posstatus``/``vol_closed``,
        carrying whitespace-colliding duplicate IDs, unknown pairs, or bad quantities.
    When: ``parse_kraken_open_positions`` decodes each payload.
    Then: Valid entries preserve per-position provenance sorted by ID while every malformed
        or ambiguous reply raises ``ValueError``.
    """

    def resolve(raw: str) -> str | None:
        """Resolve native Kraken pair names to Snapper symbols."""
        return "BTC-EUR" if raw == "XXBTZEUR" else None

    parsed = parse_kraken_open_positions(
        {
            "P2": {
                "ordertxid": "O1",
                "pair": "XXBTZEUR",
                "type": "sell",
                "vol": "0.00003",
                "vol_closed": "0.00001",
                "posstatus": "OPEN",
            },
            "P1": {
                "ordertxid": "O1",
                "pair": "XXBTZEUR",
                "type": "buy",
                "vol": "0.00002",
                "vol_closed": "0",
                "posstatus": "open",
            },
        },
        resolve,
    )
    assert [p.position_id for p in parsed] == ["P1", "P2"]
    assert parsed[0].closed == Decimal("0")
    assert parsed[0].status == "open"
    assert parsed[1].remaining == Decimal("0.00002")

    valid_row = {
        "pair": "XXBTZEUR",
        "type": "buy",
        "ordertxid": "O1",
        "vol": "1",
        "vol_closed": "0",
        "posstatus": "open",
    }
    bad_cases: list[dict[str, object]] = [
        {"": {}},
        {"P1": "not-a-dict"},
        {"P1": valid_row, " P1 ": valid_row},
        {"P1": valid_row | {"pair": "UNKNOWN"}},
        {"P1": valid_row | {"type": "hold"}},
        {"P1": {k: v for k, v in valid_row.items() if k != "ordertxid"}},
        {"P1": {k: v for k, v in valid_row.items() if k != "posstatus"}},
        {"P1": {k: v for k, v in valid_row.items() if k != "vol_closed"}},
        {"P1": valid_row | {"vol_closed": "2"}},
    ]
    for payload in bad_cases:
        with pytest.raises(ValueError):
            parse_kraken_open_positions(payload, resolve)


def test_margin_residual_limits_validation_and_below_minimum() -> None:
    """Validate venue sizing thresholds and below-minimum detection by volume or notional.

    Given: Valid and invalid ``MarginResidualLimits`` thresholds and test quantities/prices.
    When: ``is_below_minimum`` and constructor validation run.
    Then: Non-positive limits raise ``ValueError`` and below-min triggers on size or notional.
    """
    assert _LIMITS.is_below_minimum(Decimal("0.00003"), Decimal("80000")) is True
    assert _LIMITS.is_below_minimum(Decimal("0.00005"), Decimal("5000")) is True
    assert _LIMITS.is_below_minimum(Decimal("0.00005"), Decimal("20000")) is False
    assert _LIMITS.is_below_minimum(Decimal("0.00005"), None) is False

    with pytest.raises(ValueError, match="min_order_size"):
        MarginResidualLimits(Decimal("0"))
    with pytest.raises(ValueError, match="min_notional"):
        MarginResidualLimits(Decimal("1"), min_notional=Decimal("0"))
    with pytest.raises(ValueError, match="quantity_step"):
        MarginResidualLimits(Decimal("1"), quantity_step=Decimal("-1"))


def test_evaluate_approves_both_directions_exact_lattice_and_float_tolerance() -> None:
    """Approve exclusive short/long market closes and allow only strict local float epsilon.

    Given: Exclusive short or long below-min market closes with exact lattice-aligned venue
        and requested quantities, including a local float rounding artifact and step-free limits.
    When: ``evaluate_below_min_margin_close`` evaluates each case.
    Then: Both directions approve ``volume="0"`` carrying ``verified_owner_strategy_id``.
    """
    short_decision = evaluate_below_min_margin_close(
        _order(
            "buy",
            expected_opening_ordertxid="O-SHORT-1",
            expected_owner_strategy=("manual_once",),
        ),
        _ownership("-0.000029999999999999997"),
        _state(),
    )
    assert short_decision.outcome == "approved"
    assert short_decision.use_venue_volume_zero is True
    assert short_decision.verified_quantity == Decimal("0.00003")
    assert short_decision.verified_opening_ordertxid == "O-SHORT-1"
    assert short_decision.verified_owner_strategy_id == "manual_once"
    assert short_decision.incident_required is False

    long_decision = evaluate_below_min_margin_close(
        _order("sell", expected_strategy_id="manual_once"),
        _ownership("0.00003", owned_order_ids=frozenset({"O-LONG-1"})),
        _state(
            positions=(
                _long_pos(position_id="P1", volume="0.00001"),
                _long_pos(position_id="P2", volume="0.00002"),
            ),
            limits=MarginResidualLimits(min_order_size=Decimal("0.00005")),
        ),
    )
    assert long_decision.outcome == "approved"
    assert long_decision.use_venue_volume_zero is True
    assert long_decision.verified_quantity == Decimal("0.00003")
    assert long_decision.verified_opening_ordertxid == "O-LONG-1"
    assert long_decision.verified_owner_strategy_id == "manual_once"


def test_evaluate_not_applicable_and_limits_unavailable() -> None:
    """Return not_applicable for normal orders and refuse missing limits only when explicit.

    Given: Cash, non-reduce-only, above-minimum, missing-limits, and zero-quantity orders.
    When: ``evaluate_below_min_margin_close`` runs.
    Then: Normal orders pass through, explicit missing limits refuse with limits_unavailable,
        and non-positive quantities refuse with quantity_mismatch.
    """
    assert (
        evaluate_below_min_margin_close(_order(leverage=None), _ownership(), _state()).outcome
        == "not_applicable"
    )
    assert (
        evaluate_below_min_margin_close(_order(reduce_only=False), _ownership(), _state()).outcome
        == "not_applicable"
    )
    assert (
        evaluate_below_min_margin_close(_order(quantity="0.00006"), _ownership(), _state()).outcome
        == "not_applicable"
    )
    assert (
        evaluate_below_min_margin_close(_order(), _ownership(), _state(limits=None)).outcome
        == "not_applicable"
    )

    explicit_missing = evaluate_below_min_margin_close(
        _order(explicit_below_min=True), _ownership(), _state(limits=None)
    )
    assert explicit_missing.outcome == "refused"
    assert explicit_missing.reason == LIVE_MARGIN_RESIDUAL_LIMITS_UNAVAILABLE
    assert explicit_missing.incident_required is True

    bad_qty = evaluate_below_min_margin_close(_order(quantity="0"), _ownership(), _state())
    assert bad_qty.outcome == "refused"
    assert bad_qty.reason == LIVE_MARGIN_RESIDUAL_QUANTITY_MISMATCH


def test_evaluate_refuses_limit_post_only_capability_and_stale_snapshots() -> None:
    """Refuse non-market, post_only, incapable adapters, and stale or mismatched snapshots.

    Given: Stop, resting limit, post_only orders, adapters lacking inseparable capability,
        or stale/wrong-account/legacy snapshots.
    When: ``evaluate_below_min_margin_close`` evaluates each case.
    Then: Each returns a fail-closed refusal requiring an operator incident.
    """
    for bad_order in (
        _order(order_type="stop"),
        _order(post_only=True),
        _order(order_type="limit", price="80000"),
        _order(order_type="limit", price="80000", post_only=True),
    ):
        res = evaluate_below_min_margin_close(bad_order, _ownership(), _state())
        assert res.outcome == "refused"
        assert res.reason == LIVE_MARGIN_RESIDUAL_ORDER_TYPE_UNSUPPORTED
        assert res.incident_required is True

    no_cap = evaluate_below_min_margin_close(
        _order(), _ownership(), _state(venue_volume_zero_supported=False)
    )
    assert no_cap.outcome == "refused"
    assert no_cap.reason == LIVE_MARGIN_RESIDUAL_CAPABILITY_UNAVAILABLE
    assert no_cap.incident_required is True

    for bad_state in (
        _state(snapshot_fresh=False),
        _state(snapshot_account_matches=False),
        _state(venue_positions_available=False),
    ):
        res = evaluate_below_min_margin_close(_order(), _ownership(), bad_state)
        assert res.outcome == "refused"
        assert res.reason == LIVE_MARGIN_RESIDUAL_STALE_SNAPSHOT
        assert res.incident_required is True


def test_evaluate_refuses_barriers_pins_lattice_rounding_and_mismatches() -> None:
    """Refuse barriers, pin drift, off-lattice venue size, HALF_EVEN drift, and mismatches.

    Given: Outstanding exits, multiple positions, pinned opening-order or strategy drift,
        off-lattice venue size (0.149 on step 0.1), and local or requested size mismatches.
    When: ``evaluate_below_min_margin_close`` runs on each violation.
    Then: Every violation is refused fail-closed without ever rounding native or requested size.
    """
    for flag in (
        "has_open_venue_orders_on_pair",
        "has_unreadable_venue_orders_on_pair",
        "has_sibling_reservations_on_pair",
        "has_unresolved_order_guards_on_pair",
        "has_contradicted_orders_on_pair",
    ):
        res = evaluate_below_min_margin_close(
            _order(), _ownership(), replace(_state(), **{flag: True})
        )
        assert res.outcome == "refused"
        assert res.reason == LIVE_MARGIN_RESIDUAL_OUTSTANDING_EXIT

    closing_res = evaluate_below_min_margin_close(
        _order(), _ownership(), _state(positions=(_short_pos(status="closing"),))
    )
    assert closing_res.reason == LIVE_MARGIN_RESIDUAL_OUTSTANDING_EXIT

    opp_res = evaluate_below_min_margin_close(
        _order("buy"),
        _ownership(),
        _state(positions=(_short_pos(), _long_pos())),
    )
    assert opp_res.reason == LIVE_MARGIN_RESIDUAL_OPPOSITE_SIDE_OPEN

    empty_res = evaluate_below_min_margin_close(_order(), _ownership(), _state(positions=()))
    assert empty_res.reason == LIVE_MARGIN_RESIDUAL_POSITION_MISMATCH

    multi_res = evaluate_below_min_margin_close(
        _order(),
        _ownership(owned_order_ids=frozenset({"O-SHORT-1", "O-SHORT-2"})),
        _state(
            positions=(
                _short_pos("P1", "O-SHORT-1", "0.00001"),
                _short_pos("P2", "O-SHORT-2", "0.00002"),
            )
        ),
    )
    assert multi_res.reason == LIVE_MARGIN_RESIDUAL_MULTIPLE_POSITIONS

    wrong_pin_order = evaluate_below_min_margin_close(
        _order(expected_opening_ordertxid="O-DIFFERENT"), _ownership(), _state()
    )
    assert wrong_pin_order.reason == LIVE_MARGIN_RESIDUAL_POSITION_MISMATCH

    for bad_owner in (
        _ownership(local_position_behind_fills=True),
        _ownership(local_pool_financing="spot"),
        _ownership(owned_order_ids=frozenset()),
        _ownership(owner_strategies=frozenset({"s1", "s2"})),
    ):
        res = evaluate_below_min_margin_close(_order(), bad_owner, _state())
        assert res.reason == LIVE_MARGIN_RESIDUAL_AMBIGUOUS_OWNERSHIP

    wrong_strat = evaluate_below_min_margin_close(
        _order(expected_strategy_id="other_strategy"), _ownership(), _state()
    )
    assert wrong_strat.reason == LIVE_MARGIN_RESIDUAL_AMBIGUOUS_OWNERSHIP

    pinned_strat_shift = evaluate_below_min_margin_close(
        _order(expected_owner_strategy=(None,)), _ownership(), _state()
    )
    assert pinned_strat_shift.reason == LIVE_MARGIN_RESIDUAL_AMBIGUOUS_OWNERSHIP

    wrong_sign = evaluate_below_min_margin_close(_order("buy"), _ownership("0.00003"), _state())
    assert wrong_sign.reason == LIVE_MARGIN_RESIDUAL_POSITION_MISMATCH

    diff_size = evaluate_below_min_margin_close(_order("buy"), _ownership("-0.00004"), _state())
    assert diff_size.reason == LIVE_MARGIN_RESIDUAL_POSITION_MISMATCH

    coarse_limits = MarginResidualLimits(
        min_order_size=Decimal("0.5"), quantity_step=Decimal("0.1")
    )
    off_lattice = evaluate_below_min_margin_close(
        _order("buy", quantity="0.1"),
        _ownership("-0.149"),
        _state(positions=(_short_pos(volume="0.149"),), limits=coarse_limits),
    )
    assert off_lattice.reason == LIVE_MARGIN_RESIDUAL_POSITION_MISMATCH

    partial_req = evaluate_below_min_margin_close(
        _order("buy", quantity="0.00002"), _ownership(), _state()
    )
    assert partial_req.reason == LIVE_MARGIN_RESIDUAL_QUANTITY_MISMATCH
