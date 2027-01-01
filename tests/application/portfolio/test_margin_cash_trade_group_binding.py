"""Exercise the local execution and native ledger binding for Kraken Spot groups."""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from decimal import Decimal

import pytest

from snapper.application.portfolio.margin_cash_certificate import LocalCashExecutionRow
from snapper.application.portfolio.margin_cash_trade_group_binding import BoundSpotTradeGroups
from snapper.application.portfolio.margin_cash_trade_group_binding import bind_spot_trade_groups
from snapper.application.portfolio.margin_cash_trade_group_binding import spot_trade_group_gap
from snapper.application.portfolio.margin_cash_trade_group_binding import spot_trade_postings
from snapper.core.json_types import JsonObject
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord
from snapper.infrastructure.exchanges.adapters.kraken import parse_kraken_execution
from snapper.infrastructure.exchanges.kraken_spot_consolidation import KrakenSpotTradeGroup
from snapper.infrastructure.exchanges.kraken_spot_consolidation import KrakenSpotTradeMember

_PAIR: JsonObject = {"ETH-EUR": {"rest_id": "XETHZEUR"}}
_AT = Decimal("2.125")
_EXECUTED_AT = datetime(1970, 1, 1, 0, 0, 2, 125000, tzinfo=UTC)
_WHEN = datetime(2026, 12, 31, tzinfo=UTC)
_FIRST = LocalCashExecutionRow(
    "wallet",
    "kraken",
    "live",
    1,
    "ETH-EUR",
    "part-1",
    "sell",
    "1",
    "2",
    "0.5",
    "EUR",
    "venue_raw",
    None,
    "order",
)
_FILLS = (
    replace(_FIRST, trade_id="1", executed_at=_EXECUTED_AT),
    replace(_FIRST, scope_sequence=2, refid="part-2", trade_id="part-2"),
)
_GROUP = KrakenSpotTradeGroup(
    "order",
    "aggregate",
    "XETHZEUR",
    "sell",
    _AT,
    "position",
    0,
    Decimal("2"),
    Decimal("4"),
    Decimal("1"),
    Decimal(0),
    ("ledger",),
    tuple(
        KrakenSpotTradeMember(
            f"part-{number}",
            number,
            _AT,
            Decimal(1),
            Decimal(2),
            Decimal("0.5"),
            Decimal(0),
            Decimal(2),
            False,
        )
        for number in (1, 2)
    ),
)


def _posting(refid: str, time: str, kind: str = "trade") -> VenueLedgerEntryRecord:
    """Make a row with enough identity to find a covered trade-reference gap."""
    return VenueLedgerEntryRecord(
        venue_ledger_id="ledger",
        wallet_public_id="wallet",
        exchange="kraken",
        mode="live",
        refid=refid,
        ledger_time_text=time,
        ledger_type=kind,
        subtype="tradespot",
        aclass="currency",
        asset="ZEUR",
        amount_text="4",
        fee_text="1",
        balance_text="3",
        observed_at=_WHEN,
        observation_id="observed",
    )


def test_stored_native_proof_binds_exact_local_parts() -> None:
    """Bind the raw local prefix to the aggregate with a stable manifest digest.

    Given: Two local executions with the same native order and exact native proof.
    When: The certificate binder prepares the accounting alias.
    Then: The replay group retains both raw IDs and the same ledger identity.
    """
    bound = bind_spot_trade_groups((_GROUP,), _FILLS, _PAIR)
    assert bound.source_digest is not None
    assert len(bound.groups) == 1
    assert bound.groups[0].aggregate_refid == "aggregate"
    assert bound.groups[0].member_refids == ("part-1", "part-2")
    assert bound.groups[0].ledger_ids == ("ledger",)
    assert bind_spot_trade_groups((), (), {}) == BoundSpotTradeGroups((), None)


def test_native_trade_time_accepts_rest_and_canonical_websocket_precision() -> None:
    """Bind the two stored Kraken timestamp forms to the same exact native trade.

    Given: REST preserves fractional milliseconds while the WebSocket floors them.
    When: Both fills are bound to their respective forms, and one is then shifted.
    Then: The exact forms bind, but a neighboring noncanonical instant is rejected.
    """
    precise = Decimal("2.125456789")
    proof = replace(
        _GROUP, time=precise, members=tuple(replace(part, time=precise) for part in _GROUP.members)
    )
    first, second = _FILLS
    second = replace(second, executed_at=_EXECUTED_AT.replace(microsecond=125456))
    bound = bind_spot_trade_groups((proof,), (first, second), _PAIR)
    assert bound.source_digest is not None
    assert bound.groups[0].trade_time == precise
    shifted = replace(first, executed_at=_EXECUTED_AT.replace(microsecond=125001))
    with pytest.raises(ValueError, match="invalid_consolidated_trade_evidence"):
        bind_spot_trade_groups((proof,), (shifted, second), _PAIR)
    beyond_datetime = replace(proof.members[0], time=Decimal("1e30"))
    out_of_range = replace(proof, members=(beyond_datetime, proof.members[1]))
    with pytest.raises(ValueError, match="invalid_consolidated_trade_evidence"):
        bind_spot_trade_groups((out_of_range,), (first, second), _PAIR)


def test_rounded_native_websocket_time_matches_only_its_display_boundary() -> None:
    """Use a real Kraken fill parser to preserve an upward-rounded ISO timestamp.

    Given: REST fractional seconds round up at six digits in the WebSocket ISO display.
    When: The parsed fill is bound at that exact display millisecond.
    Then: The valid display binds while a later millisecond and an overflowing display do not.
    """
    parsed = parse_kraken_execution(
        {
            "exec_type": "trade",
            "order_id": "order",
            "side": "sell",
            "order_type": "limit",
            "order_status": "partially_filled",
            "timestamp": "1970-01-01T00:00:02.126000Z",
        }
    )
    native_time = Decimal("2.1259999")
    proof = replace(
        _GROUP,
        time=native_time,
        members=tuple(replace(part, time=native_time) for part in _GROUP.members),
    )
    first, second = _FILLS
    displayed = replace(first, executed_at=parsed.timestamp)
    assert bind_spot_trade_groups((proof,), (displayed, second), _PAIR).source_digest is not None
    shifted = replace(displayed, executed_at=parsed.timestamp.replace(microsecond=127000))
    with pytest.raises(ValueError, match="invalid_consolidated_trade_evidence"):
        bind_spot_trade_groups((proof,), (shifted, second), _PAIR)
    overflowing = replace(proof.members[0], time=Decimal("253402300799.9999999"))
    out_of_range = replace(proof, members=(overflowing, proof.members[1]))
    with pytest.raises(ValueError, match="invalid_consolidated_trade_evidence"):
        bind_spot_trade_groups((out_of_range,), (displayed, second), _PAIR)


@pytest.mark.parametrize(
    "first",
    [
        replace(_FIRST, refid="different"),
        replace(_FIRST, instrument="BTC-EUR"),
        replace(_FIRST, venue_order_id="other"),
        replace(_FIRST, side="buy"),
        replace(_FIRST, leverage=2),
        replace(_FIRST, numeric_provenance=None),
        replace(_FIRST, size_decimal=None),
        replace(_FIRST, size_decimal="2"),
        replace(_FIRST, counter_amount_decimal="3"),
        replace(_FIRST, fee_decimal="0.6"),
        replace(_FIRST, trade_id="11"),
        replace(_FIRST, executed_at=_WHEN),
    ],
)
def test_local_conflicting_fill_cannot_use_native_group(first: LocalCashExecutionRow) -> None:
    """Keep inconsistent source data out of the replay all the way to the cut.

    Given: A native group and one missing or inconsistent local execution.
    When: The binder attempts to build an accounting alias.
    Then: The whole group is rejected.
    """
    with pytest.raises(ValueError, match="invalid_consolidated_trade_evidence"):
        bind_spot_trade_groups((_GROUP,), (first, _FILLS[1]), _PAIR)


def test_gap_is_limited_to_unresolved_postings_in_the_verified_interval() -> None:
    """Find one candidate from a covered interval and skip it after binding proof.

    Given: A lower-bound posting, an unsupported posting, and a possible native aggregate.
    When: The gap search runs before and after the group is bound.
    Then: Only the unresolved aggregate in the half-open interval requests a lookup.
    """
    postings = spot_trade_postings(
        (
            _posting("old", "1"),
            _posting("reward", "2", "staking"),
            _posting("aggregate", "3"),
            _posting("later", "4"),
        ),
        "1",
        "3",
    )
    assert [row.refid for row in postings] == ["reward", "aggregate"]
    empty = BoundSpotTradeGroups((), None)
    assert spot_trade_group_gap(_FILLS, postings, empty) == ("aggregate", frozenset({"order"}))
    assert spot_trade_group_gap(_FILLS[:1], postings, empty) is None
    bound = bind_spot_trade_groups((_GROUP,), _FILLS, _PAIR)
    assert spot_trade_group_gap(_FILLS, postings, bound) is None
    assert spot_trade_group_gap(_FILLS, (_posting("reward", "2", "staking"),), empty) is None
    assert spot_trade_group_gap(_FILLS, (_posting("part-1", "2"),), empty) is None
