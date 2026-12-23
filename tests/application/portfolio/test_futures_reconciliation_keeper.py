"""Tests for the target keeper's share in the pure futures comparison.

The keeper's position isn't in the fill projection. Its rounds are a second source of
expected quantity, and they may only explain a difference that is exactly theirs. Sizes in
these tests have a sign: a purchase is above zero and a sale below.
"""

from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal

import pytest

from snapper.application.portfolio.futures_reconciliation import evaluate
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import FILL_PREFIX
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPurpose
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import read_rounds
from snapper.core.types import TradeSideEnum
from snapper.data.repository_types import FuturesReconciliationBundle
from snapper.data.repository_types import PortfolioReconciliationEvaluationRow
from snapper.data.repository_types import PositionRow
from snapper.infrastructure.exchanges.contracts import CapabilityStatus
from snapper.messaging.schemas.data import AccountPositionEntry
from tests.application.portfolio.test_futures_reconciliation import _INSTRUMENT
from tests.application.portfolio.test_futures_reconciliation import _NOW
from tests.application.portfolio.test_futures_reconciliation import _OTHER_INSTRUMENT
from tests.application.portfolio.test_futures_reconciliation import _WALLET
from tests.application.portfolio.test_futures_reconciliation import _account
from tests.application.portfolio.test_futures_reconciliation import _instrument_evidence
from tests.application.portfolio.test_futures_reconciliation import _position
from tests.application.portfolio.test_futures_reconciliation import _spec
from tests.application.portfolio.test_futures_reconciliation import _venue_position

_CONTRACT = "ETH-USD-PERP"
_OTHER_CONTRACT = "BTC-USD-PERP"
_VENUE_SYMBOL = "PF_ETHUSD"
_MAPPING = {
    _CONTRACT: _INSTRUMENT,
    _VENUE_SYMBOL: _INSTRUMENT,
    _OTHER_CONTRACT: _OTHER_INSTRUMENT,
}
_SPECS = {
    _INSTRUMENT: _spec(lot_size=0.001),
    _OTHER_INSTRUMENT: _spec(instrument_public_id=_OTHER_INSTRUMENT, lot_size=0.001),
}


def _row(contract: str, quantity: float, watermark: int | None = 41) -> PositionRow:
    """Return a row of the projection that follows from fills."""
    return _position(
        instrument=contract,
        instrument_public_id=_MAPPING[contract],
        quantity=quantity,
        source_venue_event_id=watermark,
    )


def _order(
    purpose: KeeperPurpose, wanted: str, executed: str | None, number: int = 0
) -> list[KeeperRecord]:
    """Return the records of one order of a round. Executed is None without an answer."""
    size = Decimal(wanted)
    scope = KeeperScope(_WALLET, "live", _CONTRACT)
    sent = KeeperRecord(
        KeeperOrder(scope, _NOW.date(), number, purpose, 1),
        SENT,
        TradeSideEnum.BUY if size > 0 else TradeSideEnum.SELL,
        abs(size),
        _NOW - timedelta(hours=1),
        ends_at=_NOW + timedelta(hours=1) if purpose == "open" else None,
    )
    if executed is None:
        return [sent]
    price = Decimal(1600)
    answer = replace(sent, event=ACCEPTED, size=abs(Decimal(executed)), price=price, ends_at=None)
    return [sent, answer]


def _bundle(
    *orders: Sequence[KeeperRecord], projection: Sequence[PositionRow] = ()
) -> FuturesReconciliationBundle:
    """Return a bundle with orders of the keeper and rows that follow from fills."""
    rounds = read_rounds(record for order in orders for record in order)
    return FuturesReconciliationBundle(list(projection), _MAPPING, _SPECS, keeper_rounds=rounds)


def _positions(venue: Mapping[str, str]) -> list[AccountPositionEntry]:
    """Return Kraken's positions. A size of zero stands for no position."""
    return [
        _venue_position(
            symbol=symbol, side="buy" if Decimal(size) > 0 else "sell", size=abs(float(size))
        )
        for symbol, size in venue.items()
        if Decimal(size)
    ]


def _compare(
    bundle: FuturesReconciliationBundle, venue: Mapping[str, str]
) -> PortfolioReconciliationEvaluationRow:
    """Compare the bundle with Kraken's positions."""
    account = _account(positions=_positions(venue))
    return evaluate(bundle, account, CapabilityStatus.SUPPORTED, _NOW)


def _signed(sign: int, size: str) -> str:
    """Return the size for a long keeper, or mirrored for a short one."""
    return str(sign * Decimal(size))


@pytest.mark.parametrize("symbol", [_CONTRACT, _VENUE_SYMBOL])
@pytest.mark.parametrize("size", ["0.015", "-0.015"])
def test_position_of_the_keeper_is_expected(size: str, symbol: str) -> None:
    """Match a position that only the keeper's records explain.

    Given: An empty projection, and an executed opening order of the keeper.
    When: Kraken shows exactly this position, by either name of the contract.
    Then: The account matches, and the evidence names the keeper's share. The watermark
        still says that no fill was consumed.
    """
    result = _compare(_bundle(_order("open", size, size)), {symbol: size})
    assert result["evaluation_status"] == "matched"
    assert (result["source_watermark_kind"], result["source_watermark"]) == ("venue_event_id", 0)
    assert _instrument_evidence(result["expected_json"]) == [
        {
            "instrument_public_id": _INSTRUMENT,
            "keeper_highest_qty": size,
            "keeper_lowest_qty": size,
            "keeper_signed_qty": size,
            "signed_qty": size,
            "source_venue_event_id": None,
            "symbol": _CONTRACT,
        }
    ]
    assert _instrument_evidence(result["difference_json"]) == [
        {
            "absolute_delta": "0",
            "instrument_public_id": _INSTRUMENT,
            "signed_delta": "0",
            "status": "matched",
            "symbol": symbol,
        }
    ]


@pytest.mark.parametrize("sign", [1, -1])
@pytest.mark.parametrize(
    ("venue", "status"),
    [
        pytest.param("0.0159", "matched", id="less_than_a_lot_too_large"),
        pytest.param("0.0141", "matched", id="less_than_a_lot_too_small"),
        pytest.param("0.016", "mismatched", id="too_large"),
        pytest.param("0.014", "mismatched", id="too_small"),
        pytest.param("0.03", "mismatched", id="twice"),
        pytest.param("-0.015", "mismatched", id="other_side"),
        pytest.param("0", "mismatched", id="missing"),
    ],
)
def test_every_other_position_is_a_mismatch(sign: int, venue: str, status: str) -> None:
    """Report whatever isn't the keeper's position.

    Given: An executed opening order of the keeper.
    When: Kraken shows another size, the other side or nothing.
    Then: The account is mismatched from one lot on, as for every other position.
    """
    opened, shown = _signed(sign, "0.015"), _signed(sign, venue)
    result = _compare(_bundle(_order("open", opened, opened)), {_CONTRACT: shown})
    assert result["evaluation_status"] == status
    difference = _instrument_evidence(result["difference_json"])[0]
    assert difference["status"] == status
    assert Decimal(str(difference["signed_delta"])) == Decimal(opened) - Decimal(shown)
    assert "reason" not in difference


@pytest.mark.parametrize("shows_own", [True, False])
def test_position_in_another_contract_is_a_mismatch(shows_own: bool) -> None:
    """Keep the contracts apart.

    Given: The keeper holds a position in one contract.
    When: Kraken shows the same size in another contract, with or without the right one.
    Then: The other contract is a mismatch in both cases.
    """
    venue = {_CONTRACT: "0.015" if shows_own else "0", _OTHER_CONTRACT: "0.015"}
    result = _compare(_bundle(_order("open", "0.015", "0.015")), venue)
    assert result["evaluation_status"] == "mismatched"
    statuses = [item["status"] for item in _instrument_evidence(result["difference_json"])]
    assert statuses == ["matched" if shows_own else "mismatched", "mismatched"]


@pytest.mark.parametrize(
    ("venue", "status"),
    [
        pytest.param("-0.005", "matched", id="both"),
        pytest.param("0.01", "mismatched", id="without_the_keeper"),
        pytest.param("-0.015", "mismatched", id="without_the_projection"),
    ],
)
def test_projection_and_keeper_add_up(venue: str, status: str) -> None:
    """Add the keeper's share to what the fills say.

    Given: Fills that make a long position, and a larger short one of the keeper in the same
        contract.
    When: Kraken shows the sum, or only one of the two.
    Then: Only the sum matches. The evidence keeps the parts apart, and the watermark still
        comes from the fills.
    """
    bundle = _bundle(_order("open", "-0.015", "-0.015"), projection=[_row(_CONTRACT, 0.01)])
    result = _compare(bundle, {_CONTRACT: venue})
    assert result["evaluation_status"] == status
    assert result["source_watermark"] == 41
    assert _instrument_evidence(result["expected_json"]) == [
        {
            "instrument_public_id": _INSTRUMENT,
            "keeper_highest_qty": "-0.015",
            "keeper_lowest_qty": "-0.015",
            "keeper_signed_qty": "-0.015",
            "signed_qty": "-0.005",
            "source_venue_event_id": 41,
            "symbol": _CONTRACT,
        }
    ]


@pytest.mark.parametrize("sign", [1, -1])
@pytest.mark.parametrize(
    ("venue", "status"),
    [
        pytest.param("0", "matched", id="nothing"),
        pytest.param("0.015", "incomplete", id="everything"),
        pytest.param("0.007", "incomplete", id="a_part"),
        pytest.param("0.0159", "incomplete", id="less_than_a_lot_too_large"),
        pytest.param("0.016", "mismatched", id="too_large"),
        pytest.param("-0.001", "mismatched", id="other_side"),
    ],
)
def test_opening_order_without_an_answer(sign: int, venue: str, status: str) -> None:
    """Expect only what is certain, and call the rest incomplete.

    Given: An opening order whose answer is missing.
    When: Kraken shows nothing, a part of it, all of it, or something it can't explain.
    Then: Nothing is expected. What the order can explain is incomplete and never matched,
        and everything else is a mismatch.
    """
    wanted, shown = _signed(sign, "0.015"), _signed(sign, venue)
    result = _compare(_bundle(_order("open", wanted, None)), {_CONTRACT: shown})
    assert result["evaluation_status"] == status
    expected = _instrument_evidence(result["expected_json"])[0]
    bounds = ("0", "0.015") if sign > 0 else ("-0.015", "0")
    assert (expected["signed_qty"], expected["keeper_signed_qty"]) == ("0", "0")
    assert (expected["keeper_lowest_qty"], expected["keeper_highest_qty"]) == bounds
    difference = _instrument_evidence(result["difference_json"])[0]
    reason = "unanswered_keeper_order" if status == "incomplete" else None
    assert (difference["status"], difference.get("reason")) == (status, reason)
    assert Decimal(str(difference["signed_delta"])) == -Decimal(shown)


@pytest.mark.parametrize("sign", [1, -1])
@pytest.mark.parametrize(
    ("closing", "venue", "status"),
    [
        pytest.param("0.015", "0.015", "matched", id="nothing_closed"),
        pytest.param("0.015", "0", "incomplete", id="everything_closed"),
        pytest.param("0.015", "0.007", "incomplete", id="a_part_closed"),
        pytest.param("0.015", "0.016", "mismatched", id="too_large"),
        pytest.param("0.02", "-0.005", "mismatched", id="never_beyond_zero"),
        pytest.param("0.005", "0.01", "incomplete", id="smaller_order"),
        pytest.param("0.005", "0.009", "mismatched", id="more_than_was_ordered"),
        pytest.param("0.005", "0", "mismatched", id="all_gone_after_a_smaller_order"),
    ],
)
def test_closing_order_without_an_answer(sign: int, closing: str, venue: str, status: str) -> None:
    """Give a closing order the same leniency as an opening one.

    Given: A position of the keeper, and a closing order whose answer is missing.
    When: Kraken shows the position, what the order can have left of it, or anything else.
    Then: The whole position is still expected. What the order can explain is incomplete, and
        a reduce-only order never explains a position on the other side.
    """
    opened, shown = _signed(sign, "0.015"), _signed(sign, venue)
    closed = _order("close", _signed(-sign, closing), None)
    result = _compare(_bundle(_order("open", opened, opened), closed), {_CONTRACT: shown})
    assert result["evaluation_status"] == status
    assert _instrument_evidence(result["expected_json"])[0]["signed_qty"] == opened


@pytest.mark.parametrize(
    ("orders", "quantities"),
    [
        pytest.param(
            [_order("open", "0.015", "0.015"), _order("open", "0.005", "0.005", 1)],
            ["0.02", "0.02", "0.02"],
            id="same_side",
        ),
        pytest.param(
            [_order("open", "0.015", "0.015"), _order("open", "-0.01", "-0.01", 1)],
            ["0.005", "0.005", "0.005"],
            id="opposite_sides",
        ),
        pytest.param(
            [_order("open", "0.015", "0.01"), _order("close", "-0.01", "-0.004")],
            ["0.006", "0.006", "0.006"],
            id="partly_opened_and_partly_closed",
        ),
        pytest.param(
            [
                _order("open", "0.015", "0.015"),
                _order("close", "-0.015", None),
                _order("open", "-0.01", None, 1),
            ],
            ["-0.01", "0.015", "0.015"],
            id="long_closing_and_short_opening",
        ),
        pytest.param(
            [
                _order("open", "-0.015", "-0.015"),
                _order("close", "0.005", None),
                _order("open", "0.01", None, 1),
            ],
            ["-0.015", "-0.015", "0"],
            id="short_closing_and_long_opening",
        ),
        pytest.param(
            [_order("open", "0.015", None), _order("close", "-0.015", "-0.015")],
            ["0", "0", "0"],
            id="closed_although_the_opening_has_no_answer",
        ),
    ],
)
def test_all_rounds_of_a_contract_count(
    orders: list[list[KeeperRecord]], quantities: list[str]
) -> None:
    """Add up all rounds of a contract with their signs.

    Given: One or two rounds, with and without answers.
    When: Kraken shows the sum of what is certain.
    Then: The account matches. The evidence has the lowest quantity, this sum and the highest.
    """
    result = _compare(_bundle(*orders), {_CONTRACT: quantities[1]})
    assert result["evaluation_status"] == "matched"
    evidence = _instrument_evidence(result["expected_json"])[0]
    keys = ("keeper_lowest_qty", "keeper_signed_qty", "keeper_highest_qty")
    assert [evidence[key] for key in keys] == quantities


@pytest.mark.parametrize("sign", [1, -1])
def test_closing_order_without_its_first_record(sign: int) -> None:
    """Take no doubt from an order that is known only by its fills.

    Given: A position, and two fills of a closing order whose ``sent`` record was lost. So the
        order seems to be smaller than what it executed.
    When: Kraken shows what is left, or a little more.
    Then: What is left is certain, for a long and for a short position. More is a mismatch.
    """
    opened = _signed(sign, "0.015")
    sent = _order("close", _signed(-sign, "0.005"), None)[0]
    fills = [
        replace(sent, event=f"{FILL_PREFIX}{size}", size=Decimal(size), price=Decimal(1600))
        for size in ("0.003", "0.002")
    ]
    bundle = _bundle(_order("open", opened, opened), fills)
    left = _signed(sign, "0.01")
    result = _compare(bundle, {_CONTRACT: left})
    assert result["evaluation_status"] == "matched"
    evidence = _instrument_evidence(result["expected_json"])[0]
    assert evidence["keeper_lowest_qty"] == evidence["keeper_highest_qty"] == left
    more = _compare(bundle, {_CONTRACT: _signed(sign, "0.012")})
    assert more["evaluation_status"] == "mismatched"


@pytest.mark.parametrize(
    ("other", "status"),
    [
        pytest.param("0.02", "incomplete", id="right"),
        pytest.param("0.03", "mismatched", id="wrong"),
        pytest.param("0", "mismatched", id="missing"),
    ],
)
def test_mismatch_ranks_above_a_missing_answer(other: str, status: str) -> None:
    """Find a wrong position while the keeper waits for an answer.

    Given: An opening order without an answer, and fills that make a position in another
        contract.
    When: Kraken has executed the order, and shows the other position as expected or not.
    Then: The missing answer makes the account incomplete only if everything else is right.
    """
    bundle = _bundle(_order("open", "0.015", None), projection=[_row(_OTHER_CONTRACT, 0.02)])
    result = _compare(bundle, {_CONTRACT: "0.015", _OTHER_CONTRACT: other})
    assert result["evaluation_status"] == status
    statuses = [item["status"] for item in _instrument_evidence(result["difference_json"])]
    assert statuses == ["incomplete", "matched" if status == "incomplete" else "mismatched"]


@pytest.mark.parametrize(
    ("rows", "reason"),
    [
        pytest.param([_row(_CONTRACT, 0.01, None)], "missing_source_watermark", id="unexplained"),
        pytest.param([_row(_CONTRACT, float("nan"))], "invalid_internal_quantity", id="no_number"),
        pytest.param([_row(_CONTRACT, 0.01)] * 2, "duplicate_internal_position", id="twice"),
    ],
)
def test_keeper_does_not_repair_the_projection(rows: list[PositionRow], reason: str) -> None:
    """Keep every doubt about the projection, whatever the keeper holds.

    Given: A projection that proves nothing, and a position of the keeper.
    When: Kraken shows the sum of both.
    Then: The account is incomplete for the same reason as without the keeper.
    """
    bundle = _bundle(_order("open", "0.005", "0.005"), projection=rows)
    result = _compare(bundle, {_CONTRACT: "0.015"})
    assert result["evaluation_status"] == "incomplete"
    difference = _instrument_evidence(result["difference_json"])[0]
    assert (difference["status"], difference["reason"]) == ("incomplete", reason)
    assert "signed_delta" not in difference


@pytest.mark.parametrize("venue", ["0.015", "0"])
def test_lot_step_has_to_be_certified(venue: str) -> None:
    """Judge nothing without the size of a lot.

    Given: A position of the keeper in a contract whose size rules aren't certified.
    When: Kraken shows this position or none.
    Then: The account is incomplete in both cases.
    """
    specs = {_INSTRUMENT: _spec(lot_size=0.001, unit_certified=False)}
    bundle = replace(_bundle(_order("open", "0.015", "0.015")), specs_by_instrument_public_id=specs)
    result = _compare(bundle, {_CONTRACT: venue})
    assert result["evaluation_status"] == "incomplete"
    difference = _instrument_evidence(result["difference_json"])[0]
    assert difference["reason"] == "stale_or_uncertified_unit"


@pytest.mark.parametrize("other", ["0.02", "0"])
def test_contract_without_an_instrument_is_incomplete(other: str) -> None:
    """Never drop a position of the keeper only because its contract is unknown.

    Given: A position of the keeper in a contract that the database doesn't know, and fills
        that make a position in another one.
    When: Kraken shows the other position or none.
    Then: The account is incomplete, and the evidence names the contract and the position.
    """
    bundle = replace(
        _bundle(_order("open", "0.015", "0.015"), projection=[_row(_OTHER_CONTRACT, 0.02)]),
        instrument_public_ids_by_symbol={_OTHER_CONTRACT: _OTHER_INSTRUMENT},
    )
    result = _compare(bundle, {_OTHER_CONTRACT: other})
    assert result["evaluation_status"] == "incomplete"
    expected = _instrument_evidence(result["expected_json"])[-1]
    assert (expected["instrument_public_id"], expected["symbol"]) == (None, _CONTRACT)
    assert expected["keeper_signed_qty"] == "0.015"
    difference = _instrument_evidence(result["difference_json"])[-1]
    assert (difference["status"], difference["reason"]) == (
        "incomplete",
        "unresolved_keeper_contract",
    )
