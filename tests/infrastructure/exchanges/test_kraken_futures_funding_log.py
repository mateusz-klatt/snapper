"""Judge invented account logs of a futures round (#1431)."""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal

import pytest

from snapper.core.futures_keeper_funding import FundingVerdict
from snapper.infrastructure.exchanges.kraken_futures_funding_log import FundingLogEntry
from snapper.infrastructure.exchanges.kraken_futures_funding_log import FundingLogError
from snapper.infrastructure.exchanges.kraken_futures_funding_log import RoundTrades
from snapper.infrastructure.exchanges.kraken_futures_funding_log import full_hour_from
from snapper.infrastructure.exchanges.kraken_futures_funding_log import is_contract
from snapper.infrastructure.exchanges.kraken_futures_funding_log import judge_round_funding

_BTC, _ETH = "PF_XBTUSD", "PF_ETHUSD"
_ZERO = Decimal(0)
_LATER = datetime(2026, 8, 25, tzinfo=UTC)


def _at(hour: int, minute: int = 0, second: float = 0) -> datetime:
    """Name a time of the invented day."""
    return datetime(2026, 8, 24, hour, minute, tzinfo=UTC) + timedelta(seconds=second)


class _Log:
    """An account log that grows the way Kraken writes it, with rising IDs."""

    def __init__(self, before: str = "0") -> None:
        """Start with a position, normally none."""
        self.entries: list[FundingLogEntry] = []
        self.size = Decimal(before)

    def add(self, when: datetime, asset: str, **values: object) -> FundingLogEntry:
        """Append one entry."""
        entry = replace(
            FundingLogEntry(
                len(self.entries) + 501, when, "", asset, "", "", self.size, self.size, None
            ),
            **values,
        )
        self.entries.append(entry)
        return entry

    def trade(
        self, when: datetime, execution: str, change: str, money: str | None = None
    ) -> Decimal:
        """Append both entries of a trade and return its signed size."""
        before, self.size = self.size, self.size + Decimal(change)
        funding = None if money is None else Decimal(money)
        self.add(when, "USD", contract=_BTC, execution=execution, funding=funding)
        self.add(when, _BTC, contract=_BTC, execution=execution, old_size=before)
        return Decimal(change)

    def hour(self, hour: int, amount: str, **values: object) -> FundingLogEntry:
        """Append what Kraken books half a second after a full hour."""
        named: dict[str, object] = {"contract": _BTC, "funding": Decimal(amount)}
        return self.add(_at(hour, 0, 0.488), "USD", **(named | values))


def _judge(
    log: _Log, executed: dict[str, Decimal], until: datetime = _LATER, *, finished: bool = True
) -> FundingVerdict:
    """Judge a log for a round in the first contract."""
    return judge_round_funding(log.entries, RoundTrades(_BTC, executed, finished), until)


def _round(side: int = 1) -> tuple[_Log, dict[str, Decimal]]:
    """Build a round that was open at 17:00, 18:00 and 19:00 and closed 16 seconds later."""
    log = _Log()
    executed = {"open": log.trade(_at(16, 1), "open", f"{side * Decimal('0.0003')}")}
    log.hour(17, "-0.0004")
    log.hour(18, "0.0001")
    log.hour(19, "-0.0002")
    executed["close"] = log.trade(_at(19, 0, 16), "close", f"{side * Decimal('-0.0003')}")
    return log, executed


@pytest.mark.parametrize("side", [1, -1])
def test_finished_round_adds_up_every_hour(side: int) -> None:
    """Paid and received funding of a round is one signed sum.

    Given: A long or a short round that was open at three full hours.
    When: The log is judged after the first full hour that follows its end.
    Then: The reading is complete and keeps Kraken's ID and time of every booking.
    """
    log, executed = _round(side)

    verdict = _judge(log, executed)

    assert (verdict.status, verdict.reason) == ("complete", "")
    assert verdict.funding_usd == Decimal("-0.0005")
    assert verdict.postings is not None
    assert [(item.posting_id, item.booked_at, item.amount_usd) for item in verdict.postings] == [
        (503, _at(17, 0, 0.488), Decimal("-0.0004")),
        (504, _at(18, 0, 0.488), Decimal("0.0001")),
        (505, _at(19, 0, 0.488), Decimal("-0.0002")),
    ]


def test_reading_twice_changes_nothing() -> None:
    """A repeated page or a restart counts nothing twice.

    Given: A log in which every entry comes twice and in another order.
    When: It is judged.
    Then: The verdict is the same as for the plain log.
    """
    log, executed = _round()
    plain = _judge(log, executed)

    log.entries = [*reversed(log.entries), *log.entries]

    assert _judge(log, executed) == plain


def test_round_inside_one_hour_waits_for_the_next_full_hour() -> None:
    """Zero is an answer only when nothing can follow any more.

    Given: A round that opened and closed within one hour, without a booking.
    When: The log is judged before and after the next full hour.
    Then: The sum is zero both times, but only the later reading is complete.
    """
    log = _Log()
    executed = {"a": log.trade(_at(9, 5), "a", "0.0002"), "b": log.trade(_at(9, 9), "b", "-0.0002")}

    early = _judge(log, executed, _at(10, 1, 59))
    late = _judge(log, executed, _at(10, 2))

    assert early == FundingVerdict("partial", "hour_open", ())
    assert late == FundingVerdict("complete", "", ())
    assert early.funding_usd == late.funding_usd == _ZERO


def test_open_round_shows_what_is_booked_so_far() -> None:
    """An open position can always get another booking.

    Given: A round that is still open after two full hours.
    When: The log is judged.
    Then: The reading is partial and has the sum so far.
    """
    log = _Log()
    executed = {"open": log.trade(_at(16, 1), "open", "0.0003")}
    log.hour(17, "-0.0004")
    log.hour(18, "-0.0003")

    verdict = _judge(log, executed, _at(18, 2), finished=False)

    assert (verdict.status, verdict.reason) == ("partial", "round_open")
    assert verdict.funding_usd == Decimal("-0.0007")


def test_partial_fills_and_closings_belong_to_one_round() -> None:
    """A position may grow and shrink in steps.

    Given: Two fills of the opening order and two closing orders with a full hour in between.
    When: The log is judged.
    Then: The booking of that hour belongs to the round.
    """
    log = _Log()
    executed = {"a": log.trade(_at(16, 1), "a", "0.0001")}
    executed["b"] = log.trade(_at(16, 1), "b", "0.0002")
    executed["c"] = log.trade(_at(16, 50), "c", "-0.0001")
    log.hour(17, "-0.0002")
    executed["d"] = log.trade(_at(17, 10), "d", "-0.0002")

    verdict = _judge(log, executed)

    assert (verdict.status, verdict.funding_usd) == ("complete", Decimal("-0.0002"))


def test_funding_booked_with_a_trade_counts_once() -> None:
    """Both entries of one trade can repeat the same amount.

    Given: A closing trade whose two entries carry the same funding, and an opening whose
        field is zero because it isn't used.
    When: The log is judged.
    Then: The closing is one booking, named by its money entry, and the opening is none.
    """
    log = _Log()
    executed = {"a": log.trade(_at(9, 5), "a", "0.0002", "0")}
    executed["b"] = log.trade(_at(9, 50), "b", "-0.0002", "-0.0003")
    log.entries[-1] = replace(log.entries[-1], funding=Decimal("-0.00030"))

    verdict = _judge(log, executed)

    assert verdict.status == "complete"
    assert verdict.postings is not None
    assert [(item.posting_id, item.amount_usd) for item in verdict.postings] == [
        (503, Decimal("-0.0003"))
    ]


@pytest.mark.parametrize(
    ("hours", "expected"),
    [
        ((17, 19), FundingVerdict("partial", "hour_missing")),
        ((17, 18, 19), FundingVerdict("complete")),
        ((), FundingVerdict("partial", "hour_missing")),
    ],
)
def test_every_full_hour_of_an_open_position_needs_a_booking(
    hours: tuple[int, ...], expected: FundingVerdict
) -> None:
    """A missing hour keeps the sum from being final. A booking of zero is a booking.

    Given: A round over three full hours and bookings of zero for some of them.
    When: The log is judged a day later.
    Then: It is complete only with all three.
    """
    log = _Log()
    executed = {"a": log.trade(_at(16, 1), "a", "0.0003")}
    for hour in hours:
        log.hour(hour, "0")
    executed["b"] = log.trade(_at(19, 0, 16), "b", "-0.0003")

    verdict = _judge(log, executed)

    assert (verdict.status, verdict.reason) == (expected.status, expected.reason)
    assert verdict.funding_usd == _ZERO


def test_orders_next_to_a_full_hour_prove_nothing_about_it() -> None:
    """Nobody can say whether a trade came before or after the booking of the same second.

    Given: A round that opened two seconds before a full hour and closed one second after
        another, and no booking for both.
    When: The log is judged.
    Then: It is complete.
    """
    log = _Log()
    executed = {"a": log.trade(_at(16, 59, 58), "a", "0.0003")}
    executed["b"] = log.trade(_at(18, 0, 1), "b", "-0.0003")
    log.entries.insert(2, replace(log.entries[0], entry_id=400, execution="", asset="USD"))

    assert _judge(log, executed).status == "complete"


def test_missing_trade_leaves_the_funding_unknown() -> None:
    """Without every execution the log can't tell whose bookings these are.

    Given: A log that misses the closing trade.
    When: It is judged for the whole round.
    Then: The reading is partial and has no amount.
    """
    log, executed = _round()
    del log.entries[-2:]

    verdict = _judge(log, executed)

    assert verdict == FundingVerdict("partial", "entry_missing")
    assert verdict.funding_usd is None


def test_gap_in_the_position_leaves_the_funding_unknown() -> None:
    """The entries of the position have to follow each other.

    Given: A log with all own trades, in which the closing begins with another size.
    When: It is judged.
    Then: Something is missing in between, so there is no amount.
    """
    log, executed = _round()
    log.entries[-1] = replace(
        log.entries[-1], old_size=Decimal("0.0004"), new_size=Decimal("0.0001")
    )

    assert _judge(log, executed) == FundingVerdict("partial", "entry_missing")


def test_position_that_was_there_before_makes_it_unassigned() -> None:
    """Kraken books one amount for the whole position.

    Given: Somebody else's position in the same contract before the round began.
    When: The log is judged.
    Then: The bookings can't be given to the round.
    """
    log = _Log("0.001")
    executed = {"a": log.trade(_at(16, 1), "a", "0.0003")}
    log.hour(17, "-0.0004")
    executed["b"] = log.trade(_at(17, 1), "b", "-0.0003")

    assert _judge(log, executed) == FundingVerdict("unassigned", "position_before")


@pytest.mark.parametrize("execution", ["somebody", ""])
def test_foreign_trade_during_the_round_makes_it_unassigned(execution: str) -> None:
    """Nobody else may change the position while the round holds it.

    Given: A trade by hand, or a change without an execution, that is undone before the end.
    When: The log is judged.
    Then: The equal size at the end proves nothing, and the funding is unassigned.
    """
    log = _Log()
    executed = {"a": log.trade(_at(16, 1), "a", "0.0003")}
    log.trade(_at(16, 20), execution, "0.0005")
    log.hour(17, "-0.0009")
    log.trade(_at(17, 20), execution, "-0.0005")
    executed["b"] = log.trade(_at(17, 30), "b", "-0.0003")

    assert _judge(log, executed) == FundingVerdict("unassigned", "foreign_trade")


def test_position_left_after_the_round_makes_it_unassigned() -> None:
    """A finished round has to end with no position.

    Given: A finished round that closed only a part, because somebody else closed the rest.
    When: The log is judged.
    Then: The funding is unassigned.
    """
    log = _Log()
    executed = {"a": log.trade(_at(16, 1), "a", "0.0003")}
    executed["b"] = log.trade(_at(16, 30), "b", "-0.0001")
    log.trade(_at(16, 40), "somebody", "-0.0002")

    assert _judge(log, executed) == FundingVerdict("unassigned", "position_left")


@pytest.mark.parametrize(
    "values", [{"asset": "EUR"}, {"collateral": "EUR"}, {"asset": "XBT", "collateral": ""}]
)
def test_other_currency_is_never_converted(values: dict[str, object]) -> None:
    """Only funding in US dollars counts.

    Given: A booking whose currency isn't the US dollar.
    When: The log is judged.
    Then: The funding is unassigned.
    """
    log, executed = _round()
    log.entries[3] = replace(log.entries[3], **values)

    assert _judge(log, executed) == FundingVerdict("unassigned", "other_currency")


def test_trade_without_a_money_entry_has_no_currency() -> None:
    """An amount without a currency is no US dollar amount.

    Given: A closing trade whose only entry is the one of the position, with an amount.
    When: The log is judged.
    Then: The funding is unassigned.
    """
    log, executed = _round()
    log.entries[-1] = replace(log.entries[-1], funding=Decimal("-0.0001"))
    del log.entries[-2]

    assert _judge(log, executed) == FundingVerdict("unassigned", "other_currency")


def test_booking_without_a_contract_makes_it_unassigned() -> None:
    """A booking that names no contract could belong to any round.

    Given: An amount without a contract and without an execution during the round.
    When: The log is judged.
    Then: The funding is unassigned. Before the round it doesn't matter.
    """
    log, executed = _round()
    log.entries[3] = replace(log.entries[3], contract="")
    assert _judge(log, executed) == FundingVerdict("unassigned", "contract_missing")

    log, executed = _round()
    nameless = replace(log.entries[3], entry_id=77, contract="", booked_at=_at(16))
    log.entries.append(nameless)
    assert _judge(log, executed).status == "complete"


def test_other_contracts_and_other_entries_are_left_out() -> None:
    """Only bookings of the round's contract count.

    Given: Bookings and trades of another contract, a transfer, and an entry of the position
        that changes no size.
    When: The log is judged.
    Then: The sum is the one of the round alone.
    """
    log, executed = _round()
    plain = _judge(log, executed)
    first = log.entries[3]
    log.entries += [
        replace(first, entry_id=601, contract=_ETH),
        replace(first, entry_id=602, contract="", asset=_ETH),
        replace(first, entry_id=603, contract="", funding=None),
        replace(first, entry_id=604, asset=_BTC),
    ]
    log.entries.sort(key=lambda entry: entry.booked_at)
    renumbered = [replace(item, entry_id=index) for index, item in enumerate(log.entries, 1)]
    log.entries = renumbered

    verdict = _judge(log, executed)

    assert (verdict.status, verdict.funding_usd) == ("complete", plain.funding_usd)


def test_booking_after_the_end_of_the_round_still_counts() -> None:
    """An amount that Kraken books for the last part of an hour belongs to the round.

    Given: A round that ended at 17:20, and a booking at 18:00 without a position.
    When: The log is judged.
    Then: The booking counts. One of the hour after that doesn't.
    """
    log = _Log()
    executed = {"a": log.trade(_at(16, 1), "a", "0.0003")}
    log.hour(17, "-0.0004")
    executed["b"] = log.trade(_at(17, 20), "b", "-0.0003")
    log.hour(18, "-0.0001")
    log.hour(19, "-0.0007")

    verdict = _judge(log, executed)

    assert (verdict.status, verdict.funding_usd) == ("complete", Decimal("-0.0005"))


def test_booking_of_the_closing_second_still_counts() -> None:
    """The booking of an hour can follow a close in the same second.

    Given: A round that closed 0.3 seconds after a full hour and a booking 0.2 seconds later.
    When: The log is judged.
    Then: The booking belongs to the round.
    """
    log = _Log()
    executed = {"a": log.trade(_at(16, 1), "a", "0.0003")}
    executed["b"] = log.trade(_at(17, 0, 0.3), "b", "-0.0003")
    log.hour(17, "-0.0004")

    verdict = _judge(log, executed)

    assert (verdict.status, verdict.funding_usd) == ("complete", Decimal("-0.0004"))


def test_hour_that_two_rounds_share_can_be_unassigned() -> None:
    """One amount for two rounds belongs to neither of them alone.

    Given: Two rounds that both ended before 18:00, and a booking at 18:00.
    When: The log is judged for each of them.
    Then: The funding is unassigned for both.
    """
    log = _Log()
    first = {"a": log.trade(_at(17, 1), "a", "0.0003"), "b": log.trade(_at(17, 5), "b", "-0.0003")}
    second = {
        "c": log.trade(_at(17, 20), "c", "0.0002"),
        "d": log.trade(_at(17, 30), "d", "-0.0002"),
    }
    log.hour(18, "-0.0001")

    assert _judge(log, first) == FundingVerdict("unassigned", "shared_hour")
    assert _judge(log, second) == FundingVerdict("unassigned", "shared_hour")


def test_hour_belongs_to_the_round_that_is_open_at_its_end() -> None:
    """Kraken books an hour for the position that is open at its end.

    Given: A round that ended at 17:05, and another one that was open at 18:00.
    When: The log is judged for each of them.
    Then: The booking of 18:00 belongs to the second one only.
    """
    log = _Log()
    first = {"a": log.trade(_at(17, 1), "a", "0.0003"), "b": log.trade(_at(17, 5), "b", "-0.0003")}
    second = {"c": log.trade(_at(17, 20), "c", "-0.0002")}
    log.hour(18, "0.0001")
    second["d"] = log.trade(_at(18, 30), "d", "0.0002")

    assert _judge(log, first) == FundingVerdict("complete", "", ())
    assert _judge(log, second).funding_usd == Decimal("0.0001")


def test_contradicting_entries_prove_nothing() -> None:
    """Two different values for the same thing end the reading.

    Given: One ID with two amounts, one trade with two amounts, and a trade with another size.
    When: Each log is judged.
    Then: Each one is refused.
    """
    log, executed = _round()
    log.entries.append(replace(log.entries[3], funding=Decimal("0.5")))
    with pytest.raises(FundingLogError, match="different values"):
        _judge(log, executed)

    log, executed = _round()
    log.entries[-2] = replace(log.entries[-2], funding=Decimal("-0.1"))
    log.entries[-1] = replace(log.entries[-1], funding=Decimal("-0.2"))
    with pytest.raises(FundingLogError, match="different funding"):
        _judge(log, executed)

    log, executed = _round()
    with pytest.raises(FundingLogError, match="another size"):
        _judge(log, executed | {"close": Decimal("0.0003")})


def test_names_and_hours() -> None:
    """Tell contracts from currencies and find the next full hour.

    Given: Names of Kraken, a full hour, and the moment after it.
    When: They are judged.
    Then: Only a contract has an underscore, and a full hour is its own next one.
    """
    assert is_contract(_BTC)
    assert not is_contract("USD")
    assert full_hour_from(_at(16)) == _at(16)
    assert full_hour_from(_at(16, 0, 0.001)) == _at(17)
