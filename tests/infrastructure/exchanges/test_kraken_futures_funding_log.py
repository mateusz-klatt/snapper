"""Judge invented account logs of a futures round (#1431)."""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal

import pytest

from snapper.core.futures_keeper_funding import FundingVerdict
from snapper.core.futures_keeper_funding import RoundExecution
from snapper.core.types import TradeSideEnum
from snapper.infrastructure.exchanges.kraken_futures_funding_log import FundingLogEntry
from snapper.infrastructure.exchanges.kraken_futures_funding_log import FundingLogError
from snapper.infrastructure.exchanges.kraken_futures_funding_log import OwnExecution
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
        """Start with a position, normally none, and with some money."""
        self.entries: list[FundingLogEntry] = []
        self.size, self.money = Decimal(before), Decimal("50")

    def add(self, when: datetime, asset: str, **values: object) -> FundingLogEntry:
        """Append one entry that changes nothing by itself."""
        entry = replace(
            FundingLogEntry(
                entry_id=len(self.entries) + 501,
                booked_at=when,
                kind="futures trade",
                contract=_BTC,
                asset=asset,
                collateral="",
                execution="",
                account="FLEX",
                old_balance=self.size if asset == _BTC else self.money,
                new_balance=self.size if asset == _BTC else self.money,
                profit=_ZERO,
                fee=None,
                funding=None,
            ),
            **values,
        )
        self.entries.append(entry)
        return entry

    def trade(self, when: datetime, execution: str, change: str, **named: str) -> OwnExecution:
        """Append both entries of a trade, and return how the other history tells it."""
        size, price = Decimal(change), Decimal(named.pop("price", "94000"))
        booked = {name: Decimal(amount) for name, amount in ({"fee": "0.0141"} | named).items()}
        money, before = self.money, self.size
        gain = booked.get("profit", _ZERO) + booked.get("funding", _ZERO)
        self.money, self.size = money + gain - booked["fee"], before + size
        self.add(when, "USD", execution=execution, old_balance=money, **booked)
        self.add(when, _BTC, execution=execution, old_balance=before)
        side = TradeSideEnum.BUY if size > 0 else TradeSideEnum.SELL
        return OwnExecution(f"order-{execution}", side, when, abs(size), price, booked["fee"])

    def hour(self, hour: int, amount: str, **values: object) -> FundingLogEntry:
        """Append what Kraken books half a second after a full hour."""
        money, funding = self.money, Decimal(amount)
        self.money = money + funding
        entry = self.add(
            _at(hour, 0, 0.488),
            "USD",
            kind="funding rate change",
            old_balance=money,
            funding=funding,
        )
        self.entries[-1] = replace(entry, **values)
        return self.entries[-1]


def _judge(
    log: _Log, executed: dict[str, OwnExecution], until: datetime = _LATER, *, finished: bool = True
) -> FundingVerdict:
    """Judge the funding of a round in the first contract, without naming its executions."""
    trades = RoundTrades(_BTC, executed, finished)
    return replace(judge_round_funding(log.entries, trades, until), executions=None)


def _round(side: int = 1) -> tuple[_Log, dict[str, OwnExecution]]:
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
    Then: Only the later reading is complete, and only that one says zero.
    """
    log = _Log()
    executed = {"a": log.trade(_at(9, 5), "a", "0.0002"), "b": log.trade(_at(9, 9), "b", "-0.0002")}

    early = _judge(log, executed, _at(10, 1, 59))
    late = _judge(log, executed, _at(10, 2))

    assert early == FundingVerdict("partial", "hour_open", ())
    assert late == FundingVerdict("complete", "", ())
    assert (early.funding_usd, late.funding_usd) == (None, _ZERO)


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


@pytest.mark.parametrize("funding", [None, _ZERO])
def test_hour_without_an_amount_is_no_booking(funding: Decimal | None) -> None:
    """An entry that changes nothing says nothing about what Kraken has paid or charged.

    Given: A round that was open at 17:00, and an entry for that hour whose balance stays the
        same. It names no funding or one of zero.
    When: The log is judged while the round is open, before the next full hour after its end,
        and after that hour.
    Then: There is no booking, so only the last reading has a sum, which is zero.
    """
    log = _Log()
    executed = {"a": log.trade(_at(16, 1), "a", "0.0003")}
    log.hour(17, "0", funding=funding)
    opened = _judge(log, executed, _at(17, 2), finished=False)
    executed["b"] = log.trade(_at(17, 40), "b", "-0.0003")
    waiting = _judge(log, executed, _at(18, 1))
    final = _judge(log, executed)

    assert opened == FundingVerdict("partial", "round_open", ())
    assert waiting == FundingVerdict("partial", "hour_open", ())
    assert final == FundingVerdict("complete", "", ())
    assert [item.funding_usd for item in (opened, waiting, final)] == [None, None, _ZERO]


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
    executed = {"a": log.trade(_at(9, 5), "a", "0.0002", funding="0")}
    executed["b"] = log.trade(_at(9, 50), "b", "-0.0002", funding="-0.0003")
    log.entries[-1] = replace(log.entries[-1], funding=Decimal("-0.00030"))

    verdict = _judge(log, executed)

    assert verdict.status == "complete"
    assert verdict.postings is not None
    assert [(item.posting_id, item.amount_usd) for item in verdict.postings] == [
        (503, Decimal("-0.0003"))
    ]


@pytest.mark.parametrize("hours", [(17, 18, 19), (17, 19), (18,), ()])
def test_hour_without_a_booking_is_complete_if_the_balance_has_no_gap(
    hours: tuple[int, ...],
) -> None:
    """Kraken books nothing for an hour whose funding rounds to zero.

    Given: A round over three full hours, where Kraken booked something only for some of them.
    When: The log is judged.
    Then: It is complete with these amounts, because each balance follows from the one before.
    """
    log = _Log()
    executed = {"a": log.trade(_at(16, 1), "a", "0.0003")}
    for hour in hours:
        log.hour(hour, "-0.0001")
    executed["b"] = log.trade(_at(19, 0, 16), "b", "-0.0003")

    verdict = _judge(log, executed)

    assert (verdict.status, verdict.reason) == ("complete", "")
    assert verdict.funding_usd == len(hours) * Decimal("-0.0001")


@pytest.mark.parametrize("contract", [_BTC, _ETH])
@pytest.mark.parametrize("hour", [17, 18, 19])
def test_missing_booking_leaves_a_gap_in_the_balance(contract: str, hour: int) -> None:
    """A balance that changed between two entries proves that the log isn't whole.

    Given: The log of a round that lacks the booking of one hour for this or for another
        contract, also of the hour after the end.
    When: It is judged.
    Then: The reading is partial and has the other amounts.
    """
    log = _Log()
    executed = {"a": log.trade(_at(16, 1), "a", "0.0003")}
    log.hour(17, "-0.0004")
    log.hour(17, "0.0002", contract=_ETH)
    log.hour(18, "-0.0001")
    log.hour(18, "0.0003", contract=_ETH)
    executed["b"] = log.trade(_at(18, 20), "b", "-0.0003")
    log.hour(19, "-0.0002")
    log.hour(19, "0.0001", contract=_ETH)
    log.add(_at(19, 1), "USD", kind="transfer", contract="")
    (missing,) = [
        entry
        for entry in log.entries
        if entry.booked_at == _at(hour, 0, 0.488) and entry.contract == contract
    ]
    log.entries.remove(missing)

    verdict = _judge(log, executed)

    assert (verdict.status, verdict.reason) == ("partial", "balance_gap")
    counted = Decimal("-0.0007") - (_ZERO if contract == _ETH else missing.funding or _ZERO)
    assert verdict.funding_usd == counted


@pytest.mark.parametrize(
    ("values", "expected"),
    [
        ({}, "complete"),
        ({"account": "CASH", "old_balance": Decimal(7), "new_balance": Decimal(3)}, "complete"),
        ({"asset": "EUR", "old_balance": Decimal(7), "new_balance": Decimal(3)}, "complete"),
        ({"old_balance": Decimal(7), "new_balance": Decimal(7)}, "partial"),
        ({"new_balance": None}, "partial"),
        ({"old_balance": None, "new_balance": None}, "partial"),
    ],
)
def test_only_the_balance_of_the_same_account_has_to_follow(
    values: dict[str, object], expected: str
) -> None:
    """Other currencies and other margin accounts have balances of their own.

    Given: A round and a transfer in between, which has the same balance, belongs to another
        account or currency, or names no balance or one that doesn't fit.
    When: The log is judged.
    Then: Only the balance in US dollars of the round's own account counts.
    """
    log = _Log()
    executed = {"a": log.trade(_at(9, 5), "a", "0.0003")}
    transfer = log.add(_at(9, 20), "USD", kind="transfer", contract="")
    log.entries[-1] = replace(transfer, **values)
    executed["b"] = log.trade(_at(9, 50), "b", "-0.0003", funding="-0.0003")

    verdict = _judge(log, executed)

    assert (verdict.status, verdict.reason) == (
        expected,
        "" if expected == "complete" else "balance_gap",
    )
    assert verdict.funding_usd == Decimal("-0.0003")


@pytest.mark.parametrize("account", ["CASH", ""])
def test_hour_in_another_account_proves_nothing(account: str) -> None:
    """The balance of one account can't show what is missing in another one.

    Given: A round whose hour was booked in another margin account, or in one without a name.
        The balance of the round's trades has no gap.
    When: The log is judged.
    Then: The hour counts, but nobody knows whether it is the only one. So it stays partial.
    """
    log = _Log()
    executed = {"a": log.trade(_at(16, 1), "a", "0.0003")}
    booking = log.hour(17, "-0.0004")
    log.money -= booking.funding or _ZERO
    log.entries[-1] = replace(
        booking, account=account, old_balance=Decimal(7), new_balance=Decimal("6.9996")
    )
    executed["b"] = log.trade(_at(17, 40), "b", "-0.0003")

    verdict = _judge(log, executed)

    assert (verdict.status, verdict.reason) == ("partial", "balance_gap")
    assert verdict.funding_usd == Decimal("-0.0004")


@pytest.mark.parametrize(
    ("moved", "account"), [(slice(1), "CASH"), (slice(1), ""), (slice(None), "")]
)
def test_trades_have_to_name_one_account(moved: slice, account: str) -> None:
    """Two accounts have two balances, and an account without a name could be any of them.

    Given: A round whose opening names another margin account than the rest, or none, or a log
        that never names one. No two balances contradict each other.
    When: The log is judged.
    Then: The reading has its sum and stays partial.
    """
    log, executed = _round()
    log.entries[moved] = [replace(entry, account=account) for entry in log.entries[moved]]

    verdict = _judge(log, executed)

    assert (verdict.status, verdict.reason) == ("partial", "balance_gap")
    assert verdict.funding_usd == Decimal("-0.0005")


def test_currency_named_only_as_collateral_hides_no_gap() -> None:
    """Without an asset nobody can follow the balance of an entry.

    Given: A log without the booking of 19:00, so there is a gap before the closing.
    When: The closing names the US dollar as its collateral and has no asset.
    Then: The gap can't pass as a complete reading.
    """
    log, executed = _round()
    del log.entries[4]
    assert _judge(log, executed).reason == "balance_gap"

    log.entries[-2] = replace(log.entries[-2], asset="", collateral="USD")

    assert _judge(log, executed) == FundingVerdict("unassigned", "other_currency")


def test_collateral_may_repeat_the_currency() -> None:
    """The documentation names a second field for the currency, which Kraken leaves empty.

    Given: A complete log.
    When: Every entry in money names the US dollar twice.
    Then: The verdict stays the same.
    """
    log, executed = _round()
    plain = _judge(log, executed)

    log.entries = [
        entry if is_contract(entry.asset) else replace(entry, collateral="USD")
        for entry in log.entries
    ]

    assert plain.status == "complete"
    assert _judge(log, executed) == plain


@pytest.mark.parametrize(
    "values",
    [
        {"booked_at": _at(17, 30)},
        {"kind": "interest payment"},
        {"asset": _BTC, "old_balance": _ZERO, "new_balance": _ZERO},
        {"funding": None},
        {"new_balance": Decimal(60)},
        {"new_balance": Decimal("49.9847")},
        {"new_balance": None},
        {"old_balance": None, "new_balance": None, "funding": None},
        {"new_balance": Decimal("48.9855"), "profit": Decimal(-1), "funding": _ZERO},
        {"new_balance": Decimal("49.9746"), "fee": Decimal("0.01")},
    ],
)
def test_unclear_amount_is_not_counted_but_keeps_the_reading_partial(
    values: dict[str, object],
) -> None:
    """Whoever reads the sum has to know that the log holds something else.

    Given: A finished round and one more entry for its contract that is no proper booking of a
        full hour: another time, kind or asset, an amount that isn't named as funding, or a
        balance that is missing or changes by something else, be it by a single step.
    When: The log is judged.
    Then: The sum has only the proper bookings, and the reading stays partial.
    """
    log = _Log()
    executed = {"a": log.trade(_at(16, 1), "a", "0.0003")}
    log.hour(17, "-0.0004")
    log.hour(17, "-0.0009", **values)
    executed["b"] = log.trade(_at(17, 40), "b", "-0.0003")

    verdict = _judge(log, executed)

    assert (verdict.status, verdict.reason) == ("partial", "entry_unclear")
    assert verdict.funding_usd == Decimal("-0.0004")


@pytest.mark.parametrize("side", [1, -1])
@pytest.mark.parametrize(
    ("distance", "first", "last", "expected"),
    [
        ("300", "0.03", "0", ("complete", "")),
        ("300.5", "0.03", "0", ("complete", "")),
        ("300.5", "0.0301", "0", ("complete", "")),
        ("300", "0.0301", "0", ("partial", "entry_unclear")),
        ("300.5", "0.0302", "0", ("partial", "entry_unclear")),
        ("300", "0.03", "-0.0001", ("partial", "entry_unclear")),
    ],
)
def test_profit_has_to_be_the_one_of_the_prices(
    side: int, distance: str, first: str, last: str, expected: tuple[str, str]
) -> None:
    """An amount inside the profit would be explained and still be missing in the sum.

    Given: A long or a short round with two openings at 94000 and 94300, which make an average
        of 94200, one closing about 300 dollars away from it and one exactly there.
    When: The log is judged.
    Then: It is complete only if both profits are off by less than Kraken can book.
    """

    def signed(amount: str) -> str:
        """Turn the sign for a short round."""
        return str(side * Decimal(amount))

    log = _Log()
    executed = {"a": log.trade(_at(9, 1), "a", signed("0.0001"), price="94000")}
    executed["b"] = log.trade(_at(9, 1), "b", signed("0.0002"), price="94300")
    executed["c"] = log.trade(
        _at(9, 5),
        "c",
        signed("-0.0001"),
        price=str(94200 + Decimal(signed(distance))),
        profit=first,
    )
    executed["d"] = log.trade(_at(9, 9), "d", signed("-0.0002"), price="94200", profit=last)

    verdict = _judge(log, executed)

    assert (verdict.status, verdict.reason) == expected


@pytest.mark.parametrize(
    ("until", "expected"), [(_at(20, 1), ("partial", "hour_open")), (_LATER, ("complete", ""))]
)
@pytest.mark.parametrize("fee", ["0.01410158", "0.0140001"])
def test_rounded_fee_is_confirmed_before_the_funding(
    fee: str, until: datetime, expected: tuple[str, str]
) -> None:
    """Kraken rounds the fee that it books, and the last hour can't change it any more.

    Given: A closing whose booked fee is 0.0141 and differs from the one of its execution by
        less than Kraken can book.
    When: The log is judged before and after the next full hour.
    Then: Both executions have their booked fee already while the funding is still open.
    """
    log, executed = _round()
    executed["close"] = replace(executed["close"], fee=Decimal(fee))

    verdict = judge_round_funding(log.entries, RoundTrades(_BTC, executed, True), until)

    assert (verdict.status, verdict.reason) == expected
    assert verdict.executions is not None
    assert [item.fee_usd for item in verdict.executions] == [Decimal("0.0141")] * 2


@pytest.mark.parametrize("until", [_at(20, 1), _LATER])
@pytest.mark.parametrize("uid", ["open", "close"])
@pytest.mark.parametrize("fee", ["0.0142", "0.014", "-0.0141", "0"])
def test_fee_that_the_execution_does_not_have_confirms_nothing(
    fee: str, uid: str, until: datetime
) -> None:
    """Two histories with different fees can't both be right.

    Given: A trade whose booked fee is 0.0141, and another fee in the history of executions.
    When: The log is judged before and after the next full hour.
    Then: No execution is confirmed, so nobody can take a fee from it, and nothing is funding.
    """
    log, executed = _round()
    executed[uid] = replace(executed[uid], fee=Decimal(fee))

    verdict = judge_round_funding(log.entries, RoundTrades(_BTC, executed, True), until)

    assert verdict == FundingVerdict("unassigned", "trade_unclear")
    assert verdict.executions is None


@pytest.mark.parametrize(
    ("profit", "fee", "expected"),
    [
        ("0.0002", "0.0141", ("complete", "")),
        ("0.0001", "0.0142", ("complete", "")),
        ("0.0003", "0.0141", ("partial", "entry_unclear")),
        ("0", "0.0142", ("partial", "entry_unclear")),
        ("0.0002", "0.014", ("unassigned", "trade_unclear")),
        ("0.0001", "0.0143", ("unassigned", "trade_unclear")),
    ],
)
def test_profit_and_fee_are_rounded_one_by_one(
    profit: str, fee: str, expected: tuple[str, str]
) -> None:
    """Two rounded amounts may be off by more than one of them alone.

    Given: A closing that earns 0.00015 by its prices and costs 0.01419 by its execution. Kraken
        books both with four decimals, so the balance can change by 0.00014 more than that.
    When: The log is judged.
    Then: Each amount may be off by less than 0.0001, and one more step is too much for it.
    """
    log = _Log()
    executed = {"a": log.trade(_at(9, 1), "a", "0.0003", price="94599.5")}
    closing = log.trade(_at(9, 5), "b", "-0.0003", price="94600", profit=profit, fee=fee)
    executed["b"] = replace(closing, fee=Decimal("0.01419"))

    verdict = _judge(log, executed)

    assert (verdict.status, verdict.reason) == expected


@pytest.mark.parametrize(
    "values",
    [
        {"funding": None},
        {"kind": "something else"},
        {"booked_at": _at(9, 40)},
        {"asset": _BTC, "old_balance": _ZERO, "new_balance": _ZERO},
    ],
)
def test_entry_that_changes_nothing_disturbs_nobody(values: dict[str, object]) -> None:
    """Without an amount there is nothing to give to anyone.

    Given: A round that was open at 10:00, and an entry for its contract that books nothing.
    When: The log is judged.
    Then: It is complete with the amount of the closing.
    """
    log = _Log()
    executed = {"a": log.trade(_at(9, 5), "a", "0.0003")}
    log.hour(10, "0", **values)
    executed["b"] = log.trade(_at(10, 50), "b", "-0.0003", funding="-0.0003")

    verdict = _judge(log, executed)

    assert (verdict.status, verdict.funding_usd) == ("complete", Decimal("-0.0003"))


def test_entries_before_the_round_are_left_out() -> None:
    """What was booked before the first order belongs to somebody else.

    Given: A complete log, and an amount for the contract that came before the round.
    When: The log is judged.
    Then: The verdict stays the same.
    """
    log, executed = _round()
    plain = _judge(log, executed)
    log.entries.insert(0, replace(log.entries[3], entry_id=400, booked_at=_at(16)))

    assert _judge(log, executed) == plain


@pytest.mark.parametrize("missing", [slice(-2, None), slice(-2, -1), slice(-1, None)])
def test_missing_entry_of_a_trade_leaves_the_funding_unknown(missing: slice) -> None:
    """Without both entries of every execution the log can't tell what was booked.

    Given: A log that misses the closing trade, or only its entry in money or its position.
    When: It is judged for the whole round.
    Then: The reading is partial and has no amount.
    """
    log, executed = _round()
    del log.entries[missing]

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
        log.entries[-1], old_balance=Decimal("0.0004"), new_balance=Decimal("0.0001")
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


def test_half_of_a_foreign_trade_is_enough() -> None:
    """A trade of somebody else shows even if its change of the position is missing.

    Given: A log in which a trade by hand during the round has only its entry in money.
    When: The log is judged.
    Then: The funding is unassigned.
    """
    log, executed = _round()
    foreign = replace(log.entries[0], execution="somebody", booked_at=_at(18, 30))
    log.entries.insert(4, foreign)
    log.entries = [replace(item, entry_id=index) for index, item in enumerate(log.entries, 1)]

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


@pytest.mark.parametrize("index", [0, 3, -2])
@pytest.mark.parametrize(
    "values",
    [
        {"asset": "EUR"},
        {"collateral": "EUR"},
        {"asset": "EUR", "collateral": "USD"},
        {"asset": "", "collateral": "USD"},
        {"asset": "", "collateral": ""},
    ],
)
def test_other_currency_is_never_converted(index: int, values: dict[str, object]) -> None:
    """Only entries in US dollars count, and nothing may speak against the dollar.

    Given: An opening, an hour or a closing whose currency isn't only the US dollar, or which
        doesn't name it as its asset.
    When: The log is judged.
    Then: The funding is unassigned.
    """
    log, executed = _round()
    log.entries[index] = replace(log.entries[index], **values)

    assert _judge(log, executed) == FundingVerdict("unassigned", "other_currency")


@pytest.mark.parametrize(
    ("index", "values"),
    [
        (-2, {"contract": _ETH}),
        (-1, {"contract": _ETH}),
        (-2, {"kind": "futures liquidation"}),
        (-1, {"kind": "futures liquidation"}),
        (-1, {"old_balance": Decimal("0.0002")}),
        (-1, {"funding": Decimal("-0.0001")}),
        (-1, {"asset": "USD"}),
        (-2, {"asset": _BTC}),
        (-2, {"new_balance": Decimal(50)}),
        (-2, {"fee": _ZERO}),
        (-2, {"fee": None}),
        (-2, {"funding": Decimal("-0.0005")}),
        (-2, {"profit": Decimal("0.0001")}),
        (-2, {"profit": Decimal("0.0001"), "new_balance": Decimal("49.9715")}),
        (-2, {"old_balance": None}),
        (-2, {"old_balance": None, "new_balance": None}),
    ],
)
def test_trade_with_contradicting_entries_proves_nothing(
    index: int, values: dict[str, object]
) -> None:
    """Both entries have to tell the same execution, and the balance has to agree with them.

    Given: A closing trade whose entry names another contract, kind, size, amount or asset, or
        whose balance is missing or changes by something else than its profit, fee and funding,
        be it by a single step.
    When: The log is judged.
    Then: The funding is unassigned.
    """
    log, executed = _round()
    log.entries[index] = replace(log.entries[index], **values)

    assert _judge(log, executed) == FundingVerdict("unassigned", "trade_unclear")


def test_trade_with_a_third_entry_proves_nothing() -> None:
    """Two amounts for one execution could both be right.

    Given: A closing trade with two entries in money.
    When: The log is judged.
    Then: The funding is unassigned.
    """
    log, executed = _round()
    log.entries.append(replace(log.entries[-2], entry_id=601))

    assert _judge(log, executed) == FundingVerdict("unassigned", "trade_unclear")


@pytest.mark.parametrize(
    "values",
    [{}, {"funding": None}, {"funding": None, "old_balance": None, "new_balance": None}],
)
def test_booking_without_a_contract_makes_it_unassigned(values: dict[str, object]) -> None:
    """A booking that names no contract could belong to any round.

    Given: A booking of a full hour without a contract during the round. It names its amount,
        or only the balance tells that there is one, or may be one.
    When: The log is judged.
    Then: The funding is unassigned. Before the round it doesn't matter.
    """
    log, executed = _round()
    nameless = replace(log.entries[3], entry_id=504, contract="", **values)
    log.entries[3] = nameless
    assert _judge(log, executed) == FundingVerdict("unassigned", "contract_missing")

    log, executed = _round()
    log.entries.append(replace(nameless, entry_id=77, booked_at=_at(16)))
    assert _judge(log, executed).status == "complete"


def test_hour_cannot_take_its_contract_from_a_trade() -> None:
    """Only the two entries of one trade can speak for each other.

    Given: A trade in another contract, and the booking of an hour that names no contract and
        carries the ID of that trade.
    When: The log is judged.
    Then: The funding is unassigned.
    """
    log = _Log()
    executed = {"a": log.trade(_at(16, 1), "a", "0.0003")}
    for asset in ("USD", _ETH):
        log.add(_at(16, 20), asset, contract=_ETH, execution="other")
    log.hour(17, "-0.0004", contract="", execution="other")
    executed["b"] = log.trade(_at(17, 40), "b", "-0.0003")

    assert _judge(log, executed) == FundingVerdict("unassigned", "contract_missing")


def test_position_can_name_the_contract_for_the_money() -> None:
    """One of the two entries of a trade is enough to tell its contract.

    Given: Trades of the round and of another contract whose entries in money name none.
    When: The log is judged.
    Then: Only the amounts of the round count.
    """
    log = _Log()
    executed = {"a": log.trade(_at(9, 5), "a", "0.0002")}
    for asset, contract in (("USD", ""), (_ETH, _ETH)):
        log.add(_at(9, 20), asset, contract=contract, execution="other", funding=Decimal("-0.0007"))
    executed["b"] = log.trade(_at(9, 50), "b", "-0.0002", funding="-0.0003")
    log.entries[-2] = replace(log.entries[-2], contract="")

    verdict = _judge(log, executed)

    assert (verdict.status, verdict.funding_usd) == ("complete", Decimal("-0.0003"))


def test_other_contracts_and_other_entries_are_left_out() -> None:
    """Only bookings of the round's contract count.

    Given: Bookings of another contract, a transfer, and an entry of the position that changes
        no size and books nothing.
    When: The log is judged.
    Then: The sum is the one of the round alone.
    """
    log = _Log()
    executed = {"a": log.trade(_at(16, 1), "a", "0.0003")}
    log.hour(17, "-0.0004")
    log.hour(17, "0.0009", contract=_ETH)
    log.add(_at(17, 20), _ETH, contract="", funding=Decimal("0.0009"))
    log.hour(18, "25", kind="transfer", contract="", funding=None)
    log.add(_at(18, 30), _BTC)
    executed["b"] = log.trade(_at(18, 40), "b", "-0.0003", funding="0.0001")

    verdict = _judge(log, executed)

    assert (verdict.status, verdict.funding_usd) == ("complete", Decimal("-0.0003"))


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


@pytest.mark.parametrize("index", [-2, -1])
def test_wrong_time_of_the_closing_hides_no_hour(index: int) -> None:
    """Kraken's IDs say what was booked during the round, whatever time an entry has.

    Given: A round over three full hours whose closing has the time of the opening, in its
        entry in money or in the one of the position.
    When: The log is judged.
    Then: Every hour still counts.
    """
    log, executed = _round()
    plain = _judge(log, executed)

    log.entries[index] = replace(log.entries[index], booked_at=_at(16, 1))

    assert plain.funding_usd == Decimal("-0.0005")
    assert _judge(log, executed) == plain


@pytest.mark.parametrize("wrong", [slice(-2, None), slice(-2, -1), slice(-1, None)])
def test_latest_time_of_the_closing_says_how_long_to_wait(wrong: slice) -> None:
    """A round must not end too early because one of its times is wrong.

    Given: A round that ended at 17:20, and one or both entries of its closing say 16:30.
    When: The log is judged shortly before and after the booking of 18:00 has to be there.
    Then: The reading waits for that booking and counts it.
    """
    log = _Log()
    executed = {"a": log.trade(_at(16, 1), "a", "0.0003")}
    log.hour(17, "-0.0004")
    executed["b"] = log.trade(_at(17, 20), "b", "-0.0003")
    log.entries[wrong] = [replace(entry, booked_at=_at(16, 30)) for entry in log.entries[wrong]]

    early = _judge(log, executed, _at(18, 1, 59))
    log.hour(18, "-0.0001")
    late = _judge(log, executed, _at(18, 2))

    assert (early.status, early.reason) == ("partial", "hour_open")
    assert (late.status, late.funding_usd) == ("complete", Decimal("-0.0005"))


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


def test_shared_hour_without_an_amount_disturbs_nobody() -> None:
    """Nothing has to be given to anyone when Kraken booked nothing.

    Given: Two rounds that both ended before 18:00, and a booking of zero at 18:00.
    When: The log is judged for the first one.
    Then: It is complete and doesn't claim that booking.
    """
    log = _Log()
    first = {"a": log.trade(_at(17, 1), "a", "0.0003"), "b": log.trade(_at(17, 5), "b", "-0.0003")}
    log.trade(_at(17, 20), "c", "0.0002")
    log.trade(_at(17, 30), "d", "-0.0002")
    log.hour(18, "0")

    assert _judge(log, first) == FundingVerdict("complete", "", ())


def test_late_booking_is_shared_by_everyone_who_traded_in_its_hour() -> None:
    """A booking stands for its full hour and not for the hour before its own time.

    Given: Another round that ended 30 seconds after 17:00, one that ended at 17:20, and a
        booking for 18:00 that comes almost two minutes late.
    When: The log is judged for the second round.
    Then: The funding is unassigned, because the first one has a part in it.
    """
    log = _Log()
    log.trade(_at(16, 50), "x", "0.0003")
    log.trade(_at(17, 0, 30), "y", "-0.0003")
    executed = {
        "a": log.trade(_at(17, 10), "a", "0.0003"),
        "b": log.trade(_at(17, 20), "b", "-0.0003"),
    }
    log.hour(18, "-0.0001", booked_at=_at(18, 1, 50))

    assert _judge(log, executed) == FundingVerdict("unassigned", "shared_hour")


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


@pytest.mark.parametrize("is_known", [True, False])
@pytest.mark.parametrize(
    ("opened", "first_round", "second_round"),
    [
        (_at(17, 59, 59.9), ("complete", "", _ZERO), ("complete", "", Decimal("-0.0004"))),
        (_at(18), ("unassigned", "shared_hour", None), ("partial", "entry_unclear", None)),
        (_at(18, 0, 30), ("unassigned", "shared_hour", None), ("partial", "entry_unclear", None)),
    ],
)
def test_late_booking_is_for_whoever_was_there_at_its_hour(
    opened: datetime,
    first_round: tuple[str, str, Decimal | None],
    second_round: tuple[str, str, Decimal | None],
    is_known: bool,
) -> None:
    """Who holds the position when Kraken writes the booking says nothing about its hour.

    Given: A round that ended at 17:50, a second one that opens shortly before, at or after
        18:00, and a booking for 18:00 that comes almost two minutes late. The log of the
        second one begins at 18:00 or earlier, so it can lack the first one.
    When: The log is judged for each of them.
    Then: The booking belongs to the second round if that one was open at 18:00. Otherwise
        neither of them gets it, and neither of them is complete without it.
    """
    log = _Log()
    first = {"a": log.trade(_at(17, 20), "a", "0.0003")}
    first["b"] = log.trade(_at(17, 50), "b", "-0.0003")
    second = {"c": log.trade(opened, "c", "0.0002")}
    log.hour(18, "-0.0004", booked_at=_at(18, 1, 50))
    second["d"] = log.trade(_at(18, 30), "d", "-0.0002")

    earlier = _judge(log, first)
    if not is_known:
        del log.entries[:4]
    later = _judge(log, second)

    assert (earlier.status, earlier.reason, earlier.funding_usd) == first_round
    assert (later.status, later.reason, later.funding_usd) == second_round


@pytest.mark.parametrize(
    ("closed", "first_round", "second_round"),
    [
        (_at(18), ("unassigned", None), ("unassigned", None)),
        (_at(18, 0, 0.2), ("complete", _ZERO), ("complete", Decimal("-0.0004"))),
    ],
)
def test_hour_is_for_the_round_that_held_the_position_through_it(
    closed: datetime,
    first_round: tuple[str, Decimal | None],
    second_round: tuple[str, Decimal | None],
) -> None:
    """A position that ends exactly at the full hour may have nothing to do with its booking.

    Given: A round that ended at 17:10, another one from 17:20 until the full hour or shortly
        after it, and a booking for that hour behind both.
    When: The log is judged for each of them.
    Then: The second one gets the booking, and the first one is complete without it. But if the
        second one ended exactly at the hour, neither of them gets it.
    """
    log = _Log()
    first = {"a": log.trade(_at(17, 1), "a", "0.0003")}
    first["b"] = log.trade(_at(17, 10), "b", "-0.0003")
    second = {"c": log.trade(_at(17, 20), "c", "0.0002")}
    second["d"] = log.trade(closed, "d", "-0.0002")
    log.hour(18, "-0.0004")

    earlier, later = _judge(log, first), _judge(log, second)

    assert (earlier.status, earlier.funding_usd) == first_round
    assert (later.status, later.funding_usd) == second_round


def test_hour_is_unclear_if_the_position_changes_hands_before_its_booking() -> None:
    """Who held the position at the hour and who holds it at the booking can be two rounds.

    Given: A round that ended at 17:10, one from 17:20 until 0.2 seconds after 18:00, and one
        that opens 0.1 seconds later, still before the booking.
    When: The log is judged for each of them.
    Then: The booking can't be the first one's. The other two can't be told apart.
    """
    log = _Log()
    first = {"a": log.trade(_at(17, 1), "a", "0.0003")}
    first["b"] = log.trade(_at(17, 10), "b", "-0.0003")
    second = {"c": log.trade(_at(17, 20), "c", "0.0002")}
    second["d"] = log.trade(_at(18, 0, 0.2), "d", "-0.0002")
    third = {"e": log.trade(_at(18, 0, 0.3), "e", "0.0001")}
    log.hour(18, "-0.0004")
    third["f"] = log.trade(_at(18, 20), "f", "-0.0001")

    assert _judge(log, first) == FundingVerdict("complete", "", ())
    assert _judge(log, second) == FundingVerdict("unassigned", "shared_hour")
    assert _judge(log, third) == FundingVerdict("partial", "entry_unclear", ())


@pytest.mark.parametrize(
    ("booked", "first_round", "second_round"),
    [
        (_at(17, 59, 56), ("partial", "entry_unclear", None), ("complete", "", _ZERO)),
        (_at(17, 59, 59), ("unassigned", "shared_hour", None), ("partial", "entry_unclear", None)),
        (_at(18), ("complete", "", _ZERO), ("complete", "", Decimal("-0.0004"))),
        (_at(18, 0, 0.488), ("complete", "", _ZERO), ("complete", "", Decimal("-0.0004"))),
        (_at(18, 2), ("complete", "", _ZERO), ("complete", "", Decimal("-0.0004"))),
        (_at(18, 2, 1), ("complete", "", _ZERO), ("partial", "entry_unclear", None)),
    ],
)
def test_booking_is_for_an_hour_that_is_over(
    booked: datetime,
    first_round: tuple[str, str, Decimal | None],
    second_round: tuple[str, str, Decimal | None],
) -> None:
    """Kraken can't know the funding of an hour before that hour is over.

    Given: A round that ended at 17:10, another one that opens two seconds before 18:00, and a
        booking from before the second opening, from shortly before 18:00, or from then on.
    When: Each of them is judged with the part of the log that is read for it.
    Then: From 18:00 until two minutes later the amount is the second one's, which held the
        position. Otherwise nobody gets it, and a round that it could belong to isn't complete.
    """
    log, opened = _Log(), _at(17, 59, 58)
    first = {"a": log.trade(_at(17, 1), "a", "0.0003")}
    first["b"] = log.trade(_at(17, 10), "b", "-0.0003")
    if booked < opened:
        log.hour(18, "-0.0004", booked_at=booked)
    second = {"c": log.trade(opened, "c", "0.0002")}
    if booked > opened:
        log.hour(18, "-0.0004", booked_at=booked)
    second["d"] = log.trade(_at(18, 30), "d", "-0.0002")
    whole = log.entries

    log.entries = [entry for entry in whole if entry.booked_at <= _at(18, 2)]
    earlier = _judge(log, first)
    log.entries = [entry for entry in whole if entry.booked_at >= _at(17)]
    later = _judge(log, second)

    assert (earlier.status, earlier.reason, earlier.funding_usd) == first_round
    assert (later.status, later.reason, later.funding_usd) == second_round


@pytest.mark.parametrize("late", ["execution", "money", "position"])
def test_latest_time_of_the_opening_says_whether_an_hour_counts(late: str) -> None:
    """One wrong time must not give a round the hour before its opening.

    Given: A round whose opening has a time after 17:00 in only one of its three places, and a
        booking for 17:00 behind it.
    When: The log is judged.
    Then: The booking isn't counted, and the reading stays partial.
    """
    log = _Log()
    before, after = _at(16, 59, 50), _at(17, 0, 20)
    executed = {"a": log.trade(before, "a", "0.0003")}
    if late == "execution":
        executed["a"] = replace(executed["a"], executed_at=after)
    else:
        index = {"money": 0, "position": 1}[late]
        log.entries[index] = replace(log.entries[index], booked_at=after)
    log.hour(17, "-0.0004", booked_at=_at(17, 0, 40))
    log.hour(18, "-0.0002")
    executed["b"] = log.trade(_at(18, 30), "b", "-0.0003")

    verdict = _judge(log, executed)

    assert (verdict.status, verdict.reason) == ("partial", "entry_unclear")
    assert verdict.funding_usd == Decimal("-0.0002")


def test_very_late_booking_is_nobodys_even_if_somebody_holds_the_position() -> None:
    """A booking that stands for no full hour can belong to everybody who was there before.

    Given: A round that was open at 17:00 and ended at 17:50, another one that opened two
        minutes later, and the booking for 17:00 that comes only at 17:55.
    When: The log is judged for each of them.
    Then: No reading is complete, and no sum has that amount.
    """
    log = _Log()
    first = {"a": log.trade(_at(16, 30), "a", "0.0003")}
    first["b"] = log.trade(_at(17, 50), "b", "-0.0003")
    second = {"c": log.trade(_at(17, 52), "c", "0.0002")}
    log.hour(17, "-0.0004", booked_at=_at(17, 55))
    second["d"] = log.trade(_at(17, 58), "d", "-0.0002")

    assert _judge(log, first) == FundingVerdict("unassigned", "shared_hour")
    assert _judge(log, second) == FundingVerdict("partial", "entry_unclear", ())


@pytest.mark.parametrize("fee", ["0.00004", "0"])
def test_fee_of_zero_has_to_be_named(fee: str) -> None:
    """A missing fee is no evidence that nothing was charged.

    Given: A closing whose execution costs nothing or less than Kraken can book, and whose
        entry in money names a fee of zero or none at all.
    When: The log is judged.
    Then: Only the named zero confirms the executions.
    """
    log = _Log()
    executed = {"a": log.trade(_at(9, 5), "a", "0.0003")}
    executed["b"] = replace(log.trade(_at(9, 50), "b", "-0.0003", fee="0"), fee=Decimal(fee))
    trades = RoundTrades(_BTC, executed, True)

    named = judge_round_funding(log.entries, trades, _LATER)
    log.entries[-2] = replace(log.entries[-2], fee=None)
    missing = judge_round_funding(log.entries, trades, _LATER)

    assert named.status == "complete"
    assert named.executions is not None
    assert [item.fee_usd for item in named.executions] == [Decimal("0.0141"), _ZERO]
    assert missing == FundingVerdict("unassigned", "trade_unclear")


def test_entry_with_two_contents_ends_the_reading() -> None:
    """Two different values for the same ID mean that the log can't be trusted at all.

    Given: One ID with two amounts.
    When: The log is judged.
    Then: It is refused.
    """
    log, executed = _round()
    log.entries.append(replace(log.entries[3], funding=Decimal("0.5")))

    with pytest.raises(FundingLogError, match="different values"):
        _judge(log, executed)


@pytest.mark.parametrize("field", ["old_balance", "new_balance"])
def test_position_without_its_size_is_refused(field: str) -> None:
    """Nobody can tell whose position it was without the size.

    Given: An entry for the position of a trade.
    When: One of its sizes is missing.
    Then: There is no such entry. In money the same is allowed, but it is no zero.
    """
    log, _ = _round()
    missing: dict[str, object] = {field: None}

    with pytest.raises(FundingLogError, match="an entry for a position has no size"):
        replace(log.entries[-1], **missing)
    assert replace(log.entries[-2], **missing).change is None


@pytest.mark.parametrize("is_alone", [True, False])
def test_confirmed_executions_keep_the_booked_fee(is_alone: bool) -> None:
    """The log proves what was traded even if the funding can't be given to the round.

    Given: A round whose closing has more decimals in the history of executions than in the
        account log, alone or next to a trade by hand.
    When: The log is judged.
    Then: Both executions are there, oldest first, with the fee that was booked.
    """
    log = _Log()
    executed = {"b": log.trade(_at(9, 5), "b", "0.0002", price="94010.5")}
    if not is_alone:
        log.trade(_at(9, 20), "somebody", "0.0001")
        log.trade(_at(9, 30), "somebody else", "-0.0001")
    closing = log.trade(_at(9, 50), "a", "-0.0002", price="94010.5", fee="0.0094")
    executed = {"a": replace(closing, fee=Decimal("0.00940105"))} | executed

    verdict = judge_round_funding(log.entries, RoundTrades(_BTC, executed, True), _LATER)

    assert verdict.status == ("complete" if is_alone else "unassigned")
    price = Decimal("94010.5")
    size = Decimal("0.0002")
    assert verdict.executions == (
        RoundExecution(
            "b", "order-b", TradeSideEnum.BUY, _at(9, 5), size, price, Decimal("0.0141")
        ),
        RoundExecution(
            "a", "order-a", TradeSideEnum.SELL, _at(9, 50), size, price, Decimal("0.0094")
        ),
    )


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
