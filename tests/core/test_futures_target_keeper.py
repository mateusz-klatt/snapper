"""Verify the rules of the futures target keeper at their boundaries."""

from dataclasses import replace
from datetime import UTC
from datetime import date
from datetime import datetime
from datetime import time
from datetime import timedelta
from decimal import Decimal
from itertools import permutations
from zoneinfo import ZoneInfo

import pytest

from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import BLIND_LOOKS
from snapper.core.futures_target_keeper import EMPTY
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import FILL_PREFIX
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import REFUSED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperAccount
from snapper.core.futures_target_keeper import KeeperLook
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPlan
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperPurpose
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import KeeperWait
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.futures_target_keeper import decide
from snapper.core.futures_target_keeper import find_troubles
from snapper.core.futures_target_keeper import parse_close_deadline
from snapper.core.futures_target_keeper import read_rounds
from snapper.core.futures_target_keeper import total_result
from snapper.core.futures_target_keeper import with_close_deadline
from snapper.core.types import TradeSide
from snapper.core.types import TradeSideEnum

BUY, SELL = TradeSideEnum.BUY, TradeSideEnum.SELL
DAY = date(2026, 12, 16)
ZONE = ZoneInfo("Europe/Berlin")
SCOPE = KeeperScope("01975a8b-3c7d-7000-8000-aaaaaaaaaaaa", "live", "ETH-USD-PERP")
PLAN = KeeperPlan(
    scope=SCOPE,
    value_usd=Decimal(25),
    zone=ZONE,
    open_from=time(9),
    open_until=time(10),
    close_at=time(15),
    equity_floor_usd=Decimal(50),
    loss_limit_usd=Decimal(20),
)
PRICE = Decimal(1600)
LOT = Decimal("0.015")
NOTHING = Decimal(0)
SECOND = timedelta(seconds=1)


def _at(clock: str, day: date = DAY) -> datetime:
    """Return a time of day in the zone of the plan, as UTC."""
    return datetime.combine(day, time.fromisoformat(clock), ZONE).astimezone(UTC)


def _wish(side: TradeSide | None = BUY, decided: str = "09:02", number: int = 0) -> KeeperWish:
    """Return a wish of the strategy, or of an operator."""
    return KeeperWish(side, _at(decided), "because of a test", number)


def _look(
    clock: str, size: str | None = "0", wish: KeeperWish | None = None, repeats: int = 2
) -> KeeperLook:
    """Return a look without any obstacle. The size None stands for a failed read."""
    now = _at(clock)
    position = None if size is None else KeeperPosition(Decimal(size), now, now, repeats)
    account = KeeperAccount(now, 0, Decimal(60), PRICE, now)
    return KeeperLook(now, wish=wish, position=position, account=account)


def _record(
    event: str,
    size: str = "0",
    clock: str = "09:03",
    *,
    purpose: KeeperPurpose = "open",
    attempt: int = 1,
) -> KeeperRecord:
    """Return one record of a long round of the strategy."""
    order = KeeperOrder(SCOPE, DAY, 0, purpose, attempt)
    side = BUY if purpose == "open" else SELL
    ends_at = _at("15:00") if (event, purpose) == (SENT, "open") else None
    return KeeperRecord(order, event, side, Decimal(size), _at(clock), PRICE, ends_at=ends_at)


def _held(size: str = "0.015") -> list[KeeperRecord]:
    """Return the records of an opening order that was executed at 09:03."""
    return [_record(SENT, "0.015"), _record(ACCEPTED, size)]


def _closing(
    event: str | None, size: str = "0", clock: str = "15:01", attempt: int = 1
) -> list[KeeperRecord]:
    """Return a closing order for the whole lot, with one answer if there is any."""
    sent = _record(SENT, "0.015", clock, purpose="close", attempt=attempt)
    if event is None:
        return [sent]
    return [sent, _record(event, size, clock, purpose="close", attempt=attempt)]


def _finished(event: str, size: str = "0") -> list[KeeperRecord]:
    """Return a finished round whose closing order of 15:01 got this answer."""
    return [*_held(), *_closing(event, size), _record(FINISHED, clock="15:03")]


@pytest.mark.parametrize("side", [BUY, SELL])
@pytest.mark.parametrize("clock", ["09:00", "09:59:59"])
def test_opening_order(side: TradeSide, clock: str) -> None:
    """Open what the strategy wants while there is time for it.

    Given: A wish of today, no position and nothing that speaks against an order.
    When: The time for opening orders begins or is almost over.
    Then: The first order of the round asks for 25 USD, rounded down, and names its end.
    """
    wish = replace(_wish(side), decided_at=_at("09:00"))
    record = decide(PLAN, (), _look(clock, wish=wish))
    assert record == KeeperRecord(
        KeeperOrder(SCOPE, DAY, 0, "open", 1),
        SENT,
        side,
        LOT,
        _at(clock),
        PRICE,
        reason="because of a test",
        ends_at=_at("15:00"),
    )


@pytest.mark.parametrize(
    ("look", "reason"),
    [
        (_look("09:03"), "no position is wanted"),
        (_look("09:03", wish=_wish(None)), "no position is wanted"),
        (_look("08:59:59", wish=_wish()), "it is not the time for opening orders"),
        (_look("10:00", wish=_wish()), "it is not the time for opening orders"),
        (_look("09:03", wish=_wish(decided="08:59")), "it is not the time for opening orders"),
        (_look("09:03", None, _wish()), "Kraken could not be read"),
        (_look("09:03", "0.001", _wish()), "there is a position already"),
        (_look("09:03", "-0.001", _wish()), "there is a position already"),
    ],
)
def test_reasons_not_to_open(look: KeeperLook, reason: str) -> None:
    """Open nothing outside the time for it, without a wish and next to a position.

    Given: No round of today.
    When: One thing speaks against an opening order.
    Then: The keeper waits and says what it is.
    """
    assert decide(PLAN, (), look) == KeeperWait(reason)


@pytest.mark.parametrize(
    ("field", "allowed", "forbidden", "reason"),
    [
        ("read_at", _at("09:02:50"), _at("09:02:49"), "too old numbers"),
        ("open_orders", 0, 1, "there is an open order"),
        ("equity_usd", Decimal(50), Decimal("49.99"), "the account holds too little"),
        ("price_at", _at("09:00"), _at("08:59:59"), "the last price is too old"),
        ("last_price", Decimal(25000), Decimal(25001), "there is no usable price or size"),
        ("last_price", Decimal(1), NOTHING, "there is no usable price or size"),
    ],
)
def test_account_must_allow_an_opening_order(
    field: str, allowed: object, forbidden: object, reason: str
) -> None:
    """Open only with fresh numbers that leave no doubt.

    Given: A wish and an account with one number at its limit.
    When: That number is just inside and just outside.
    Then: There is an order inside, and outside the reason not to send one.
    """
    look = _look("09:03", wish=_wish())
    assert look.account is not None
    inside = replace(look, account=replace(look.account, **{field: allowed}))
    outside = replace(look, account=replace(look.account, **{field: forbidden}))
    assert isinstance(decide(PLAN, (), inside), KeeperRecord)
    assert decide(PLAN, (), outside) == KeeperWait(reason)


def test_position_must_be_as_fresh_as_the_account() -> None:
    """Open nothing on an old position, even when the account was just read.

    Given: A wish and a fresh account.
    When: The position is ten seconds old, and one second older.
    Then: There is an order first, and no order after that.
    """
    look = _look("09:03", wish=_wish())
    assert look.position is not None
    limit = _at("09:02:50")
    older = _at("09:02:49")
    inside = replace(look, position=replace(look.position, read_at=limit, server_time=limit))
    outside = replace(look, position=replace(look.position, read_at=older, server_time=older))
    assert isinstance(decide(PLAN, (), inside), KeeperRecord)
    assert decide(PLAN, (), outside) == KeeperWait("too old numbers")


@pytest.mark.parametrize("sign", [1, -1])
def test_clocks_must_agree(sign: int) -> None:
    """Open nothing while our clock and Kraken's tell different times.

    Given: A wish and a reply with Kraken's time.
    When: The clocks differ by five seconds, and by more.
    Then: Five seconds are allowed, more is not and is also reported.
    """
    look = _look("09:03", wish=_wish())
    assert look.position is not None
    close, far = (
        replace(
            look, position=replace(look.position, server_time=look.now + sign * seconds * SECOND)
        )
        for seconds in (5, 6)
    )
    assert isinstance(decide(PLAN, (), close), KeeperRecord)
    assert find_troubles((), close) == ()
    assert decide(PLAN, (), far) == KeeperWait("our clock and Kraken's differ")
    assert find_troubles((), far) == ("clocks_differ",)


def test_platform_and_losses_can_forbid_opening() -> None:
    """Obey the stop of the platform and the keeper's own loss limit.

    Given: A wish and a plan with a loss limit of 20 USD.
    When: The platform names an obstacle, or the own loss reaches the limit.
    Then: Nothing is opened. One cent less than the limit is still allowed.
    """
    look = _look("09:03", wish=_wish())
    assert decide(PLAN, (), replace(look, obstacle="live is halted")) == KeeperWait(
        "live is halted"
    )
    assert decide(PLAN, (), replace(look, result_usd=Decimal(-20))) == KeeperWait(
        "the loss limit is reached"
    )
    assert isinstance(decide(PLAN, (), replace(look, result_usd=Decimal("-19.99"))), KeeperRecord)


@pytest.mark.parametrize(
    ("answers", "attempt"),
    [
        ([EXPIRED], 2),
        ([REFUSED], None),
        ([EXPIRED, EXPIRED], None),
        ([EXPIRED, REFUSED], None),
    ],
)
def test_only_an_expired_order_is_sent_again(answers: list[str], attempt: int | None) -> None:
    """Open at most once a day, except when Kraken says that the deadline had passed.

    Given: Opening orders of today that executed nothing, each with its answer.
    When: The strategy still wants the position.
    Then: Only a single expired order leads to a second one.
    """
    records = []
    for number, event in enumerate(answers, start=1):
        records.append(_record(SENT, "0.015", attempt=number))
        records.append(_record(event, attempt=number))
    answer = decide(PLAN, read_rounds(records), _look("09:20", wish=_wish()))
    if attempt is None:
        assert answer == KeeperWait("the opening order of this round has already been sent")
    else:
        assert isinstance(answer, KeeperRecord)
        assert answer.order == KeeperOrder(SCOPE, DAY, 0, "open", attempt)


@pytest.mark.parametrize(("clock", "is_sent"), [("09:03:14", False), ("09:03:15", True)])
@pytest.mark.parametrize(
    ("orders", "attempt"),
    [({0: "09:03"}, 2), ({1: "09:03"}, 1), ({1: "08:10", 0: "09:03"}, 2)],
)
def test_pause_before_an_opening_order(
    orders: dict[int, str], attempt: int, clock: str, is_sent: bool
) -> None:
    """Give Kraken 15 seconds before an opening order too.

    Given: Orders whose deadline had passed: one of the strategy, one of a test by hand, or
        both. The last one is of 09:03.
    When: The strategy wants its position right before the pause is over, and right after.
    Then: The order leaves only after the pause.
    """
    records = []
    for number, sent_at in orders.items():
        for record in (_record(SENT, "0.015", sent_at), _record(EXPIRED, clock=sent_at)):
            records.append(replace(record, order=replace(record.order, round_number=number)))
    answer = decide(PLAN, read_rounds(records), _look(clock, wish=_wish()))
    if is_sent:
        assert isinstance(answer, KeeperRecord)
        assert answer.order == KeeperOrder(SCOPE, DAY, 0, "open", attempt)
    else:
        assert answer == KeeperWait("the last order is less than 15 seconds old")


def test_nothing_is_opened_after_a_round_is_closed() -> None:
    """Don't open again on the same day, but do so on the next one.

    Given: A round that was closed early and is finished.
    When: The strategy wants a position on the same day, and on the next.
    Then: Only the next day gets an opening order.
    """
    records = [*_held(), *_closing(ACCEPTED, "0.015", "09:10"), _record(FINISHED, clock="09:12")]
    rounds = read_rounds(records)
    assert decide(PLAN, rounds, _look("09:20", wish=_wish())) == KeeperWait(
        "the opening order of this round has already been sent"
    )
    tomorrow = date(2026, 12, 17)
    look = _look("09:03", wish=_wish())
    assert look.position is not None and look.account is not None
    now = _at("09:03", tomorrow)
    later = replace(
        look,
        now=now,
        wish=KeeperWish(SELL, now, "tomorrow"),
        position=replace(look.position, read_at=now, server_time=now),
        account=replace(look.account, read_at=now, price_at=now),
    )
    answer = decide(PLAN, rounds, later)
    assert isinstance(answer, KeeperRecord)
    assert answer.order == KeeperOrder(SCOPE, tomorrow, 0, "open", 1)


def test_round_by_hand() -> None:
    """Let an operator try a smaller position at any time of the day.

    Given: A finished round of the strategy and a test of 0.001 ETH at 20:00.
    When: The test is asked for, one that is larger than the plan allows, one between two
        steps and one below the first step.
    Then: It gets its own round that ends after an hour, never more than the plan's size, and
        always a multiple of the step.
    """
    rounds = read_rounds([*_held(), _record(FINISHED, clock="15:03")])
    small = replace(_wish(SELL, "19:59", number=1), size=Decimal("0.001"))
    answer = decide(PLAN, rounds, _look("20:00", wish=small))
    assert isinstance(answer, KeeperRecord)
    assert answer.order == KeeperOrder(SCOPE, DAY, 1, "open", 1)
    assert (answer.side, answer.size, answer.ends_at) == (SELL, Decimal("0.001"), _at("21:00"))
    for asked, size in ((Decimal(1), LOT), (Decimal("0.0029"), Decimal("0.002"))):
        other = decide(PLAN, rounds, _look("20:00", wish=replace(small, size=asked)))
        assert isinstance(other, KeeperRecord)
        assert other.size == size
    tiny = _look("20:00", wish=replace(small, size=Decimal("0.0009")))
    assert decide(PLAN, rounds, tiny) == KeeperWait("there is no usable price or size")


def test_test_by_hand_starts_soon_and_only_once() -> None:
    """Forget a test that could not start within five minutes, also around midnight.

    Given: A test that was asked for at 23:58.
    When: The keeper sees it just within five minutes, at five minutes, with a clock that is
        a second behind, and again after the round of that evening has failed.
    Then: Only the first look opens it, and the round belongs to the day of the wish.
    """
    wish = replace(_wish(decided="23:58", number=1), size=Decimal("0.001"))
    now = wish.decided_at + timedelta(minutes=5)
    fresh = _look("09:03", wish=wish)
    assert fresh.position is not None and fresh.account is not None
    late = replace(
        fresh,
        now=now,
        position=replace(fresh.position, read_at=now, server_time=now),
        account=replace(fresh.account, read_at=now, price_at=now),
    )
    in_time = replace(late, now=now - SECOND)
    early = replace(late, now=wish.decided_at - SECOND)
    for look in (early, late):
        assert decide(PLAN, (), look) == KeeperWait("it is not the time for opening orders")
    record = decide(PLAN, (), in_time)
    assert isinstance(record, KeeperRecord)
    assert record.order == KeeperOrder(SCOPE, DAY, 1, "open", 1)
    failed = read_rounds([record, replace(record, event=REFUSED, size=NOTHING)])
    assert decide(PLAN, failed, in_time) == KeeperWait(
        "the opening order of this round has already been sent"
    )


@pytest.mark.parametrize("wish", [None, _wish(BUY), _wish(SELL, number=1), _wish(None, number=1)])
def test_position_is_held(wish: KeeperWish | None) -> None:
    """Hold the position while nobody asks for its end.

    Given: A long position of the strategy.
    When: The strategy is silent or repeats its wish, or a wish belongs to another round.
    Then: Nothing happens until the last second.
    """
    answer = decide(PLAN, read_rounds(_held()), _look("14:59:59", "0.015", wish))
    assert answer == KeeperWait("holding until 2026-12-16 14:00 UTC")


@pytest.mark.parametrize(
    ("clock", "wish", "reason"),
    [
        ("15:00", _wish(BUY), "the time of the position is over"),
        ("15:00", None, "the time of the position is over"),
        ("11:00", _wish(None), "because of a test"),
        ("11:00", _wish(SELL), "because of a test"),
    ],
)
@pytest.mark.parametrize("plan", [PLAN, None])
def test_position_is_closed(
    clock: str, wish: KeeperWish | None, reason: str, plan: KeeperPlan | None
) -> None:
    """Close at the end of the round or as soon as the strategy wants something else.

    Given: A long position, with a plan and without any valid settings.
    When: Its time is over, or the newest wish is another one.
    Then: The first closing order sells exactly the lot.
    """
    answer = decide(plan, read_rounds(_held()), _look(clock, "0.015", wish))
    assert answer == KeeperRecord(
        KeeperOrder(SCOPE, DAY, 0, "close", 1), SENT, SELL, LOT, _at(clock), PRICE, reason=reason
    )


def test_without_a_plan_nothing_is_opened() -> None:
    """Need valid settings to open, but not to close.

    Given: No plan and no round.
    When: The strategy wants a position.
    Then: The keeper waits.
    """
    assert decide(None, (), _look("09:03", wish=_wish())) == KeeperWait("there is no plan")


def test_later_clock_ends_the_round() -> None:
    """Close by Kraken's clock if ours is slow.

    Given: A long position, and a clock of ours that is an hour behind.
    When: Kraken's reply says that the time is over.
    Then: The position is closed.
    """
    look = _look("14:00", "0.015")
    assert look.position is not None
    late = replace(look, position=replace(look.position, server_time=_at("15:00")))
    assert isinstance(decide(PLAN, read_rounds(_held()), late), KeeperRecord)


@pytest.mark.parametrize(
    ("answer", "shown", "size"),
    [
        (None, "0.010", "0.010"),
        (None, "0.020", "0.015"),
        ("0.010", "0.010", "0.010"),
        ("0.010", "0.015", "0.010"),
        ("0.015", "0.015", "0.015"),
    ],
)
def test_only_the_own_part_is_closed(answer: str | None, shown: str, size: str) -> None:
    """Close what Kraken shows, but never more than the round can hold.

    Given: An opening order over 0.015 without an answer, or with the executed size.
    When: Its time is over and Kraken shows a position.
    Then: The smaller one of both sizes is closed.
    """
    records = _held(answer) if answer else [_record(SENT, "0.015")]
    record = decide(PLAN, read_rounds(records), _look("15:00", shown))
    assert isinstance(record, KeeperRecord)
    assert record.size == Decimal(size)


def test_short_position_is_bought_back() -> None:
    """Close a short position with a buy order.

    Given: A short position of the strategy.
    When: Its time is over.
    Then: The lot is bought.
    """
    records = [replace(record, side=SELL) for record in _held()]
    record = decide(PLAN, read_rounds(records), _look("15:00", "-0.015"))
    assert isinstance(record, KeeperRecord)
    assert (record.side, record.size) == (BUY, LOT)


@pytest.mark.parametrize(
    ("clock", "is_sent"),
    [("15:01:00", False), ("15:01:14", False), ("15:01:15", True), ("15:00:59", True)],
)
def test_pause_between_two_orders(clock: str, is_sent: bool) -> None:
    """Give Kraken 15 seconds before the next order.

    Given: A closing order of 15:01 that only closed a part.
    When: The keeper looks again within 15 seconds, after them, or with a clock that was
        set back.
    Then: The second order leaves only after the pause, and a clock that was set back
        doesn't hold it up.
    """
    rounds = read_rounds([*_held(), *_closing(ACCEPTED, "0.005")])
    answer = decide(PLAN, rounds, replace(_look(clock, "0.010"), wish=_wish(None)))
    if is_sent:
        assert isinstance(answer, KeeperRecord)
        assert (answer.order.attempt, answer.size) == (2, Decimal("0.010"))
    else:
        assert answer == KeeperWait("the last order is less than 15 seconds old")


def test_unreadable_position_is_closed_from_the_records() -> None:
    """Close without Kraken's position after two failed looks.

    Given: A long position whose time is over.
    When: Kraken's position can't be read once, twice, and after an order that found nothing.
    Then: The second failure sends the order for the own size, and the empty answer ends that.
    """
    blind = _look("15:02", None)
    rounds = read_rounds(_held())
    unread = KeeperWait("Kraken's position could not be read")
    assert decide(PLAN, rounds, replace(blind, blind_looks=1)) == unread
    record = decide(PLAN, rounds, replace(blind, blind_looks=2, account=None))
    assert isinstance(record, KeeperRecord)
    assert (record.size, record.price) == (LOT, None)
    assert record.reason == "the time of the position is over, Kraken can't be read"
    empty = read_rounds([*_held(), *_closing(EMPTY)])
    assert decide(PLAN, empty, replace(blind, blind_looks=9)) == unread


def test_missing_position_needs_a_second_witness() -> None:
    """Believe a reply without a position only when a closing order found nothing either.

    Given: A position that was opened for certain, and Kraken's replies without one.
    When: Its time is over, and later Kraken had nothing to reduce.
    Then: First the keeper sends the order anyway, then it finishes the round.
    """
    first = decide(PLAN, read_rounds(_held()), _look("15:00", "0"))
    assert isinstance(first, KeeperRecord)
    assert (first.event, first.size) == (SENT, LOT)
    assert first.reason == "the time of the position is over, Kraken shows no position"
    empty = read_rounds([*_held(), *_closing(EMPTY)])
    last = decide(PLAN, empty, _look("15:02", "0"))
    assert isinstance(last, KeeperRecord)
    assert (last.event, last.order.purpose, last.size) == (FINISHED, "open", NOTHING)


@pytest.mark.parametrize("shown", ["0", None])
def test_opening_order_on_its_way_is_awaited(shown: str | None) -> None:
    """Don't take an opening order for lost while Kraken can still execute it.

    Given: An opening order of 09:03 without an answer. The strategy has changed its mind,
        and Kraken shows no position or can't be read.
    When: The order is almost a minute old, and a minute.
    Then: The keeper first waits and then closes the whole size.
    """
    rounds = read_rounds([_record(SENT, "0.015")])
    early, late = (
        replace(_look(clock, shown, _wish(None)), blind_looks=9) for clock in ("09:03:59", "09:04")
    )
    assert decide(PLAN, rounds, early) == KeeperWait("the opening order may still be executed")
    record = decide(PLAN, rounds, late)
    assert isinstance(record, KeeperRecord)
    assert (record.order.purpose, record.size) == ("close", LOT)


@pytest.mark.parametrize(
    ("answer", "clock", "unproven"),
    [(None, "09:03:59", "0.015"), (None, "09:04", "0"), ("0.015", "09:03:59", "0")],
)
def test_early_empty_answer_proves_nothing(answer: str | None, clock: str, unproven: str) -> None:
    """Believe that nothing is left only if no opening order could still follow.

    Given: An opening order of 09:03 with or without an answer.
    When: Kraken had nothing to reduce within a minute, and after it.
    Then: The size stays unproven only within the minute and without an answer.
    """
    opening = _held(answer) if answer else [_record(SENT, "0.015")]
    [item] = read_rounds([*opening, *_closing(EMPTY, clock=clock)])
    assert item.unproven == Decimal(unproven)
    assert not item.is_over


@pytest.mark.parametrize("event", [EXPIRED, REFUSED, None])
def test_closing_goes_on_without_a_real_answer(event: str | None) -> None:
    """Send the next closing order when the last one proved nothing.

    Given: A closing order that expired, was refused for any other reason or got no answer,
        and no position in the reply.
    When: The pause is over.
    Then: Another order asks Kraken again.
    """
    rounds = read_rounds([*_held(), *_closing(event)])
    record = decide(PLAN, rounds, _look("15:02", "0"))
    assert isinstance(record, KeeperRecord)
    assert (record.event, record.order.attempt) == (SENT, 2)


def test_lost_records_do_not_repeat_an_order_id() -> None:
    """Count on from the last closing order that is known, not from the number of them.

    Kraken refuses an ID that it knows, so an order with an old ID closes nothing.

    Given: Closing orders 1 and 3. The second one was sent while the database was away, and a
        restart lost its records.
    When: A part of the position is still there.
    Then: The next order is number 4.
    """
    closings = [*_closing(ACCEPTED, "0.004"), *_closing(ACCEPTED, "0.005", "15:02", attempt=3)]
    record = decide(PLAN, read_rounds([*_held(), *closings]), _look("15:03", "0.006"))
    assert isinstance(record, KeeperRecord)
    assert (record.order.attempt, record.size) == (4, Decimal("0.006"))


@pytest.mark.parametrize(
    ("clock", "repeats", "is_finished"),
    [("15:01:59", 2, False), ("15:02", 1, False), ("15:02", 2, True)],
)
def test_round_is_finished_after_a_second_look(clock: str, repeats: int, is_finished: bool) -> None:
    """Finish a round a minute after its last order, and only after two equal looks.

    Given: A position that was closed completely at 15:01.
    When: Kraken shows no position, once or twice, before and after a minute.
    Then: The round is finished only when both conditions are met.
    """
    rounds = read_rounds([*_held(), *_closing(ACCEPTED, "0.015")])
    answer = decide(PLAN, rounds, _look(clock, "0", repeats=repeats))
    if is_finished:
        assert isinstance(answer, KeeperRecord)
        assert answer.event == FINISHED
        assert read_rounds([*_held(), answer])[0].is_over
    else:
        assert answer == KeeperWait("the position is closed, one more look has to confirm it")


def test_yesterday_is_closed_before_today_opens() -> None:
    """Clean up first, whatever the strategy wants today.

    Given: A position of yesterday that nobody closed.
    When: The strategy wants a new one this morning.
    Then: The first order closes yesterday's position and belongs to its round.
    """
    yesterday = date(2026, 12, 15)
    records = [
        replace(
            record,
            order=replace(record.order, trading_day=yesterday),
            happened_at=_at("09:03", yesterday),
            ends_at=_at("15:00", yesterday),
        )
        for record in _held()
    ]
    record = decide(PLAN, read_rounds(records), _look("09:03", "0.015", _wish()))
    assert isinstance(record, KeeperRecord)
    assert record.order == KeeperOrder(SCOPE, yesterday, 0, "close", 1)


def _two_rounds() -> list[KeeperRecord]:
    """Return the strategy's position and one of a test by hand that ends at 10:10."""
    test = [
        replace(record, order=replace(record.order, round_number=1), happened_at=_at("09:10"))
        for record in _held()
    ]
    return [*_held(), replace(test[0], ends_at=_at("10:10")), test[1]]


@pytest.mark.parametrize(
    ("clock", "extra", "shown", "expected"),
    [
        ("10:09:59", 0, "0.030", None),
        ("10:10", 0, "0.030", (1, "close", "0.015")),
        ("10:12", 1, "0.015", (1, "open", "0")),
        ("10:12", 2, "0.015", None),
        ("15:00", 2, "0.015", (0, "close", "0.015")),
        ("15:00", 0, "0.030", (0, "close", "0.015")),
    ],
)
def test_two_open_rounds_are_closed_one_by_one(
    clock: str, extra: int, shown: str, expected: tuple[int, str, str] | None
) -> None:
    """Close every round at its own end, also when another one is still held.

    Two loops that saw different wishes can open two rounds.

    Given: A position of the strategy until 15:00 and one of a test until 10:10.
    When: The test is over, its closing order was executed, and its round is finished.
    Then: Each time only the round whose end has come gets an order, over its own size.
    """
    closing = _closing(ACCEPTED, "0.015", "10:10")
    finished = _record(FINISHED, clock="10:12")
    more = [[], closing, [*closing, finished]][extra]
    end = [replace(item, order=replace(item.order, round_number=1)) for item in more]
    answer = decide(PLAN, read_rounds([*_two_rounds(), *end]), _look(clock, shown))
    if expected is None:
        until = "09:10" if extra == 0 else "14:00"
        assert answer == KeeperWait(f"holding until 2026-12-16 {until} UTC")
    else:
        assert isinstance(answer, KeeperRecord)
        number, purpose, size = expected
        assert (answer.order.round_number, answer.order.purpose) == (number, purpose)
        assert answer.size == Decimal(size)


def test_waiting_round_does_not_hold_up_another_one() -> None:
    """Close the second round while the first one waits for its confirmation.

    Given: Two rounds whose time is over. The first one was closed half a minute ago.
    When: The keeper looks for the next step.
    Then: It closes the second one now. Within 15 seconds of an order it waits with both.
    """
    rounds = read_rounds([*_two_rounds(), *_closing(ACCEPTED, "0.015", "15:01")])
    record = decide(PLAN, rounds, _look("15:01:30", "0.015"))
    assert isinstance(record, KeeperRecord)
    assert (record.order.round_number, record.order.purpose) == (1, "close")
    assert decide(PLAN, rounds, _look("15:01:14", "0.015")) == KeeperWait(
        "the last order is less than 15 seconds old"
    )


def test_records_without_an_end_are_closed() -> None:
    """Hold nothing whose end is unknown.

    Given: An opening order without a stored end.
    When: The keeper looks at it.
    Then: It closes the position at once.
    """
    records = [replace(record, ends_at=None) for record in _held()]
    assert isinstance(decide(PLAN, read_rounds(records), _look("09:20", "0.015")), KeeperRecord)


def test_order_of_the_records_does_not_matter() -> None:
    """Read the same rounds from the records in any order.

    Given: The records of one complete round, with a fill that arrived before the answer.
    When: They are read in every possible order.
    Then: The result is always the same.
    """
    records = [
        *_held(),
        _record(f"{FILL_PREFIX}a", "0.015"),
        *_closing(ACCEPTED, "0.015"),
    ]
    assert len({repr(read_rounds(order)) for order in permutations(records)}) == 1


def test_record_that_comes_twice_counts_once() -> None:
    """Don't add up the same fill from the memory and from the database.

    Given: A closing order without an answer, and a fill over half of the position.
    When: The fill is in the list twice.
    Then: The other half is still held.
    """
    fill = _record(f"{FILL_PREFIX}a", "0.010", "15:01", purpose="close")
    [item] = read_rounds([*_held(), *_closing(None), fill, fill])
    assert (item.held, item.possible) == (Decimal("0.005"), Decimal("0.005"))


def test_times_come_from_the_first_order() -> None:
    """Take the time of an order from its own record, and the end from the first attempt.

    Given: Two attempts to open. The second one names a later end, its answer came 40 seconds
        later, and its fill has the time of a clock that is behind.
    When: The records are read, with and without the record of sending.
    Then: The round ends with the first attempt. The order was sent when its record says so,
        and without that record at the oldest time that is known.
    """
    second = _record(SENT, "0.015", "09:05", attempt=2)
    news = [
        _record(ACCEPTED, "0.015", "09:05:40", attempt=2),
        _record(f"{FILL_PREFIX}a", "0.015", "09:04:50", attempt=2),
    ]
    first = [_record(SENT, "0.015"), _record(EXPIRED)]
    [item] = read_rounds([*news, replace(second, ends_at=_at("16:00")), *first])
    assert (item.ends_at, item.last_sent_at) == (_at("15:00"), _at("09:05"))
    [without] = read_rounds([*first, *news])
    assert without.last_sent_at == _at("09:04:50")


def test_answer_and_fills_count_once() -> None:
    """Take the larger one of two reports about the same execution.

    Given: An answer that reports 0.015, and two fills of 0.010 and 0.005.
    When: No fill, one and both have arrived.
    Then: The executed size stays 0.015, and only both fills replace the assumed fee.
    """
    fills = [
        replace(_record(f"{FILL_PREFIX}{name}", size), fee=Decimal("0.001"))
        for name, size in (("a", "0.010"), ("b", "0.005"))
    ]
    states = [read_rounds([*_held(), *fills[:count]])[0].openings[0] for count in range(3)]
    assert [state.executed for state in states] == [LOT] * 3
    assert [state.value_usd for state in states] == [Decimal(24)] * 3
    assert [state.fee_usd for state in states] == [Decimal("0.012")] * 2 + [Decimal("0.002")]


def test_fills_prove_an_order_without_an_answer() -> None:
    """Count fills whose order got no answer or was called refused.

    Given: An opening order whose fill arrived although its answer is missing or a refusal.
    When: The records are read.
    Then: The round holds the size, and is not over.
    """
    fill = _record(f"{FILL_PREFIX}a", "0.010")
    [unanswered] = read_rounds([_record(SENT, "0.015"), fill])
    [refused] = read_rounds([_record(SENT, "0.015"), _record(REFUSED), fill])
    assert (unanswered.held, unanswered.possible) == (Decimal("0.010"), LOT)
    assert (refused.held, refused.possible) == (Decimal("0.010"), Decimal("0.010"))
    assert not unanswered.is_over
    assert not refused.is_over


@pytest.mark.parametrize(
    ("side", "closed", "expected"),
    [
        (BUY, "0.015", "0.725625"),
        (SELL, "0.015", "-0.774375"),
        (BUY, "0.010", "0.47975"),
        (BUY, "0", "-0.012"),
    ],
)
def test_result_after_fees(side: TradeSide, closed: str, expected: str) -> None:
    """Add up the profit of what was opened and closed, and all fees.

    Given: 0.015 opened at 1600, and all, a part or nothing of it closed at 1650.
    When: The result is asked for.
    Then: It holds the price difference of the closed size and 0.05% of each value.
    """
    records = [*_held(), _record(SENT, "0.015", "15:01", purpose="close")]
    if closed != "0":
        answer = _record(ACCEPTED, closed, "15:01", purpose="close")
        records.append(replace(answer, price=Decimal(1650)))
    other = SELL if side == BUY else BUY
    turned = [
        replace(record, side=side if record.order.purpose == "open" else other)
        for record in records
    ]
    [item] = read_rounds(turned)
    assert item.result_usd == Decimal(expected)
    assert total_result([item]) == 0
    assert total_result([replace(item, finished_at=_at("15:03"))]) == Decimal(expected)


def test_closing_order_alone_is_no_round() -> None:
    """Ignore a closing order whose opening order is unknown.

    Given: Only the records of a closing order.
    When: They are read.
    Then: There is no round.
    """
    assert read_rounds(_closing(ACCEPTED, "0.015")) == ()


@pytest.mark.parametrize(
    ("records", "look", "codes"),
    [
        ([], _look("12:00"), ()),
        ([], _look("12:00", None), ()),
        ([], _look("12:00", "0.001"), ("foreign_position",)),
        ([], _look("12:00", "0.001", repeats=1), ()),
        (_held(), _look("12:00", "0.015"), ()),
        (_held(), _look("12:00", "0.010"), ()),
        (_held(), _look("12:00", "0.016"), ("foreign_position",)),
        (_held(), _look("12:00", "-0.015"), ("foreign_position",)),
        (_held(), _look("09:03:59", "0.016"), ()),
        (_held(), _look("12:00", "0"), ("position_missing",)),
        ([_record(SENT, "0.015")], _look("09:03:59", "0"), ()),
        ([_record(SENT, "0.015")], _look("09:04", "0"), ("opening_unanswered",)),
        ([_record(SENT, "0.015")], _look("12:00", None), ("opening_unanswered",)),
        ([_record(SENT, "0.015"), _record("fill:a", "0.001")], _look("12:00", "0.001"), ()),
        (_held(), _look("15:14:59", "0.015"), ()),
        (_held(), _look("15:15", "0.015"), ("still_open",)),
        ([*_held(), *_closing(ACCEPTED, "0.015")], _look("15:15", None), ()),
        ([_record(SENT, "0.015"), _record(REFUSED)], _look("09:20"), ("opening_failed",)),
        ([_record(SENT, "0.015"), _record(EXPIRED)], _look("09:03:59"), ()),
        ([_record(SENT, "0.015"), _record(EXPIRED)], _look("09:04"), ("opening_failed",)),
        (
            [_record(event, attempt=number) for number in (1, 2) for event in (SENT, EXPIRED)],
            _look("09:20"),
            ("opening_failed",),
        ),
        ([_record(SENT, "0.015"), _record(REFUSED)], _look("10:02:59"), ("opening_failed",)),
        ([_record(SENT, "0.015"), _record(REFUSED)], _look("10:03"), ()),
        (_finished(EMPTY), _look("15:30"), ("result_unknown",)),
        ([*_held(), _record(FINISHED, clock="15:03")], _look("15:30"), ("result_unknown",)),
        (_finished(ACCEPTED, "0.014"), _look("16:02:59"), ("result_unknown",)),
        (_finished(ACCEPTED, "0.014"), _look("16:03"), ()),
        (_finished(ACCEPTED, "0.015"), _look("15:30"), ()),
        (
            [_record(SENT, "0.015"), _record(FINISHED, clock="15:03")],
            _look("15:30"),
            ("result_unknown",),
        ),
        (_two_rounds(), _look("10:12", "0.030"), ()),
        (_two_rounds(), _look("10:12", "0.031"), ("foreign_position",)),
        (_two_rounds(), _look("10:12", "0"), ("position_missing",)),
        (_two_rounds(), _look("10:25", "0.030"), ("still_open",)),
        ([*_two_rounds(), *_closing(None, attempt=3)], _look("10:12", None), ("closing_fails",)),
        (
            [*_held(), *(item for number in (1, 2) for item in _closing(None, attempt=number))],
            _look("15:05", "0.015"),
            (),
        ),
        (
            [*_held(), *(item for number in (1, 2, 3) for item in _closing(None, attempt=number))],
            _look("15:05", "0.015"),
            ("closing_fails",),
        ),
    ],
)
def test_troubles(records: list[KeeperRecord], look: KeeperLook, codes: tuple[str, ...]) -> None:
    """Tell the owner about everything that the keeper can't put right alone.

    Given: The records of a round and a look at Kraken.
    When: Something is wrong, or only almost.
    Then: Exactly the matching codes come back.
    """
    assert find_troubles(read_rounds(records), look) == codes


@pytest.mark.parametrize(
    ("answer", "look", "codes"),
    [
        (_record(REFUSED), _look("09:20"), ("opening_failed",)),
        (_record(ACCEPTED, "0.015"), _look("09:03:01"), ()),
    ],
)
def test_troubles_after_a_test_by_hand(
    answer: KeeperRecord, look: KeeperLook, codes: tuple[str, ...]
) -> None:
    """Look at the newest round, also when a test by hand came before the strategy.

    Given: A test that was finished at 08:12, and the strategy's opening order of 09:03.
    When: That order is refused, or was executed so recently that Kraken doesn't show it yet.
    Then: The rounds are in the order of their orders. Only the refusal is a trouble.
    """
    earlier = [
        _record(SENT, "0.015", "08:10"),
        _record(ACCEPTED, "0.015", "08:10"),
        *_closing(ACCEPTED, "0.015", "08:11"),
        _record(FINISHED, clock="08:12"),
    ]
    test = [replace(item, order=replace(item.order, round_number=1)) for item in earlier]
    rounds = read_rounds([*test, _record(SENT, "0.015"), answer])
    assert [item.first.round_number for item in rounds] == [1, 0]
    assert find_troubles(rounds, look) == codes


def _test_before_the_strategy(ends: str, *closings: KeeperRecord) -> list[KeeperRecord]:
    """Return a test by hand of 08:30, still open, and the strategy's position of 09:03."""
    test = [
        _record(SENT, "0.015", "08:30"),
        _record(ACCEPTED, "0.015", "08:30"),
        *closings,
    ]
    first, *others = (replace(item, order=replace(item.order, round_number=1)) for item in test)
    return [replace(first, ends_at=_at(ends)), *others, *_held()]


@pytest.mark.parametrize(
    ("records", "look", "codes"),
    [
        (_test_before_the_strategy("09:15"), _look("09:29:59", "0.030"), ()),
        (_test_before_the_strategy("09:15"), _look("09:30", "0.030"), ("still_open",)),
        (
            _test_before_the_strategy("09:25", *_closing(None, clock="09:29:01")),
            _look("09:30", "0.040"),
            (),
        ),
        (
            _test_before_the_strategy("09:25", *_closing(None, clock="09:29")),
            _look("09:30", "0.040"),
            ("foreign_position",),
        ),
    ],
)
def test_troubles_of_an_earlier_round(
    records: list[KeeperRecord], look: KeeperLook, codes: tuple[str, ...]
) -> None:
    """Look at every open round, not only at the newest one.

    Given: A test by hand that is still open when the strategy opens its own position.
    When: The test is overdue, or its closing order left less than a minute ago.
    Then: The first is a trouble. After the second, Kraken's position may still change, so a
        wrong size is a trouble only a moment later.
    """
    rounds = read_rounds(records)
    assert [item.first.round_number for item in rounds] == [1, 0]
    assert find_troubles(rounds, look) == codes


@pytest.mark.parametrize(
    ("shown", "codes"),
    [("-0.015", ()), ("-0.016", ("foreign_position",)), ("0.015", ("foreign_position",))],
)
def test_troubles_of_a_short_position(shown: str, codes: tuple[str, ...]) -> None:
    """Expect a short position below zero.

    Given: A round that sold and got its whole size.
    When: Kraken shows that size short, too much of it, or the same size long.
    Then: Only the first is right.
    """
    records = [replace(item, side=SELL) for item in _held()]
    assert find_troubles(read_rounds(records), _look("12:00", shown)) == codes


def test_last_attempt_that_fails_is_reported_at_once() -> None:
    """Don't wait for another opening order that can't come.

    Given: An opening order that came too late, and then the same with the last attempt.
    When: Less than a minute has passed.
    Then: After the first there is still hope. After the last one the owner hears about it.
    """
    attempts = [_record(event, attempt=number) for number in (1, 2) for event in (SENT, EXPIRED)]
    look = _look("09:03:59")
    assert find_troubles(read_rounds(attempts[:2]), look) == ()
    assert find_troubles(read_rounds(attempts), look) == ("opening_failed",)


def test_client_order_id_names_one_order() -> None:
    """Give the same order the same ID everywhere, and every other order another one.

    A version that made other IDs could send an order of today a second time.

    Given: An order, the same one with the wallet in capital letters, and seven others.
    When: Their IDs are compared.
    Then: Only the first two are equal, and they are the ones of every earlier version.
    """
    order = KeeperOrder(SCOPE, DAY, 0, "open", 1)
    same = replace(order, scope=replace(SCOPE, wallet_public_id=SCOPE.wallet_public_id.upper()))
    others = [
        replace(order, scope=replace(SCOPE, wallet_public_id=SCOPE.wallet_public_id[:-1] + "b")),
        replace(order, scope=replace(SCOPE, mode="dry_run")),
        replace(order, scope=replace(SCOPE, instrument="BTC-USD-PERP")),
        replace(order, trading_day=date(2026, 12, 17)),
        replace(order, round_number=1),
        replace(order, purpose="close"),
        replace(order, attempt=2),
    ]
    assert same.scope == SCOPE
    assert order.client_order_id == same.client_order_id == "5e10132b-4f1e-58ac-b8b3-3407f0bc7a41"
    assert len({order.client_order_id, *(other.client_order_id for other in others)}) == 8


@pytest.mark.parametrize(
    ("instrument", "price", "size"),
    [
        ("ETH-USD-PERP", "1600", "0.015"),
        ("ETH-USD-PERP", "1562.5", "0.016"),
        ("ETH-USD-PERP", "1562.6", "0.015"),
        ("ETH-USD-PERP", "10", "0.03"),
        ("ETH-USD-PERP", "25001", "0"),
        ("BTC-USD-PERP", "48000", "0.0005"),
        ("BTC-USD-PERP", "100", "0.0008"),
    ],
)
def test_size_is_rounded_down_and_bounded(instrument: str, price: str, size: str) -> None:
    """Ask for 25 USD at most, and never for more than the fixed size.

    Given: A contract with its step and its largest size.
    When: The price is normal, far too low or higher than one step allows.
    Then: The size is a multiple of the step, bounded on both sides.
    """
    plan = replace(PLAN, scope=replace(SCOPE, instrument=instrument))
    assert plan.size_at(Decimal(price)) == Decimal(size)


@pytest.mark.parametrize(("price", "size"), [("1600", "0.003"), ("100", "0.006")])
def test_small_plan_has_a_small_limit(price: str, size: str) -> None:
    """Let a wrong price multiply a small plan as little as a large one.

    Given: A plan over 5 USD, a fifth of what is allowed.
    When: The price is normal, and far too low.
    Then: The size stays below a fifth of the largest one.
    """
    assert replace(PLAN, value_usd=Decimal(5)).size_at(Decimal(price)) == Decimal(size)


@pytest.mark.parametrize(
    "changes",
    [
        {"scope": replace(SCOPE, instrument="SOL-USD-PERP")},
        {"value_usd": Decimal(0)},
        {"value_usd": Decimal("25.01")},
        {"value_usd": Decimal("NaN")},
        {"equity_floor_usd": Decimal("Infinity")},
        {"loss_limit_usd": Decimal("NaN")},
        {"equity_floor_usd": Decimal("49.99")},
        {"loss_limit_usd": NOTHING},
        {"open_until": time(9)},
        {"close_at": time(10)},
    ],
)
def test_invalid_plan_is_refused(changes: dict[str, object]) -> None:
    """Refuse settings that could hold too much or too long.

    Given: A valid plan.
    When: One value is out of bounds.
    Then: The plan can't be made.
    """
    with pytest.raises(ValueError, match="must|not a contract"):
        replace(PLAN, **changes)


def test_scope_needs_a_real_wallet() -> None:
    """Refuse a wallet that can't be one.

    Given: A word instead of an ID.
    When: The scope is made.
    Then: It is refused.
    """
    with pytest.raises(ValueError, match="UUID"):
        replace(SCOPE, wallet_public_id="wallet")


@pytest.mark.parametrize(
    ("size", "price"), [(LOT, None), (LOT, NOTHING), (NOTHING, PRICE), (-LOT, PRICE)]
)
@pytest.mark.parametrize("event", [ACCEPTED, f"{FILL_PREFIX}a"])
def test_execution_needs_a_size_and_a_price(
    event: str, size: Decimal, price: Decimal | None
) -> None:
    """Refuse an execution that says nothing, and accept every other record.

    Given: An event that reports an execution, and one that reports none.
    When: A record of each is made without a usable size or without a usable price.
    Then: Only the execution is refused.
    """
    record = replace(_record(REFUSED), size=size, price=price)
    with pytest.raises(ValueError, match="must have a size and a price"):
        replace(record, event=event)


@pytest.mark.parametrize("amount", [Decimal("NaN"), Decimal("Infinity")])
def test_numbers_must_be_finite(amount: Decimal) -> None:
    """Refuse NaN before a comparison with it stops the loop.

    Given: One valid record, wish, position and account.
    When: One of their amounts is NaN or infinite.
    Then: None of them can be made.
    """
    look = _look("09:03", wish=_wish())
    assert look.position is not None and look.account is not None
    record = _record(ACCEPTED, "0.015")
    for item, fields in (
        (record, ("size", "price", "fee")),
        (_wish(), ("size",)),
        (look.position, ("size",)),
        (look.account, ("equity_usd", "last_price")),
    ):
        for field in fields:
            with pytest.raises(ValueError, match="finite"):
                replace(item, **{field: amount})


def test_record_must_fit_into_the_table() -> None:
    """Refuse a fill whose ID is too long, because it would keep all others from being stored.

    Given: The longest event that the table can store.
    When: It gets one more letter.
    Then: The record is refused.
    """
    longest = _record(FILL_PREFIX.ljust(80, "a"), "0.015")
    with pytest.raises(ValueError, match="too long"):
        replace(longest, event=f"{longest.event}a")


@pytest.mark.parametrize("changes", [{"round_number": -1}, {"attempt": 0}])
def test_order_needs_real_numbers(changes: dict[str, int]) -> None:
    """Refuse a round below 0 and an attempt below 1.

    Given: A valid order.
    When: One of its numbers is too small.
    Then: The order can't be made.
    """
    with pytest.raises(ValueError, match="counted from"):
        replace(KeeperOrder(SCOPE, DAY, 0, "open", 1), **changes)


def test_expired_and_refused_closes_keep_blind_retries_while_empty_stops_them() -> None:
    """Keep retrying journal closes after ``EXPIRED``/``REFUSED`` when ``openpositions`` fails.

    Given: An open round whose position reads are unavailable (``blind_looks == BLIND_LOOKS``)
        and a first closing attempt that resolved as ``EXPIRED``, ``REFUSED``, or ``EMPTY``.
    When: ``read_rounds`` and ``decide`` evaluate the next step after the order pause.
    Then: ``EXPIRED`` and ``REFUSED`` leave ``unproven == possible`` and trigger a second
        closing order from the journal, whereas ``EMPTY`` clears ``unproven`` and waits.
    """
    blind = replace(_look("15:05", None), blind_looks=BLIND_LOOKS)
    for outcome in (EXPIRED, REFUSED):
        [round_item] = read_rounds([*_held(), *_closing(outcome, "0", clock="15:01")])
        assert round_item.unproven == LOT
        step = decide(PLAN, [round_item], blind)
        assert isinstance(step, KeeperRecord)
        assert step.order.purpose == "close" and step.order.attempt == 2 and step.size == LOT

    [empty_round] = read_rounds([*_held(), *_closing(EMPTY, "0", clock="15:01")])
    assert empty_round.unproven == NOTHING
    assert isinstance(decide(PLAN, [empty_round], blind), KeeperWait)


def test_close_deadline_tag_round_trips_and_rejects_malformed_reasons() -> None:
    """Encode and decode persisted ``processBefore`` deadlines in closing ``reason`` text.

    Given: Closing reasons with and without a ``processBefore`` tag plus malformed text.
    When: ``with_close_deadline`` and ``parse_close_deadline`` run.
    Then: Valid deadlines round-trip to exact UTC timestamps and missing/malformed tags return None.
    """
    deadline = _at("15:03")
    tagged = with_close_deadline("the time of the position is over", deadline)
    assert parse_close_deadline(tagged) == deadline
    assert parse_close_deadline(with_close_deadline("", deadline)) == deadline
    assert parse_close_deadline("master-era close without tag") is None
    assert parse_close_deadline("[processBefore=not-a-timestamp]") is None
