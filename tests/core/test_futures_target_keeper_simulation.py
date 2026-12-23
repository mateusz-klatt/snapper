"""Let the futures target keeper trade against a Kraken that answers badly.

Every simulated day has its own mix of faults: lost requests and replies, late, partial and
refused orders, wrong and missing positions, a database that is away, and restarts at the
worst moments. The faults end 20 minutes after the closing time.
"""

from collections import Counter
from datetime import UTC
from datetime import datetime
from datetime import time
from datetime import timedelta
from decimal import Decimal
from random import Random
from typing import Final
from zoneinfo import ZoneInfo

import pytest

from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import EMPTY
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import FILL_PREFIX
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import REFUSED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperAccount
from snapper.core.futures_target_keeper import KeeperLook
from snapper.core.futures_target_keeper import KeeperPlan
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import KeeperWait
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.futures_target_keeper import decide
from snapper.core.futures_target_keeper import find_troubles
from snapper.core.futures_target_keeper import read_rounds
from snapper.core.types import TradeSideEnum

ZONE = ZoneInfo("Europe/Berlin")
PLAN = KeeperPlan(
    scope=KeeperScope("01975a8b-3c7d-7000-8000-aaaaaaaaaaaa", "live", "ETH-USD-PERP"),
    value_usd=Decimal(25),
    zone=ZONE,
    open_from=time(9),
    open_until=time(10),
    close_at=time(15),
    equity_floor_usd=Decimal(50),
    loss_limit_usd=Decimal(20),
)
PRICE, LOT, STEP = Decimal(1600), Decimal("0.015"), Decimal("0.001")
NOTHING = Decimal(0)
MIDNIGHT = datetime(2026, 12, 16, tzinfo=ZONE).astimezone(UTC)
ALARM, REPAIR, END = (timedelta(hours=15, minutes=minute) for minute in (15, 20, 25))
FAULTS: Final = (
    "request lost",
    "reply lost",
    "executed late",
    "executed in part",
    "market suspended",
    "deadline passed",
    "fill never seen",
    "position unreadable",
    "position old",
    "position hidden",
    "database away",
    "restart before sending",
    "restart after sending",
    "restart at any time",
    "strategy wavers",
)


class _Faults:
    """The faults of one day, each with its own likelihood."""

    def __init__(self, seed: int) -> None:
        self.random = Random(seed)
        self.likely = {name: self.random.choice((0.0, 0.0, 0.2, 0.8)) for name in FAULTS}
        self.likely["restart at any time"] /= 20
        self.seen: Counter[str] = Counter()
        self.are_over = False

    def happens(self, name: str) -> bool:
        """Decide whether a fault happens now."""
        is_true = not self.are_over and self.random.random() < self.likely[name]
        self.seen[name] += is_true
        return is_true


class _Kraken:
    """One contract of a venue with faults."""

    def __init__(self, faults: _Faults) -> None:
        self.faults = faults
        self.now = MIDNIGHT
        self.position = NOTHING
        self.before = NOTHING
        self.known: set[str] = set()
        self.late: list[tuple[datetime, KeeperRecord]] = []
        self.fills: list[KeeperRecord] = []
        self.opened = 0
        self.traded = {"open": NOTHING, "close": NOTHING}

    def pass_time(self, now: datetime) -> None:
        """Execute the late orders whose time has come."""
        self.now, self.before = now, self.position
        for due, sent in self.late:
            if due <= now:
                self._execute(sent)
        self.late = [(due, sent) for due, sent in self.late if due > now]

    def show(self) -> Decimal | None:
        """Return the position as a reply shows it."""
        if self.faults.happens("position unreadable"):
            return None
        if self.faults.happens("position hidden"):
            return NOTHING
        return self.before if self.faults.happens("position old") else self.position

    def send(self, sent: KeeperRecord) -> KeeperRecord | None:
        """Take an order and return the answer, if one arrives.

        An ID that Kraken knows gets none, because the first order with it may have been
        executed.
        """
        name = sent.order.client_order_id
        if name in self.known or self.faults.happens("request lost"):
            return None
        if self.faults.happens("deadline passed"):
            return self._answer(sent, EXPIRED)
        self.known.add(name)
        if self.faults.happens("market suspended"):
            return self._answer(sent, REFUSED)
        if self.faults.happens("executed late"):
            delay = timedelta(seconds=self.faults.random.randint(1, 59))
            self.late.append((self.now + delay, sent))
            return None
        executed = self._execute(sent)
        if self.faults.happens("reply lost"):
            return None
        return self._answer(sent, ACCEPTED, executed) if executed else self._answer(sent, EMPTY)

    def _answer(self, sent: KeeperRecord, event: str, size: Decimal = NOTHING) -> KeeperRecord:
        return KeeperRecord(sent.order, event, sent.side, size, self.now, PRICE)

    def _execute(self, sent: KeeperRecord) -> Decimal:
        """Change the position and return by how much. Closing orders only reduce it."""
        size = sent.size
        if self.faults.happens("executed in part"):
            size = STEP * self.faults.random.randint(1, int(size / STEP))
        sign = 1 if sent.side == TradeSideEnum.BUY else -1
        if sent.order.purpose == "close":
            size = min(size, max(NOTHING, -sign * self.position))
        else:
            self.opened += 1
        self.position += sign * size
        self.traded[sent.order.purpose] += size
        if size and not self.faults.happens("fill never seen"):
            fill = self._answer(sent, f"{FILL_PREFIX}{len(self.fills)}", size)
            self.fills.append(fill)
        return size


class _Loop:
    """The part of the futures executor that will use the rules."""

    def __init__(self, faults: _Faults, kraken: _Kraken) -> None:
        self.faults, self.kraken = faults, kraken
        self.stored: list[KeeperRecord] = []
        self.records: list[KeeperRecord] | None = None
        self.shown: Decimal | None = None
        self.repeats = self.blind = self.sent = 0

    def restart(self) -> None:
        """Forget everything that is not in the database."""
        self.records, self.shown = None, None
        self.repeats = self.blind = 0

    def step(self, now: datetime, wish: KeeperWish | None) -> tuple[str, ...]:
        """Look once and carry out the answer. Return the troubles."""
        has_database = not self.faults.happens("database away")
        if self.records is None:
            if not has_database:
                return ()
            self.records = list(self.stored)
        self._keep(self.records, self.kraken.fills, has_database)
        look = self._look(now, wish)
        rounds = read_rounds(self.records)
        answer = decide(PLAN, rounds, look)
        if isinstance(answer, KeeperRecord):
            is_opening = answer.event == SENT and answer.order.purpose == "open"
            if has_database or not is_opening:
                self._carry_out(answer, has_database)
        return find_troubles(rounds, look)

    def _look(self, now: datetime, wish: KeeperWish | None) -> KeeperLook:
        size = self.kraken.show()
        self.blind = self.blind + 1 if size is None else 0
        self.repeats = self.repeats + 1 if size is not None and size == self.shown else 1
        self.shown = size
        position = None if size is None else KeeperPosition(size, now, now, self.repeats)
        account = KeeperAccount(now, 0, Decimal(60), PRICE, now)
        return KeeperLook(
            now, wish=wish, position=position, blind_looks=self.blind, account=account
        )

    def _carry_out(self, answer: KeeperRecord, has_database: bool) -> None:
        assert self.records is not None
        self._keep(self.records, [answer], has_database)
        if answer.event == FINISHED:
            assert (self.kraken.position, self.kraken.late) == (NOTHING, [])
            return
        if self.faults.happens("restart before sending"):
            self.restart()
            return
        self.sent += 1
        reply = self.kraken.send(answer)
        if self.faults.happens("restart after sending"):
            self.restart()
        elif reply is not None:
            self._keep(self.records, [reply], has_database)

    def _keep(
        self, records: list[KeeperRecord], news: list[KeeperRecord], has_database: bool
    ) -> None:
        """Remember new records, and store everything while there is a database."""
        records.extend(item for item in news if item not in records)
        if has_database:
            self.stored.extend(item for item in records if item not in self.stored)


def _moments() -> list[datetime]:
    """Return every 15 seconds around the opening and the closing, and every ten minutes."""
    busy = [
        timedelta(hours=hour, minutes=minute, seconds=second)
        for hour, minutes in ((9, range(20)), (15, range(25)))
        for minute in minutes
        for second in range(0, 60, 15)
    ]
    quiet = [timedelta(minutes=minute) for minute in range(8 * 60 + 50, 15 * 60, 10)]
    return [MIDNIGHT + moment for moment in sorted({*busy, *quiet})]


def _simulate(seed: int) -> tuple[_Faults, _Loop]:
    """Trade one day and check the promises of the keeper after every step."""
    faults = _Faults(seed)
    kraken = _Kraken(faults)
    loop = _Loop(faults, kraken)
    side = faults.random.choice((TradeSideEnum.BUY, TradeSideEnum.SELL))
    sign = 1 if side == TradeSideEnum.BUY else -1
    decided = MIDNIGHT + timedelta(hours=9, minutes=2)
    changed = MIDNIGHT + timedelta(minutes=faults.random.randint(9 * 60 + 3, 20 * 60))
    troubles: set[str] = set()
    for now in _moments():
        faults.are_over = now >= MIDNIGHT + REPAIR
        kraken.pass_time(now)
        if faults.happens("restart at any time"):
            loop.restart()
        is_wanted = now < changed and not faults.happens("strategy wavers")
        wish = KeeperWish(side if is_wanted else None, now, "simulated") if now >= decided else None
        troubles.update(loop.step(now, wish))
        assert 0 <= sign * kraken.position <= LOT
        assert kraken.opened <= 1
        if kraken.position and now >= MIDNIGHT + ALARM:
            assert any(item.is_overdue(now) for item in read_rounds(loop.stored))
    assert kraken.position == 0
    rounds = read_rounds(loop.stored)
    assert all(item.is_over for item in rounds)
    assert set(loop.step(now, None)) <= {"opening_failed", "result_unknown"}
    if "result_unknown" not in troubles:
        states = [state for item in rounds for state in (*item.openings, *item.closings)]
        for purpose, size in kraken.traded.items():
            known = [state.executed for state in states if state.order.purpose == purpose]
            assert sum(known, NOTHING) == size
    return faults, loop


@pytest.mark.parametrize("block", range(4))
def test_every_bad_day_ends_without_a_position(block: int) -> None:
    """Keep every promise on 60 days with random faults.

    Given: A Kraken, a database and a process that fail in every way we can think of.
    When: The strategy asks for one position, and sometimes takes that back.
    Then: The position never exceeds the lot and never turns around. There is one opening at
        most. Whoever reads the records after the closing time is told about an open position.
        Five minutes after the last fault nothing is left, and every kind of fault happened.
        The records know everything that was traded, or the owner was told that they don't.
    """
    seen: Counter[str] = Counter()
    for seed in range(60 * block, 60 * (block + 1)):
        faults, _ = _simulate(seed)
        seen += faults.seen
    assert set(seen) == set(FAULTS)


@pytest.mark.parametrize("seed", [308, 1262])
def test_lost_closing_order_does_not_block_the_next_one(seed: int) -> None:
    """Close the position on two days that once ended with one.

    Given: Days on which the records of a closing order are lost in a restart, and a later
        closing order is stored.
    When: The keeper counted its closing orders, the next one had an ID that Kraken knew.
    Then: Now it counts on from the last one, and every promise is kept.
    """
    _simulate(seed)


def test_good_day_needs_two_orders(monkeypatch: pytest.MonkeyPatch) -> None:
    """Send one order to open and one to close when everything works.

    Given: No faults at all.
    When: A day passes.
    Then: Two orders are sent, the round is finished and nothing is reported.
    """
    monkeypatch.setattr(_Faults, "happens", lambda _self, _name: False)
    _, loop = _simulate(0)
    assert loop.sent == 2
    [item] = read_rounds(loop.stored)
    assert item.finished_at is not None
    assert (len(item.openings), len(item.closings), item.held) == (1, 1, NOTHING)


def test_waiting_has_a_reason() -> None:
    """Say why nothing happens before the strategy has decided.

    Given: No records and no wish.
    When: The keeper is asked for the next step.
    Then: It answers with a reason instead of a record.
    """
    assert isinstance(decide(PLAN, (), KeeperLook(MIDNIGHT)), KeeperWait)
