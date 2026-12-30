"""Let the real loop trade on days on which everything around it fails.

The faults and the Kraken come from the simulation of the rules. Here the database can fail
at every single call, and a restart can hit the loop while it sends an order.
"""

from collections import Counter
from collections.abc import Collection
from dataclasses import replace
from datetime import datetime
from datetime import timedelta
from decimal import Decimal

import pytest

from snapper.application.futures_keeper.loop import LOSS_RESULT_UNREADABLE
from snapper.application.futures_keeper.loop import FuturesTargetKeeper
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperAccount
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.futures_target_keeper import read_rounds
from snapper.core.futures_target_keeper_venue import NO_REPLY
from snapper.core.futures_target_keeper_venue import KeeperAnswer
from snapper.core.futures_target_keeper_venue import KeeperVenueError
from snapper.core.types import TradeSideEnum
from tests.application.futures_keeper.fakes import ETH
from tests.application.futures_keeper.fakes import WALLET
from tests.application.futures_keeper.fakes import FakeClock
from tests.application.futures_keeper.fakes import FakeTables
from tests.core import test_futures_target_keeper_simulation as rules
from tests.core.test_futures_target_keeper_simulation import _Faults
from tests.core.test_futures_target_keeper_simulation import _Kraken


class _Restart(BaseException):
    """The process ends in the middle of a step."""


class _Tables(FakeTables):
    """A database that may be away at every call."""

    def __init__(self, faults: _Faults) -> None:
        """Remember where the faults come from."""
        super().__init__()
        self.faults = faults

    def answer(self, method: str) -> None:
        """Fail sometimes."""
        if self.faults.happens("database away"):
            raise TimeoutError(method)


class _Venue:
    """The simulated Kraken behind the interface of the loop. It knows only ETH."""

    def __init__(self, kraken: _Kraken, faults: _Faults) -> None:
        """Remember the Kraken and where the faults come from."""
        self.kraken, self.faults = kraken, faults

    async def read_position(self, instrument: str) -> KeeperPosition:
        """Show the position, an old one, none, or nothing."""
        now = self.kraken.now
        size = self.kraken.show() if instrument == ETH else rules.NOTHING
        if size is None:
            raise KeeperVenueError("openpositions: no reply")
        return KeeperPosition(size, now, now, 1, mark_price=rules.PRICE, mark_at=now)

    async def read_account(self, instrument: str) -> KeeperAccount:
        """Return an account that allows an opening order."""
        assert instrument == ETH
        now = self.kraken.now
        return KeeperAccount(
            now, 0, Decimal(60), rules.PRICE, now, mark_price=rules.PRICE, mark_at=now
        )

    async def read_mark(self, instrument: str) -> tuple[Decimal, datetime] | None:
        """Return the existing simulated mark without an account lookup."""
        return rules.PRICE, self.kraken.now

    async def read_positions(
        self, instruments: Collection[str]
    ) -> dict[str, KeeperPosition | None]:
        """Read both simulated positions without hiding injected faults on ETH."""
        positions: dict[str, KeeperPosition | None] = {}
        for instrument in instruments:
            try:
                positions[instrument] = await self.read_position(instrument)
            except KeeperVenueError:
                positions[instrument] = None
        return positions

    async def read_fills(self, orders: Collection[KeeperOrder]) -> tuple[KeeperRecord, ...]:
        """Return the fills that Kraken has listed."""
        return tuple(fill for fill in self.kraken.fills if fill.order in orders)

    async def send(
        self, record: KeeperRecord, *, send_before: datetime | None = None
    ) -> KeeperAnswer:
        """Execute an order, or end the process before or after that.

        Args:
            record: The claimed order.
            send_before: Latest inclusive dispatch time for a guarded close.

        Returns:
            The execution or an expiry when a stale order never left.
        """
        now = self.kraken.now
        if send_before is not None and now > send_before:
            return KeeperAnswer(
                KeeperRecord(
                    record.order,
                    EXPIRED,
                    record.side,
                    rules.NOTHING,
                    now,
                    reason="the ownership observation expired before dispatch",
                )
            )
        if self.faults.happens("restart before sending"):
            raise _Restart
        reply = self.kraken.send(record)
        if self.faults.happens("restart after sending"):
            raise _Restart
        return KeeperAnswer(reply, NO_REPLY if reply is None else None)


class _Day:
    """One day of the real loop."""

    def __init__(self, seed: int) -> None:
        """Choose the faults of the day."""
        self.faults = _Faults(seed)
        self.kraken = _Kraken(self.faults)
        self.tables = _Tables(self.faults)
        self.clock = FakeClock()
        self.restart()

    def restart(self) -> None:
        """Forget everything that is not in the database."""
        venue = _Venue(self.kraken, self.faults)
        self.keeper = FuturesTargetKeeper(self.tables, venue, WALLET, self.clock)

    async def step(self, now: datetime) -> set[str]:
        """Make one pass and return the troubles of ETH."""
        self.clock.now = now
        self.kraken.pass_time(now)
        if self.faults.happens("restart at any time"):
            self.restart()
        finished = self._finished()
        try:
            await self.keeper.make_pass()
        except _Restart:
            self.restart()
        if self._finished() > finished:
            assert (self.kraken.position, self.kraken.late) == (rules.NOTHING, [])
        found = [item.troubles for item in self.keeper.statuses if item.scope.instrument == ETH]
        return {code for troubles in found for code in troubles}

    def _finished(self) -> int:
        return sum(record.event == FINISHED for record in self.tables.records)


async def _simulate(seed: int) -> _Day:
    """Trade one day and check the promises of the keeper after every pass."""
    day = _Day(seed)
    faults, kraken = day.faults, day.kraken
    side = faults.random.choice((TradeSideEnum.BUY, TradeSideEnum.SELL))
    sign = 1 if side == TradeSideEnum.BUY else -1
    decided = rules.MIDNIGHT + timedelta(hours=9, minutes=2)
    changed = rules.MIDNIGHT + timedelta(minutes=faults.random.randint(9 * 60 + 3, 20 * 60))
    troubles: set[str] = set()
    for now in rules._moments():
        faults.are_over = now >= rules.MIDNIGHT + rules.REPAIR
        is_wanted = now < changed and not faults.happens("strategy wavers")
        wish = KeeperWish(side if is_wanted else None, now, "simulated")
        day.tables.signal = wish if now >= decided else None
        troubles |= await day.step(now)
        assert 0 <= sign * kraken.position <= rules.LOT
        assert kraken.opened <= 1
        if kraken.position and now >= rules.MIDNIGHT + rules.ALARM:
            assert any(item.is_overdue(now) for item in read_rounds(day.tables.records))
    rounds = read_rounds(day.tables.records)
    assert kraken.position == 0
    assert all(item.is_over for item in rounds)
    day.tables.signal = replace(wish, side=None)
    final_troubles = await day.step(now)
    allowed = {"opening_failed", "result_unknown"}
    if "result_unknown" in final_troubles:
        allowed.add(LOSS_RESULT_UNREADABLE)
    assert final_troubles <= allowed
    if "result_unknown" not in troubles:
        states = [state for item in rounds for state in (*item.openings, *item.closings)]
        for purpose, size in kraken.traded.items():
            known = [state.executed for state in states if state.order.purpose == purpose]
            assert sum(known, rules.NOTHING) == size
    return day


@pytest.mark.parametrize(("offset", "executes"), [(-1, False), (0, True), (1, True), (None, True)])
async def test_simulated_guarded_close_expires_without_reaching_the_venue(
    offset: int | None, executes: bool
) -> None:
    """Distinguish an expired ownership observation from an unknown send.

    Given: A position, a closing order and an optional local dispatch deadline.
    When: The simulated venue attempts to send the order.
    Then: Only an already-expired order leaves the position and venue IDs untouched.
    """
    faults = _Faults(1)
    faults.are_over = True
    kraken = _Kraken(faults)
    kraken.position = rules.LOT
    now = kraken.now
    order = KeeperOrder(KeeperScope(WALLET, "live", ETH), now.date(), 0, "close", 1)
    sent = KeeperRecord(order, SENT, TradeSideEnum.SELL, rules.LOT, now)
    deadline = None if offset is None else now + timedelta(seconds=offset)
    answer = await _Venue(kraken, faults).send(sent, send_before=deadline)

    assert answer.problem is None
    assert answer.record is not None
    assert answer.record.event == (ACCEPTED if executes else EXPIRED)
    assert (order.client_order_id in kraken.known) is executes
    assert kraken.position == (rules.NOTHING if executes else rules.LOT)


@pytest.mark.parametrize("block", [1, 3, 4, 5])
async def test_every_bad_day_ends_without_a_position(block: int) -> None:
    """Keep every promise on 30 days with random faults.

    The rarest fault needs a lost reply first. The third block also replays
    seed 187, which exercises a missing fill with the loss guard reads enabled.

    Given: A Kraken, a database and a process that fail at any moment.
    When: The strategy asks for one position, and sometimes takes that back.
    Then: The position never exceeds the lot and never turns around. There is one opening at
        most. Whoever reads the records after the closing time is told about an open position.
        Five minutes after the last fault nothing is left, and every kind of fault happened.
        The records know everything that was traded, or the owner was told that they don't.
    """
    seen: Counter[str] = Counter()
    for seed in range(30 * block, 30 * (block + 1)):
        seen += (await _simulate(seed)).faults.seen
    if block == 3:
        seen += (await _simulate(187)).faults.seen
    assert set(seen) == set(rules.FAULTS)
