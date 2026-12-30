"""Exercise the Spot observer's post-settlement wake and regular poll deadline."""

import asyncio
from dataclasses import dataclass
from dataclasses import field
from types import SimpleNamespace

import pytest

from snapper.application.portfolio import spot_account_reread
from snapper.application.portfolio.spot_account_reread import SpotAccountReread


@dataclass
class _Clock:
    now: float = 100.0
    sleeps: list[float] = field(default_factory=list)

    def time(self) -> float:
        return self.now

    async def sleep(self, delay: float) -> None:
        self.sleeps.append(delay)
        await asyncio.sleep(0)
        self.now += delay


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> _Clock:
    """Record requested sleeps and advance time without waiting on the wall clock."""
    clock = _Clock()
    monkeypatch.setattr(
        spot_account_reread,
        "asyncio",
        SimpleNamespace(sleep=clock.sleep, get_running_loop=lambda: clock, timeout=asyncio.timeout),
    )
    return clock


@pytest.mark.parametrize("settled", [False, True])
async def test_unblocked_observer_keeps_its_regular_delay(clock: _Clock, settled: bool) -> None:
    """Keep the normal delay when only the closure signal may exist.

    Given: The current cash capture was never blocked by a reservation.
    When: The observer waits with or without a committed closure.
    Then: It requests its regular delay either way.
    """
    reread = SpotAccountReread()
    if settled:
        reread.last_reservation_committed()

    await reread.wait(60.0)

    assert clock.sleeps == [60.0]


async def test_blocked_observer_waits_for_the_regular_deadline_without_a_closure(
    clock: _Clock,
) -> None:
    """Keep the periodic fallback when a blocking reservation has not closed.

    Given: The wallet's cash proof could not finish while a reservation was open.
    When: The scheduled deadline expires before any closure signal arrives.
    Then: The regular poll proceeds and leaves the next genuine wake out of cooldown.
    """
    reread = SpotAccountReread()
    reread.blocked_on_reservation()
    await reread.wait(0.0)
    reread.begin_poll()
    reread.blocked_on_reservation()
    reread.last_reservation_committed()

    await reread.wait(60.0)

    assert clock.sleeps == []


@pytest.mark.parametrize("commit_first", [False, True])
async def test_reservation_and_capture_signals_can_arrive_in_either_order(
    clock: _Clock, commit_first: bool
) -> None:
    """Wake once even when the settlement and refusal signals race.

    Given: A closure and the refusal it resolves complete in either order.
    When: The observer finishes its current wait and starts a fresh poll.
    Then: Duplicate closure signals yield one wake, with no inherited signal in the next cycle.
    """
    reread = SpotAccountReread()
    if commit_first:
        reread.last_reservation_committed()
        reread.last_reservation_committed()
    reread.blocked_on_reservation()
    async with asyncio.timeout(1), asyncio.TaskGroup() as tasks:
        waiting = tasks.create_task(reread.wait(60.0))
        await asyncio.sleep(0)
        if not commit_first:
            assert not waiting.done()
            reread.last_reservation_committed()
            reread.last_reservation_committed()
    assert clock.sleeps == []

    reread.begin_poll()
    reread.blocked_on_reservation()
    await reread.wait(0.0)

    assert clock.sleeps == []


async def test_new_poll_discards_an_earlier_refusal(clock: _Clock) -> None:
    """Require a new refusal before a later closure advances the poll.

    Given: A previous observation saw a blocking reservation.
    When: A fresh observation starts and a closure then commits.
    Then: The previous refusal no longer matches the closure, so the regular delay applies.
    """
    reread = SpotAccountReread()
    reread.blocked_on_reservation()
    reread.begin_poll()
    reread.last_reservation_committed()

    await reread.wait(60.0)

    assert clock.sleeps == [60.0]


async def test_repeated_wake_waits_out_the_cooldown(clock: _Clock) -> None:
    """Enforce minimum time between two expedited rereads for one observer.

    Given: One reservation closure already advanced the next poll.
    When: Another closure qualifies five seconds later.
    Then: The next expedited poll sleeps for the remaining ten seconds.
    """
    reread = SpotAccountReread()
    reread.blocked_on_reservation()
    reread.last_reservation_committed()
    await reread.wait(60.0)
    clock.now += 5.0
    reread.begin_poll()
    reread.blocked_on_reservation()
    reread.last_reservation_committed()

    await reread.wait(60.0)

    assert clock.sleeps == [10.0]


async def test_regular_deadline_takes_precedence_over_the_cooldown(clock: _Clock) -> None:
    """Keep the scheduled poll available during a cooldown.

    Given: An earlier wake started a cooldown.
    When: The next regular deadline expires during an eligible wake's cooldown.
    Then: The observer stops waiting at the deadline without starting another cooldown.
    """
    reread = SpotAccountReread()
    reread.blocked_on_reservation()
    reread.last_reservation_committed()
    await reread.wait(60.0)
    clock.now += 5.0
    reread.begin_poll()
    reread.blocked_on_reservation()
    reread.last_reservation_committed()

    await reread.wait(0.0)

    assert clock.sleeps == [10.0]
    assert clock.now == 105.0
    clock.now += 2.0
    reread.begin_poll()
    reread.blocked_on_reservation()
    reread.last_reservation_committed()
    await reread.wait(60.0)
    assert clock.sleeps == [10.0, 8.0]
