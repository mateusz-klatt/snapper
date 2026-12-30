"""Exercise the Spot observer's reservation checks and regular poll deadline."""

import asyncio
from dataclasses import dataclass
from dataclasses import field
from types import SimpleNamespace

import pytest

from snapper.application.portfolio import spot_account_reread
from snapper.application.portfolio.spot_account_reread import SpotAccountReread


@dataclass
class _Clock:
    """Advance and record wait time without sleeping on the wall clock."""

    now: float = 100.0
    sleeps: list[float] = field(default_factory=list)

    def time(self) -> float:
        """Return the fake monotonic time."""
        return self.now

    async def sleep(self, delay: float) -> None:
        """Record the requested sleep and advance the fake clock."""
        self.sleeps.append(delay)
        await asyncio.sleep(0)
        self.now += delay


@dataclass
class _Probe:
    """Supply the next committed readiness result and record each call time."""

    clock: _Clock
    results: list[bool | None]
    calls: list[float] = field(default_factory=list)

    async def __call__(self) -> bool | None:
        """Return the next result after recording the check time."""
        self.calls.append(self.clock.time())
        return self.results.pop(0)


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> _Clock:
    """Supply a deterministic monotonic clock and leave cancellation scheduling real."""
    clock = _Clock()
    monkeypatch.setattr(
        spot_account_reread,
        "asyncio",
        SimpleNamespace(sleep=clock.sleep, get_running_loop=lambda: clock, timeout=asyncio.timeout),
    )
    return clock


async def test_unblocked_observer_keeps_its_regular_delay(clock: _Clock) -> None:
    """Leave the usual polling path alone.

    Given: The current cash capture was never blocked by a reservation.
    When: The observer waits for its next poll.
    Then: It requests only the regular delay.

    Args:
        clock: Fake monotonic clock that records requested waits.
    """
    await SpotAccountReread().wait(240.0)

    assert clock.sleeps == [240.0]


async def test_new_poll_discards_an_earlier_refusal(clock: _Clock) -> None:
    """Require fresh blockers to accelerate another observation.

    Given: A previous observation saw a blocking reservation with proof now available.
    When: A fresh regular observation starts before another wait.
    Then: The old readiness probe is never used.

    Args:
        clock: Fake monotonic clock that records requested waits.
    """
    reread = SpotAccountReread()
    probe = _Probe(clock, [True])
    reread.blocked_on_reservation(probe)
    reread.begin_poll()

    await reread.wait(200.0)

    assert probe.calls == []
    assert clock.sleeps == [200.0]


async def test_only_new_proof_advances_the_poll(clock: _Clock) -> None:
    """Require positive readiness rather than the passage of time.

    Given: The latest cash capture refused on open reservations.
    When: The first two probes find no proof and the third verifies settlement.
    Then: A fresh poll starts after that check, without waiting for the normal deadline.

    Args:
        clock: Fake monotonic clock that records requested waits.
    """
    reread = SpotAccountReread()
    probe = _Probe(clock, [False, False, True])
    reread.blocked_on_reservation(probe)

    await reread.wait(200.0)

    assert probe.calls == [100.0, 105.0, 110.0]
    assert clock.sleeps == [5.0, 5.0]


async def test_missing_proof_cannot_extend_the_regular_deadline(clock: _Clock) -> None:
    """Keep the normal poll when the blocking settlement remains unproven.

    Given: A blocked observer and three checks without readiness.
    When: The regular deadline is between two checks.
    Then: The last wait ends at that deadline without probing after it.

    Args:
        clock: Fake monotonic clock that records requested waits.
    """
    reread = SpotAccountReread()
    probe = _Probe(clock, [False, False, False])
    reread.blocked_on_reservation(probe)

    await reread.wait(12.0)

    assert probe.calls == [100.0, 105.0, 110.0]
    assert clock.sleeps == [5.0, 5.0, 2.0]
    assert clock.now == 112.0


async def test_ready_proof_at_regular_deadline_does_not_start_cooldown(clock: _Clock) -> None:
    """Treat a proof at the normal deadline as a regular observation.

    Given: A readiness check takes the remaining wait time to complete.
    When: Positive proof arrives exactly as the regular deadline ends.
    Then: The next blocked observation can still wake immediately on fresh proof.

    Args:
        clock: Fake monotonic clock that records requested waits.
    """
    reread = SpotAccountReread()

    async def late_proof() -> bool:
        """Complete the current probe at its regular deadline."""
        await clock.sleep(2.0)
        return True

    reread.blocked_on_reservation(late_proof)
    await reread.wait(2.0)
    reread.begin_poll()
    probe = _Probe(clock, [True])
    reread.blocked_on_reservation(probe)

    await reread.wait(200.0)

    assert probe.calls == [102.0]
    assert clock.sleeps == [2.0]


async def test_unavailable_proof_waits_out_the_period_without_retrying(clock: _Clock) -> None:
    """Stop querying when the readiness check is unavailable.

    Given: The observer receives a pending result and then an unavailable result.
    When: It waits for the scheduled account observation.
    Then: The second query ends rechecks and the normal deadline is preserved.

    Args:
        clock: Fake monotonic clock that records requested waits.
    """
    reread = SpotAccountReread()
    probe = _Probe(clock, [False, None])
    reread.blocked_on_reservation(probe)

    await reread.wait(200.0)

    assert probe.calls == [100.0, 105.0]
    assert clock.sleeps == [5.0, 195.0]


async def test_probe_timeout_falls_back_to_the_regular_deadline(clock: _Clock) -> None:
    """Bound a slow evidence read without starting another check.

    Given: A blocked capture whose readiness check times out.
    When: The scheduler handles the timeout after some wait time has elapsed.
    Then: It waits out the remainder of the regular period and makes no second query.

    Args:
        clock: Fake monotonic clock that records requested waits.
    """
    reread = SpotAccountReread()

    async def timeout() -> bool:
        """Model a read timing out two seconds into the wait."""
        await clock.sleep(2.0)
        raise TimeoutError

    reread.blocked_on_reservation(timeout)
    await reread.wait(200.0)

    assert clock.sleeps == [2.0, 198.0]


async def test_cooldown_requires_proof_to_still_hold_when_the_poll_wakes(clock: _Clock) -> None:
    """Recheck an early positive result rather than holding it through cooldown.

    Given: One wake starts cooldown and a new reservation briefly invalidates positive proof.
    When: The observer checks again after the cooldown is over.
    Then: It wakes only when the check again proves there are no outstanding reservations.

    Args:
        clock: Fake monotonic clock that records requested waits.
    """
    reread = SpotAccountReread()
    first_probe = _Probe(clock, [True])
    reread.blocked_on_reservation(first_probe)
    await reread.wait(200.0)
    clock.now += 5.0
    reread.begin_poll()
    probe = _Probe(clock, [True, False, False, True])
    reread.blocked_on_reservation(probe)

    await reread.wait(200.0)

    assert first_probe.calls == [100.0]
    assert probe.calls == [105.0, 110.0, 115.0, 120.0]
    assert clock.sleeps == [5.0, 5.0, 5.0]


async def test_regular_deadline_takes_precedence_over_the_cooldown(clock: _Clock) -> None:
    """Keep the scheduled poll available during a cooldown.

    Given: An earlier wake started a cooldown.
    When: The next regular deadline expires during an eligible wake's cooldown.
    Then: The observer stops waiting at the deadline without starting another cooldown.

    Args:
        clock: Fake monotonic clock that records requested waits.
    """
    reread = SpotAccountReread()
    reread.blocked_on_reservation(_Probe(clock, [True]))
    await reread.wait(200.0)
    clock.now += 5.0
    reread.begin_poll()
    first_probe = _Probe(clock, [True])
    reread.blocked_on_reservation(first_probe)
    await reread.wait(4.0)
    assert clock.now == 109.0
    reread.begin_poll()
    probe = _Probe(clock, [True, True, True])
    reread.blocked_on_reservation(probe)

    await reread.wait(200.0)

    assert first_probe.calls == [105.0]
    assert probe.calls == [109.0, 114.0, 119.0]
    assert clock.sleeps == [4.0, 5.0, 5.0]


async def test_due_observation_skips_the_probe(clock: _Clock) -> None:
    """Keep a due observation from waiting for another proof.

    Given: The preceding cash comparison was blocked.
    When: The next scheduled poll is already due.
    Then: The scheduler makes no read or additional wait.

    Args:
        clock: Fake monotonic clock that records requested waits.
    """
    reread = SpotAccountReread()
    probe = _Probe(clock, [True])
    reread.blocked_on_reservation(probe)

    await reread.wait(0.0)

    assert probe.calls == []
    assert clock.sleeps == []


async def test_probe_deadline_cancels_the_in_flight_read() -> None:
    """Stop waiting for proof at the account observer deadline.

    Given: A readiness check that would otherwise wait indefinitely.
    When: Its regular poll deadline is shorter than the per-check time limit.
    Then: The scheduler cancels the sole probe and lets the regular poll continue.
    """
    waiting_forever = asyncio.Event()
    cancelled = asyncio.Event()
    calls: list[bool] = []

    async def stalled() -> bool:
        """Block until cancellation so the test observes the scope's cleanup."""
        calls.append(True)
        try:
            await waiting_forever.wait()
        finally:
            cancelled.set()
        return True

    reread = SpotAccountReread()
    reread.blocked_on_reservation(stalled)

    await asyncio.wait_for(reread.wait(0.02), timeout=1.0)

    assert calls == [True]
    assert cancelled.is_set()


async def test_cancelled_observer_cancels_its_probe_without_a_background_task() -> None:
    """Keep readiness work in the existing observer task.

    Given: The observer has entered a readiness check that has yet to complete.
    When: The observer task is cancelled.
    Then: The same task ran the probe and cancelled it before returning to its owner.
    """
    entered = asyncio.Event()
    never = asyncio.Event()
    cancelled = asyncio.Event()
    tasks: list[asyncio.Task[object] | None] = []

    async def stalled() -> bool:
        """Record which task probes and wait for cancellation."""
        tasks.append(asyncio.current_task())
        entered.set()
        try:
            await never.wait()
        finally:
            cancelled.set()
        return True

    reread = SpotAccountReread()
    reread.blocked_on_reservation(stalled)
    observer = asyncio.create_task(reread.wait(60.0))
    await asyncio.wait_for(entered.wait(), timeout=1.0)
    observer.cancel()
    with pytest.raises(asyncio.CancelledError):
        await observer

    assert tasks == [observer]
    assert cancelled.is_set()
