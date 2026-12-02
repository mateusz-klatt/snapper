"""Process supervision for the one-shot poll loop."""

import asyncio

import pytest

from snapper.strategies.process_wrapper import _dead_strategy_task
from snapper.strategies.process_wrapper import _supervised_strategy_tasks
from snapper.strategies.process_wrapper import create_strategy_process


def _wrapper(name: str) -> object:
    """Build a paper strategy process without starting it."""
    wrapper_cls = create_strategy_process(
        name,
        "OneShotRoundtrip",
        {
            "name": name,
            "inputs": ["market.kraken.BTC-USD.candles.1h"],
            "outputs": ["BTC-USD"],
            "exchange": "paper",
            "params": {},
        },
    )
    wrapper = wrapper_cls(
        name=name,
        inputs=["market.kraken.BTC-USD.candles.1h"],
        outputs=["BTC-USD"],
    )
    wrapper._stop_event = asyncio.Event()
    return wrapper


class _Carrier:
    """Hold listen and poll tasks without starting a strategy."""


async def _raise_later() -> None:
    """Exit a supervised task with an error."""
    raise ValueError("socket died")


async def _return_later() -> None:
    """Exit a supervised task without an error."""
    return None


async def _wait_forever() -> None:
    """Stay pending until the test cancels the task."""
    await asyncio.Event().wait()


def test_supervised_tasks_ignore_missing_and_foreign_objects() -> None:
    """Only real listen and poll tasks are supervised.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: Only real listen and poll tasks are supervised.
    """
    assert _supervised_strategy_tasks(None) == set()
    carrier = _Carrier()
    carrier._listen_task = "idle"
    carrier._poll_task = "idle"
    assert _supervised_strategy_tasks(carrier) == set()


async def test_running_tasks_are_not_treated_as_dead() -> None:
    """A supervised task that is still running does not fail the process.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A supervised task that is still running does not fail the process.
    """
    _dead_strategy_task("round", set(), set(), None)
    listen = asyncio.create_task(_wait_forever())
    try:
        _dead_strategy_task("round", {listen}, set(), None)
    finally:
        listen.cancel()
        await asyncio.gather(listen, return_exceptions=True)


async def test_dead_poll_is_distinct_from_a_live_listen_task() -> None:
    """A finished poll is reported even when the listen task is still running.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A finished poll is reported even when the listen task is still running.
    """
    poll = asyncio.create_task(_raise_later())
    listen = asyncio.create_task(_wait_forever())
    await asyncio.sleep(0)
    with pytest.raises(RuntimeError, match="poll loop exited unexpectedly") as raised:
        _dead_strategy_task("round", {poll, listen}, {poll}, poll)
    assert isinstance(raised.value.__cause__, ValueError)
    listen.cancel()


async def test_cancelled_poll_and_quiet_listen_have_no_cause() -> None:
    """A cancel and a normal return both fail the process without a cause.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A cancel and a normal return both fail the process without a cause.
    """
    poll = asyncio.create_task(_wait_forever())
    poll.cancel()
    listen = asyncio.create_task(_return_later())
    await asyncio.sleep(0)
    with pytest.raises(RuntimeError, match="poll loop exited unexpectedly") as cancelled:
        _dead_strategy_task("round", {poll}, {poll}, poll)
    assert cancelled.value.__cause__ is None
    with pytest.raises(RuntimeError, match="listen loop exited unexpectedly") as quiet:
        _dead_strategy_task("round", {listen, poll}, {listen}, poll)
    assert quiet.value.__cause__ is None


async def test_wrapper_poll_death_and_idle_stop() -> None:
    """The wrapper raises for a dead poll and returns when nothing is running.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: The wrapper raises for a dead poll and returns when nothing is running.
    """
    wrapper = _wrapper("oneshot_poll_death")
    carrier = _Carrier()
    carrier._listen_task = asyncio.create_task(_wait_forever())
    carrier._poll_task = asyncio.create_task(_raise_later())
    wrapper.strategy = carrier
    with pytest.raises(RuntimeError, match="poll loop exited unexpectedly"):
        await wrapper._wait_stop_or_listen_death()
    carrier._listen_task.cancel()
    idle = _wrapper("oneshot_idle_stop")
    idle.strategy = None
    idle._stop_event.set()
    await idle._wait_stop_or_listen_death()


async def test_wrapper_returns_when_stop_wins_over_a_finished_poll() -> None:
    """A requested stop returns before a finished poll is treated as a crash.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A requested stop returns before a finished poll is treated as a crash.
    """
    wrapper = _wrapper("oneshot_stop_wins")
    carrier = _Carrier()
    carrier._poll_task = asyncio.create_task(_return_later())
    await asyncio.sleep(0)
    wrapper.strategy = carrier
    wrapper._stop_event.set()
    await wrapper._wait_stop_or_listen_death()
