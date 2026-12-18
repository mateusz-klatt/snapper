"""Tests for the watchdog that ends a process with a frozen event loop."""

import asyncio
import faulthandler
import subprocess
import sys
from unittest.mock import Mock

import pytest

from snapper.core import event_loop_watchdog as module
from snapper.core.event_loop_watchdog import event_loop_watchdog
from snapper.core.event_loop_watchdog import exits_when_loop_stops
from snapper.core.event_loop_watchdog import resolve_watchdog_seconds

_PROGRAM = """
import asyncio, time
from snapper.core.event_loop_watchdog import event_loop_watchdog

async def main():
    async with event_loop_watchdog(1.0):
        await asyncio.sleep({healthy_s})
        {then}
    print("finished")

asyncio.run(main())
"""


def _run_program(healthy_s: float, then: str) -> subprocess.CompletedProcess[str]:
    """Run a small service with a one-second watchdog in its own process."""
    return subprocess.run(
        [sys.executable, "-c", _PROGRAM.format(healthy_s=healthy_s, then=then)],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


@pytest.fixture
def deadline(monkeypatch: pytest.MonkeyPatch) -> tuple[Mock, Mock]:
    """Replace the interpreter's deadline, so that no test can end the test process."""
    arm, cancel = Mock(), Mock()
    monkeypatch.setattr(faulthandler, "dump_traceback_later", arm)
    monkeypatch.setattr(faulthandler, "cancel_dump_traceback_later", cancel)
    return arm, cancel


def test_frozen_loop_ends_the_process_with_its_stack() -> None:
    """A blocked event loop becomes an exit that a supervisor can see.

    Given: A service whose event loop is blocked by a synchronous call.
    When: The loop stands still for longer than the watchdog allows.
    Then: The process exits with code 1 and writes the blocked stack.
    """
    result = _run_program(0.0, "time.sleep(50)")
    assert result.returncode == 1
    assert "finished" not in result.stdout
    assert "Timeout" in result.stderr
    assert "in main" in result.stderr


def test_running_loop_outlives_the_timeout() -> None:
    """A loop that runs keeps its process alive, also after the watchdog ends.

    Given: A service that runs for longer than the watchdog timeout.
    When: It finishes and leaves the watchdog.
    Then: The process ends normally.
    """
    result = _run_program(2.5, "pass")
    assert (result.returncode, result.stdout.strip()) == (0, "finished")


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, 120.0),
        (" ", 120.0),
        ("0", 0.0),
        ("5", 60.0),
        ("300", 300.0),
        ("-1", 120.0),
        ("nan", 120.0),
        ("soon", 120.0),
    ],
)
def test_timeout_is_parsed_with_a_floor(value: str | None, expected: float) -> None:
    """A bad value can neither disable the watchdog nor make it trigger at once.

    Given: A raw environment value.
    When: It is resolved.
    Then: Only zero disables, small values rise to the floor, and the rest falls back.
    """
    assert resolve_watchdog_seconds(value) == expected


async def test_deadline_moves_until_the_watchdog_ends(deadline: tuple[Mock, Mock]) -> None:
    """The deadline is cancelled at the end and never set again.

    Given: A watchdog with a very short timeout.
    When: The loop runs for a while, and goes on after the watchdog has ended.
    Then: The deadline moved several times, was cancelled once and stays cancelled.
    """
    arm, cancel = deadline
    async with event_loop_watchdog(0.02):
        await asyncio.sleep(0.05)
        cancel.assert_not_called()
    moves = arm.call_count
    assert moves > 1
    cancel.assert_called_once_with()
    await asyncio.sleep(0.02)
    assert arm.call_count == moves


async def test_disabled_watchdog_sets_no_deadline(
    deadline: tuple[Mock, Mock], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Zero in the environment turns the watchdog off.

    Given: A watchdog that is disabled in the environment.
    When: A service runs under it.
    Then: No deadline is set.
    """
    monkeypatch.setenv(module.WATCHDOG_ENV_VAR, "0")
    async with event_loop_watchdog():
        await asyncio.sleep(0)
    deadline[0].assert_not_called()


async def test_decorated_service_keeps_its_arguments_and_result(
    deadline: tuple[Mock, Mock], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The decorator watches the whole call and ends with it, also on an error.

    Given: A service function under the decorator and the default timeout.
    When: It returns, and then fails.
    Then: The result and the error pass through and each deadline is cancelled.
    """
    monkeypatch.delenv(module.WATCHDOG_ENV_VAR, raising=False)

    @exits_when_loop_stops
    async def divide(a: int, *, by: int) -> int:
        return a // by

    assert await divide(6, by=3) == 2
    with pytest.raises(ZeroDivisionError):
        await divide(1, by=0)
    arm, cancel = deadline
    assert [call.args for call in arm.call_args_list] == [(120.0,), (120.0,)]
    assert cancel.call_count == 2
