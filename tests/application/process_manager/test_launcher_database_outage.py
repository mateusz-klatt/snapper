"""Restarts while the database is unreachable do not spend the restart budget."""

import asyncio
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from snapper.application.process_manager import launcher as launcher_module
from snapper.application.process_manager.launcher import ProcessLauncherService
from snapper.application.process_manager.launcher import _DesiredState
from snapper.application.process_manager.models import ProcessConfigModel
from snapper.application.process_manager.strategy_scope import StrategyScopeError
from snapper.core.types import ProcessLifecycleEnum
from snapper.core.types import ProcessRestartPolicyEnum
from snapper.core.types import ProcessRoleEnum
from snapper.core.types import ProcessRunStatusEnum
from snapper.data.database_outage import DatabaseUnavailableError

NAME = "oneshot"


def _launcher(monkeypatch: pytest.MonkeyPatch) -> ProcessLauncherService:
    """Return a launcher that wants one thread strategy running.

    Args:
        monkeypatch: Patcher that freezes the launcher clock.

    Returns:
        The armed launcher.
    """
    launcher = ProcessLauncherService(MagicMock())
    launcher._desired_state[NAME] = _DesiredState.RUNNING
    launcher._restart_configs[NAME] = _config()
    launcher._restart_uptime_start[NAME] = 0.0
    monkeypatch.setattr(launcher_module, "_monotonic", lambda: 0.0)
    return launcher


def _config() -> ProcessConfigModel:
    """Return a long-running thread strategy that always restarts."""
    return ProcessConfigModel(
        name=NAME,
        enabled=True,
        mode="thread",
        class_path="test.Strategy",
        method="start",
        parameters={},
        role=ProcessRoleEnum.STRATEGY,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        restart_policy=ProcessRestartPolicyEnum.ALWAYS,
        tags=("strategy",),
    )


async def _run_restarts(launcher: ProcessLauncherService) -> None:
    """Await every restart task, including those scheduled by the previous one."""
    while (task := launcher._restart_tasks.get(NAME)) is not None:
        await task


async def _dead_task(error: Exception) -> asyncio.Task[object]:
    """Return a finished task that raised the given error."""

    async def fail() -> object:
        raise error

    task = asyncio.create_task(fail())
    await asyncio.wait({task})
    return task


async def test_outage_longer_than_the_budget_ends_in_a_running_strategy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The strategy starts again after an outage longer than the whole budget.

    Given: A live configuration read that is refused more often than either budget.
    When: The database returns.
    Then: The process starts once, is not parked, and no failure was counted.
    """
    launcher = _launcher(monkeypatch)
    refusals = launcher_module._MAX_TOTAL_FAILED_RESTARTS + 4
    started = AsyncMock()
    monkeypatch.setattr(launcher, "start_process", started)
    monkeypatch.setattr(launcher_module, "live_strategy_parameters", lambda _scope: object())
    monkeypatch.setattr(launcher_module, "get_repository", lambda _url: object())
    resolve = AsyncMock(side_effect=[ConnectionRefusedError("down")] * refusals + [{"a": 1}])
    monkeypatch.setattr(launcher_module, "resolve_live_strategy_start", resolve)
    delays: list[float] = []

    async def sleep(delay: float) -> None:
        delays.append(delay)

    monkeypatch.setattr(launcher_module.asyncio, "sleep", sleep)
    log = MagicMock()
    monkeypatch.setattr(launcher_module, "logger", log)

    launcher._schedule_database_restart(NAME)
    await _run_restarts(launcher)

    assert started.await_count == 1
    assert started.await_args is not None
    assert started.await_args.args[0].parameters == {"a": 1}
    assert launcher.is_parked(NAME) is False
    assert launcher._restart_attempts.get(NAME, 0) == 0
    assert launcher._total_failed_restarts.get(NAME, 0) == 0
    assert len(delays) == refusals + 1
    assert delays[0] < delays[1] < delays[2] == delays[-1] <= 12.5
    levels = [call.args[0] for call in log.log.call_args_list]
    assert levels.count("ERROR") == (refusals + 1) // 6
    assert levels[0] == "WARNING"


async def test_scope_refusal_still_parks(monkeypatch: pytest.MonkeyPatch) -> None:
    """A refused scope spends the budget and parks the process.

    Given: A reachable database and a live scope that is refused every time.
    When: The launcher keeps restarting the strategy.
    Then: It parks after the ordinary number of attempts.
    """
    launcher = _launcher(monkeypatch)
    monkeypatch.setattr(launcher_module, "live_strategy_parameters", lambda _scope: object())
    monkeypatch.setattr(launcher_module, "get_repository", lambda _url: object())
    resolve = AsyncMock(side_effect=StrategyScopeError("revoked"))
    monkeypatch.setattr(launcher_module, "resolve_live_strategy_start", resolve)
    monkeypatch.setattr(launcher_module.asyncio, "sleep", AsyncMock())
    launcher._schedule_delayed_restart(NAME)
    await _run_restarts(launcher)
    assert resolve.await_count == launcher_module._MAX_RESTART_ATTEMPTS
    assert launcher.is_parked(NAME) is True


async def test_a_strategy_that_dies_of_the_outage_keeps_its_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A task that reports the outage is retried without counting a failure.

    Given: A strategy task whose wrapped cause is the named outage.
    When: Its death is handled, then it dies of an ordinary error.
    Then: Only the second death is counted.
    """
    launcher = _launcher(monkeypatch)
    delayed = AsyncMock()
    monkeypatch.setattr(launcher, "_delayed_restart", delayed)
    wrapped = RuntimeError("poll loop exited")
    wrapped.__cause__ = DatabaseUnavailableError("down")
    task = await _dead_task(wrapped)
    await launcher._maybe_schedule_restart(NAME, ProcessRunStatusEnum.FAILED, completed_task=task)
    await launcher._restart_tasks.pop(NAME)
    assert launcher._database_restart_attempts[NAME] == 1
    assert launcher._restart_attempts.get(NAME, 0) == 0

    ordinary = await _dead_task(RuntimeError("bug"))
    await launcher._maybe_schedule_restart(
        NAME, ProcessRunStatusEnum.FAILED, completed_task=ordinary
    )
    await launcher._restart_tasks.pop(NAME)
    assert launcher._restart_attempts[NAME] == 1


async def test_a_cancelled_task_reports_no_outage() -> None:
    """A cancelled task has no exception to classify.

    Given: A task that was cancelled.
    When: The launcher asks whether it reported an outage.
    Then: The answer is no.
    """
    task = asyncio.create_task(asyncio.sleep(60))
    task.cancel()
    await asyncio.wait({task})
    assert launcher_module._task_reports_database_outage(task) is False


@pytest.mark.parametrize("nonce", [None, "restart-1"])
async def test_reconcile_does_not_count_an_outage(
    monkeypatch: pytest.MonkeyPatch, nonce: str | None
) -> None:
    """A reconcile start refused by the outage is retried on the next tick.

    Given: An enabled strategy whose start cannot reach the database.
    When: Reconcile tries more often than its own budget.
    Then: Nothing is counted or parked, with or without an operator restart.
    """
    launcher = ProcessLauncherService(MagicMock())
    config = _config()
    config.restart_nonce = nonce
    outage = AsyncMock(side_effect=DatabaseUnavailableError("down"))
    monkeypatch.setattr(launcher, "_reconcile_start_owned", outage)
    for _ in range(launcher_module._RECONCILE_START_FAILURE_BUDGET + 1):
        with pytest.raises(DatabaseUnavailableError):
            await launcher._reconcile_one(config)
    assert launcher.is_parked(NAME) is False
    assert NAME not in launcher._reconcile_start_failures
