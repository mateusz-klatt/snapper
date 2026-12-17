"""Supersession-safety tests for the process launcher.

Regression coverage for the 2026-07-08 zombie-strategy incident: rapid
desired-state churn (restart + config change + stop within seconds) let a
stale completion callback evict the SUCCESSOR's tracking, a stale watchdog
respawn double-start the name, and the per-name map overwrites drop the
only handles to a still-running instance — unreachable by every stop path.

These tests pin the repaired invariant: at most one live instance per
logical process name, every live instance stays reachable by a stop path,
and a superseded completion may only finalize its OWN run row.
"""

import asyncio
import contextlib
import subprocess
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from typing import cast
from unittest import mock
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from sqlalchemy import select

from snapper.application.process_manager import launcher as launcher_module
from snapper.application.process_manager.launcher import ProcessLauncherService
from snapper.application.process_manager.launcher import _DesiredState
from snapper.application.process_manager.launcher import _RunFinalization
from snapper.application.process_manager.models import ProcessConfigModel
from snapper.application.process_manager.models import ProcessInstanceInfo
from snapper.application.process_manager.run_recorder import ProcessRunRecorder
from snapper.application.process_manager.spawner import ProcessSpawnerService
from snapper.config.app import AppSettings
from snapper.core.types import ProcessLifecycleEnum
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRestartPolicyEnum
from snapper.core.types import ProcessRoleEnum
from snapper.core.types import ProcessRunStatusEnum
from snapper.core.types import StopProcessStatusEnum
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import ProcessRun
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import get_repository


class _StubSettings(SimpleNamespace):
    """Namespace settings stub carrying only the db_url the launcher stores."""

    db_url: str = "sqlite:///:memory:"
    process_autostart_profile: Any = None


class _LongRunningProcess:
    """Process stub whose start() blocks until cancelled."""

    async def start(self) -> None:
        """Wait forever; unwinds cleanly on task cancellation."""
        await asyncio.Event().wait()

    async def stop(self) -> None:
        """No-op stop matching the launcher's instance-stop contract."""
        return None


def _make_factory() -> ProcessLauncherService:
    """Build a launcher with a mocked run recorder (no DB access)."""
    factory = ProcessLauncherService(settings=cast(AppSettings, _StubSettings()))
    factory._run_recorder = cast(
        ProcessRunRecorder,
        SimpleNamespace(update_run_record=AsyncMock()),
    )
    return factory


def _make_config(name: str) -> ProcessConfigModel:
    """Build a minimal thread-mode LONG_RUNNING config for tests."""
    return ProcessConfigModel(
        name=name,
        enabled=True,
        mode="thread",
        class_path="tests.dummy.LongRunning",
        method="start",
        parameters={},
        note=None,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.CORE,
        tags=(),
        parameters_schema=None,
    )


async def _finished_task() -> asyncio.Task[None]:
    """Return a task that already completed successfully."""
    task = asyncio.create_task(asyncio.sleep(0))
    await task
    return task


async def _cancelled_task() -> asyncio.Task[None]:
    """Return a task that already completed as cancelled."""
    task = asyncio.create_task(asyncio.sleep(60))
    await asyncio.sleep(0)
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task
    return task


@pytest.mark.asyncio
async def test_stale_task_completion_leaves_successor_tracking_untouched() -> None:
    """A completed task that lost its slot must not evict the successor.

    Given: A successor task owns ``process_tasks[name]`` and a successor
        instance owns ``started_processes[name]``,
    When: The superseded predecessor's completion handler runs,
    Then: Neither map is mutated, the watchdog is not driven, the by-name
        finalize is not called, and only the predecessor's own run row is
        finalized via ``_finalize_superseded_run``.
    """
    factory = _make_factory()
    old_task = await _cancelled_task()
    successor_task = asyncio.create_task(asyncio.sleep(60))
    successor_instance = object()
    factory.process_tasks["s"] = successor_task
    factory.started_processes["s"] = successor_instance
    factory.process_lifecycles["s"] = ProcessLifecycleEnum.LONG_RUNNING
    factory.process_roles["s"] = ProcessRoleEnum.CORE
    finalize_by_name = AsyncMock()
    finalize_superseded = AsyncMock()
    restart_mock = AsyncMock()
    with (
        mock.patch.object(factory, "_finalize_process_run", finalize_by_name),
        mock.patch.object(factory, "_finalize_superseded_run", finalize_superseded),
        mock.patch.object(factory, "_maybe_schedule_restart", restart_mock),
    ):
        await factory._handle_task_completion("s", old_task, "run-old")
    finalize_by_name.assert_not_awaited()
    restart_mock.assert_not_awaited()
    finalize_superseded.assert_awaited_once_with(
        "s", "run-old", ProcessRunStatusEnum.CANCELLED, error=None
    )
    assert factory.process_tasks.get("s") is successor_task
    assert factory.started_processes.get("s") is successor_instance
    successor_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await successor_task


@pytest.mark.asyncio
async def test_stale_completion_detected_via_started_processes_after_mode_switch() -> None:
    """A task completion with no task slot but a live instance is superseded.

    Given: ``process_tasks`` has no entry (a stop popped the predecessor)
        while ``started_processes`` holds a native successor after a
        thread-to-process mode switch,
    When: The predecessor's completion handler runs,
    Then: It takes the superseded path — no by-name finalize, no map pops.
    """
    factory = _make_factory()
    old_task = await _finished_task()
    successor_instance = object()
    factory.started_processes["m"] = successor_instance
    finalize_by_name = AsyncMock()
    finalize_superseded = AsyncMock()
    restart_mock = AsyncMock()
    with (
        mock.patch.object(factory, "_finalize_process_run", finalize_by_name),
        mock.patch.object(factory, "_finalize_superseded_run", finalize_superseded),
        mock.patch.object(factory, "_maybe_schedule_restart", restart_mock),
    ):
        await factory._handle_task_completion("m", old_task, "run-old")
    finalize_by_name.assert_not_awaited()
    restart_mock.assert_not_awaited()
    finalize_superseded.assert_awaited_once()
    assert factory.started_processes.get("m") is successor_instance


@pytest.mark.asyncio
async def test_finalize_superseded_run_is_idempotent_and_skips_none() -> None:
    """The per-run finalizer no-ops on None ids and already-closed rows.

    Given: A launcher whose finalized-run set already holds ``run-x``,
    When: ``_finalize_superseded_run`` runs for None, for ``run-x``, and
        for a fresh ``run-y``,
    Then: Only ``run-y`` reaches the run recorder and joins the set.
    """
    factory = _make_factory()
    recorder = cast(SimpleNamespace, factory._run_recorder)
    factory._mark_run_finalized("run-x")
    await factory._finalize_superseded_run("p", None, ProcessRunStatusEnum.CANCELLED)
    await factory._finalize_superseded_run("p", "run-x", ProcessRunStatusEnum.CANCELLED)
    recorder.update_run_record.assert_not_awaited()
    await factory._finalize_superseded_run(
        "p", "run-y", ProcessRunStatusEnum.CANCELLED, error="late"
    )
    recorder.update_run_record.assert_awaited_once_with(
        "run-y", ProcessRunStatusEnum.CANCELLED, result=None, error="late"
    )
    assert "run-y" in factory._finalized_run_ids


@pytest.mark.asyncio
async def test_finalize_process_run_marks_run_id_finalized() -> None:
    """The by-name finalizer records the popped run id as finalized.

    Given: ``active_runs`` maps a name to a run id,
    When: ``_finalize_process_run`` closes it,
    Then: The id lands in the finalized-run set, so a later superseded
        finalize of the same id is a no-op.
    """
    factory = _make_factory()
    factory.active_runs["p"] = "run-1"
    factory.active_run_started_at["p"] = datetime.now(UTC)
    await factory._finalize_process_run("p", ProcessRunStatusEnum.CANCELLED)
    assert "run-1" in factory._finalized_run_ids
    recorder = cast(SimpleNamespace, factory._run_recorder)
    recorder.update_run_record.reset_mock()
    await factory._finalize_superseded_run("p", "run-1", ProcessRunStatusEnum.CANCELLED)
    recorder.update_run_record.assert_not_awaited()


def test_mark_run_finalized_evicts_oldest_past_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    """The finalized-run set stays bounded by evicting insertion order.

    Given: A cap of 3,
    When: Five run ids are marked finalized,
    Then: Only the newest three remain.
    """
    monkeypatch.setattr(launcher_module, "_FINALIZED_RUN_IDS_CAP", 3)
    factory = _make_factory()
    for index in range(5):
        factory._mark_run_finalized(f"run-{index}")
    assert list(factory._finalized_run_ids) == ["run-2", "run-3", "run-4"]


@pytest.mark.asyncio
async def test_start_process_reaps_live_predecessor_before_tracking() -> None:
    """A start with a live predecessor reaps it instead of overwriting.

    Given: A live predecessor task + instance + active run for the name,
    When: ``start_process`` launches a successor,
    Then: The predecessor task is cancelled, its run row is finalized as
        CANCELLED with the supersession error, and the maps hold exactly
        the successor.
    """
    factory = _make_factory()
    old_task: asyncio.Task[None] = asyncio.create_task(asyncio.sleep(60))
    await asyncio.sleep(0)
    old_instance = SimpleNamespace(stop=AsyncMock())
    factory.process_tasks["x"] = cast(asyncio.Task[object], old_task)
    factory.started_processes["x"] = old_instance
    factory.active_runs["x"] = "run-A"
    factory.active_run_started_at["x"] = datetime.now(UTC)
    factory._create_process_run_record = AsyncMock(return_value="run-B")
    factory.import_class = lambda path, name=None, template=None: _LongRunningProcess
    await factory.start_process(_make_config("x"))
    assert old_task.cancelled()
    old_instance.stop.assert_awaited_once()
    recorder = cast(SimpleNamespace, factory._run_recorder)
    assert (
        mock.call(
            "run-A",
            ProcessRunStatusEnum.CANCELLED,
            result=None,
            error="superseded by a newer start",
        )
        in recorder.update_run_record.await_args_list
    )
    assert factory.active_runs.get("x") == "run-B"
    assert factory.process_tasks.get("x") is not None
    assert factory.process_tasks["x"] is not old_task
    assert isinstance(factory.started_processes.get("x"), _LongRunningProcess)
    await factory.stop_process_by_name("x")
    await asyncio.sleep(0.05)


@pytest.mark.asyncio
async def test_start_process_refuses_when_predecessor_survives_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cancellation-absorbing predecessor blocks the successor start.

    Given: A predecessor task that swallows cancellation and keeps
        running, with the reap timeout shrunk for the test,
    When: ``start_process`` is called for the same name,
    Then: It raises RuntimeError and RETAINS the predecessor's handles,
        so the wedged instance stays stoppable and is never double-run.
    """
    monkeypatch.setattr(launcher_module, "_REAP_PREDECESSOR_TIMEOUT_S", 0.05)
    factory = _make_factory()
    release = asyncio.Event()

    async def _stubborn() -> None:
        """Absorb cancellation until the release event is set."""
        while True:
            try:
                await release.wait()
                return
            except asyncio.CancelledError:
                if release.is_set():
                    raise

    stubborn_task: asyncio.Task[None] = asyncio.create_task(_stubborn())
    await asyncio.sleep(0)
    factory.process_tasks["w"] = cast(asyncio.Task[object], stubborn_task)
    successor_config = _make_config("w")
    with pytest.raises(RuntimeError, match="survived cancellation"):
        await factory.start_process(successor_config)
    assert factory.process_tasks.get("w") is stubborn_task
    release.set()
    await stubborn_task


@pytest.mark.asyncio
async def test_reap_restores_task_slot_when_reap_itself_is_cancelled() -> None:
    """An outer cancellation of the reap await re-attaches the predecessor.

    Given: A cancellation-absorbing predecessor task and a reap running
        inside a wrapper task (the reconcile ``wait_for`` shape),
    When: The wrapper is cancelled while the reap awaits the predecessor,
    Then: The task slot is restored so the still-live predecessor stays
        reachable by a stop, and the cancellation propagates.
    """
    factory = _make_factory()
    release = asyncio.Event()

    async def _stubborn() -> None:
        """Absorb cancellation until the release event is set."""
        while True:
            try:
                await release.wait()
                return
            except asyncio.CancelledError:
                if release.is_set():
                    raise

    stubborn_task: asyncio.Task[None] = asyncio.create_task(_stubborn())
    await asyncio.sleep(0)
    factory.process_tasks["rc"] = cast(asyncio.Task[object], stubborn_task)
    reap_task = asyncio.create_task(factory._reap_superseded_instance("rc"))
    await asyncio.sleep(0.05)
    reap_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await reap_task
    assert factory.process_tasks.get("rc") is stubborn_task
    release.set()
    await stubborn_task


@pytest.mark.asyncio
async def test_reap_restores_instance_when_stop_is_cancelled() -> None:
    """An outer cancellation during instance.stop() re-attaches the instance.

    Given: A tracked instance whose ``stop`` raises ``CancelledError``
        (the outer reconcile timeout landing inside the stop await),
    When: ``_reap_superseded_instance`` runs,
    Then: The instance entry is restored and the cancellation propagates
        unwrapped.
    """
    factory = _make_factory()

    async def _cancelled_stop() -> None:
        raise asyncio.CancelledError()

    instance = SimpleNamespace(stop=_cancelled_stop)
    factory.started_processes["ic"] = instance
    with pytest.raises(asyncio.CancelledError):
        await factory._reap_superseded_instance("ic")
    assert factory.started_processes.get("ic") is instance


@pytest.mark.asyncio
async def test_start_process_refuses_when_predecessor_stop_fails() -> None:
    """A predecessor instance whose stop() raises blocks the successor.

    Given: A tracked instance whose ``stop`` raises,
    When: ``start_process`` is called for the same name,
    Then: It raises RuntimeError and the instance stays tracked.
    """
    factory = _make_factory()
    broken = SimpleNamespace(stop=AsyncMock(side_effect=RuntimeError("wedged")))
    factory.started_processes["b"] = broken
    successor_config = _make_config("b")
    with pytest.raises(RuntimeError, match="failed to stop"):
        await factory.start_process(successor_config)
    assert factory.started_processes.get("b") is broken


@pytest.mark.asyncio
async def test_delayed_restart_noops_when_instance_already_live() -> None:
    """A stale watchdog respawn must not double-start a live name.

    Given: desired-RUNNING and a live instance (or a live task) already
        tracked for the name,
    When: ``_delayed_restart`` fires,
    Then: ``start_process`` is never called.
    """
    factory = _make_factory()
    start_mock = AsyncMock()
    factory._desired_state["d"] = _DesiredState.RUNNING
    factory.started_processes["d"] = object()
    with mock.patch.object(factory, "start_process", start_mock):
        await factory._delayed_restart("d", 0)
    start_mock.assert_not_awaited()
    factory.started_processes.pop("d")
    live_task: asyncio.Task[None] = asyncio.create_task(asyncio.sleep(60))
    await asyncio.sleep(0)
    factory.process_tasks["d"] = cast(asyncio.Task[object], live_task)
    with mock.patch.object(factory, "start_process", start_mock):
        await factory._delayed_restart("d", 0)
    start_mock.assert_not_awaited()
    live_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await live_task


@pytest.mark.asyncio
async def test_stop_process_by_name_stops_task_only_survivor() -> None:
    """A live task without a started_processes entry is still stoppable.

    Given: A live task in ``process_tasks`` and NO ``started_processes``
        entry (the 2026-07-08 zombie shape),
    When: ``stop_process_by_name`` runs,
    Then: It cancels the task and reports SUCCESS instead of NOT_RUNNING.
    """
    factory = _make_factory()
    zombie: asyncio.Task[None] = asyncio.create_task(asyncio.sleep(60))
    await asyncio.sleep(0)
    factory.process_tasks["z"] = cast(asyncio.Task[object], zombie)
    finalize_mock = AsyncMock()
    with mock.patch.object(factory, "_finalize_process_run", finalize_mock):
        result = await factory.stop_process_by_name("z")
    assert result.status is StopProcessStatusEnum.SUCCESS
    assert zombie.cancelled()
    assert "z" not in factory.process_tasks
    finalize_mock.assert_awaited_once()


@pytest.mark.asyncio
async def test_try_chain_result_discards_stale_task_and_coroutine() -> None:
    """Stale chained results are discarded, never re-tracked.

    Given: A successor task owns the slot,
    When: A superseded completion offers a chained task and a chained
        coroutine,
    Then: Both are refused; the task is cancelled and the coroutine
        closed, and the successor's slot is untouched.
    """
    factory = _make_factory()
    successor: asyncio.Task[None] = asyncio.create_task(asyncio.sleep(60))
    old = await _finished_task()
    await asyncio.sleep(0)
    factory.process_tasks["c"] = cast(asyncio.Task[object], successor)
    stale_inner: asyncio.Task[None] = asyncio.create_task(asyncio.sleep(60))
    await asyncio.sleep(0)
    assert factory._try_chain_result("c", stale_inner, old, "run-old") is False
    await asyncio.sleep(0)
    assert stale_inner.cancelled()
    stale_coro = asyncio.sleep(60)
    assert factory._try_chain_result("c", stale_coro, old, "run-old") is False
    assert factory.process_tasks.get("c") is successor
    successor.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await successor


@pytest.mark.asyncio
async def test_handle_process_completion_superseded_finalizes_own_run_only() -> None:
    """A superseded native completion never touches the successor.

    Given: ``started_processes[name]`` holds a successor info while a
        dead predecessor info completes,
    When: ``_handle_process_completion`` runs for the predecessor,
    Then: Only the predecessor's own run row is finalized; the name-keyed
        spawner cleanup is NOT invoked and the successor entry survives.
    """
    factory = _make_factory()
    factory.spawner = MagicMock()
    successor_info = MagicMock()
    factory.started_processes["n"] = successor_info
    predecessor = MagicMock()
    predecessor.run_public_id = "run-old"
    predecessor.process = MagicMock()
    predecessor.process.returncode = -15
    finalize_superseded = AsyncMock()
    with mock.patch.object(factory, "_finalize_superseded_run", finalize_superseded):
        await factory._handle_process_completion("n", predecessor)
    finalize_superseded.assert_awaited_once_with(
        "n",
        "run-old",
        ProcessRunStatusEnum.CANCELLED,
        error="superseded instance exited (code -15)",
    )
    factory.spawner.cleanup.assert_not_called()
    assert factory.started_processes.get("n") is successor_info


@pytest.mark.asyncio
async def test_handle_process_completion_finally_guard_spares_replacer() -> None:
    """The completion's final pops skip a successor registered mid-await.

    Given: An owned native completion whose awaited finalize step lets a
        reap+start replace ``started_processes[name]``,
    When: The handler's ``finally`` block runs,
    Then: The successor's tracking entries are left intact.
    """
    factory = _make_factory()
    factory.spawner = MagicMock()
    proc_info = MagicMock()
    proc_info.process = MagicMock()
    proc_info.process.returncode = 0
    successor_info = MagicMock()
    factory.started_processes["r"] = proc_info
    factory.process_lifecycles["r"] = ProcessLifecycleEnum.LONG_RUNNING
    factory.process_roles["r"] = ProcessRoleEnum.CORE

    async def _replace_during_finalize(
        name: str,
        status: ProcessRunStatusEnum,
        result: object = None,
        error: str | None = None,
        exit_code: int | None = None,
    ) -> None:
        """Simulate a reap + successor start landing inside the await."""
        del name, status, result, error, exit_code
        factory.started_processes["r"] = successor_info

    with (
        mock.patch.object(factory, "_finalize_process_run", _replace_during_finalize),
        mock.patch.object(factory, "_maybe_schedule_restart", AsyncMock()),
    ):
        await factory._handle_process_completion("r", proc_info)
    assert factory.started_processes.get("r") is successor_info
    assert factory.process_lifecycles.get("r") is ProcessLifecycleEnum.LONG_RUNNING
    assert factory.process_roles.get("r") is ProcessRoleEnum.CORE


def _make_instance_info(spawner: object) -> ProcessInstanceInfo:
    """Build a ProcessInstanceInfo bound to the given spawner stub."""
    return ProcessInstanceInfo(
        name="x",
        pid=123,
        started_at=datetime.now(UTC),
        config={},
        process=MagicMock(),
        spawner=spawner,
    )


@pytest.mark.asyncio
async def test_instance_stop_skips_spawner_when_successor_registered() -> None:
    """A stale info must not terminate a successor's re-registered child.

    Given: The spawner registry maps the name to a DIFFERENT info,
    When: The stale info's ``stop`` runs,
    Then: Neither terminate nor cleanup is called.
    """
    spawner = SimpleNamespace(processes={}, terminate=MagicMock(), cleanup=MagicMock())
    stale = _make_instance_info(spawner)
    spawner.processes["x"] = _make_instance_info(spawner)
    await stale.stop()
    spawner.terminate.assert_not_called()
    spawner.cleanup.assert_not_called()


@pytest.mark.asyncio
async def test_instance_stop_terminates_when_it_owns_the_registration() -> None:
    """The registered owner's stop terminates and cleans exactly once.

    Given: The spawner registry maps the name to this exact info,
    When: ``stop`` runs twice,
    Then: terminate/cleanup fire once; the second call is a no-op.
    """
    spawner = SimpleNamespace(processes={}, terminate=MagicMock(), cleanup=MagicMock())
    info = _make_instance_info(spawner)
    spawner.processes["x"] = info
    await info.stop()
    await info.stop()
    spawner.terminate.assert_called_once_with("x")
    spawner.cleanup.assert_called_once_with("x")


@pytest.mark.asyncio
async def test_instance_stop_proceeds_when_registry_entry_absent() -> None:
    """An already-cleaned registration still allows the harmless stop.

    Given: The spawner registry has no entry for the name,
    When: ``stop`` runs,
    Then: terminate/cleanup are called (both are no-ops for an unknown
        name in the real spawner).
    """
    spawner = SimpleNamespace(processes={}, terminate=MagicMock(), cleanup=MagicMock())
    info = _make_instance_info(spawner)
    await info.stop()
    spawner.terminate.assert_called_once_with("x")
    spawner.cleanup.assert_called_once_with("x")


@pytest.mark.asyncio
async def test_reap_handles_task_only_predecessor() -> None:
    """A live task without an instance object is reaped cleanly.

    Given: Only ``process_tasks`` holds a live predecessor (no
        ``started_processes`` entry),
    When: ``_reap_superseded_instance`` runs,
    Then: The task is cancelled, its run finalized, and the slot cleared.
    """
    factory = _make_factory()
    lone: asyncio.Task[None] = asyncio.create_task(asyncio.sleep(60))
    await asyncio.sleep(0)
    factory.process_tasks["t"] = cast(asyncio.Task[object], lone)
    factory.active_runs["t"] = "run-T"
    await factory._reap_superseded_instance("t")
    assert lone.cancelled()
    assert "t" not in factory.process_tasks
    assert "run-T" in factory._finalized_run_ids
    await asyncio.sleep(0.05)


@pytest.mark.asyncio
async def test_reap_tolerates_completion_racing_the_instance_stop() -> None:
    """A completion popping the task slot mid-reap does not double-pop.

    Given: A DONE predecessor task still tracked plus an instance whose
        ``stop`` simulates the completion callback clearing the slot,
    When: ``_reap_superseded_instance`` runs,
    Then: The reap finishes without touching the slot again and clears
        the instance tracking.
    """
    factory = _make_factory()
    done_task = await _finished_task()
    factory.process_tasks["r2"] = cast(asyncio.Task[object], done_task)

    async def _stop_and_clear_slot() -> None:
        """Simulate the done-callback popping the task slot mid-stop."""
        factory.process_tasks.pop("r2", None)

    factory.started_processes["r2"] = SimpleNamespace(stop=_stop_and_clear_slot)
    await factory._reap_superseded_instance("r2")
    assert "r2" not in factory.process_tasks
    assert "r2" not in factory.started_processes


@pytest.mark.asyncio
async def test_cleanup_task_tracking_returns_early_on_foreign_task() -> None:
    """Cleanup with a foreign stored task must not pop the successor.

    Given: ``process_tasks`` holds a successor task,
    When: ``_cleanup_task_tracking`` runs for a different task,
    Then: Every tracking entry survives (defense in depth behind the
        superseded guard).
    """
    factory = _make_factory()
    successor: asyncio.Task[None] = asyncio.create_task(asyncio.sleep(60))
    old = await _finished_task()
    await asyncio.sleep(0)
    factory.process_tasks["f"] = cast(asyncio.Task[object], successor)
    factory.started_processes["f"] = object()
    factory.process_lifecycles["f"] = ProcessLifecycleEnum.LONG_RUNNING
    factory.process_roles["f"] = ProcessRoleEnum.CORE
    factory._cleanup_task_tracking("f", old)
    assert factory.process_tasks.get("f") is successor
    assert "f" in factory.started_processes
    assert "f" in factory.process_lifecycles
    assert "f" in factory.process_roles
    successor.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await successor


@pytest.mark.asyncio
async def test_superseded_generator_exit_skips_even_own_run_finalize() -> None:
    """A superseded GeneratorExit completion finalizes nothing.

    Given: A superseded predecessor task that raised ``GeneratorExit``
        (the should-not-finalize family),
    When: Its completion handler runs,
    Then: Neither the by-name nor the per-run finalizer is invoked.
    """
    factory = _make_factory()

    async def _gen_exit() -> None:
        raise GeneratorExit()

    old = asyncio.create_task(_gen_exit())
    with contextlib.suppress(GeneratorExit):
        await old
    successor: asyncio.Task[None] = asyncio.create_task(asyncio.sleep(60))
    await asyncio.sleep(0)
    factory.process_tasks["g"] = cast(asyncio.Task[object], successor)
    finalize_by_name = AsyncMock()
    finalize_superseded = AsyncMock()
    with (
        mock.patch.object(factory, "_finalize_process_run", finalize_by_name),
        mock.patch.object(factory, "_finalize_superseded_run", finalize_superseded),
    ):
        await factory._handle_task_completion("g", old, "run-old")
    finalize_by_name.assert_not_awaited()
    finalize_superseded.assert_not_awaited()
    assert factory.process_tasks.get("g") is successor
    successor.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await successor


@pytest.mark.asyncio
async def test_current_strategy_task_completion_emits_strategy_list() -> None:
    """An owned STRATEGY task completion refreshes the strategy list.

    Given: A completed strategy task that still owns its tracking slot,
    When: Its completion handler runs the current (non-superseded) path,
    Then: The strategy-list snapshot emit fires after cleanup.
    """
    factory = _make_factory()
    task = await _finished_task()
    factory.process_tasks["st"] = cast(asyncio.Task[object], task)
    factory.started_processes["st"] = object()
    factory.process_lifecycles["st"] = ProcessLifecycleEnum.LONG_RUNNING
    factory.process_roles["st"] = ProcessRoleEnum.STRATEGY
    strategy_emit = AsyncMock()
    with (
        mock.patch.object(factory, "_finalize_process_run", AsyncMock()),
        mock.patch.object(factory, "_maybe_schedule_restart", AsyncMock()),
        mock.patch.object(factory, "_emit_strategy_list_snapshot", strategy_emit),
    ):
        await factory._handle_task_completion("st", task, "run-st")
    strategy_emit.assert_awaited_once()
    assert "st" not in factory.process_tasks


@pytest.mark.asyncio
async def test_current_completion_logs_unexpected_handler_error() -> None:
    """An exception inside the owned completion path is logged, not raised.

    Given: A current-path completion whose restart decision raises,
    When: ``_handle_task_completion`` runs,
    Then: The handler swallows and logs the error instead of propagating
        (the raise inside ``finally`` skips the tracking cleanup, so the
        slot deliberately stays for a later stop to reap).
    """
    factory = _make_factory()
    task = await _finished_task()
    factory.process_tasks["x"] = cast(asyncio.Task[object], task)
    factory.started_processes["x"] = object()
    factory.process_lifecycles["x"] = ProcessLifecycleEnum.LONG_RUNNING
    factory.process_roles["x"] = ProcessRoleEnum.CORE
    with (
        mock.patch.object(factory, "_finalize_process_run", AsyncMock()),
        mock.patch.object(
            factory, "_maybe_schedule_restart", AsyncMock(side_effect=RuntimeError("boom"))
        ),
    ):
        await factory._handle_task_completion("x", task, "run-x")
    assert factory.process_tasks.get("x") is task


@pytest.mark.asyncio
async def test_try_chain_result_refuses_when_active_run_belongs_to_successor() -> None:
    """Run identity blocks chaining even while the old task owns the slot.

    Given: A done predecessor still holding ``process_tasks[name]`` while
        ``active_runs[name]`` already carries the successor's run id,
    When: The predecessor's chained task and coroutine results arrive,
    Then: Both are refused and cancelled/closed; nothing is re-tracked.
    """
    factory = _make_factory()
    old = await _finished_task()
    factory.process_tasks["cw"] = cast(asyncio.Task[object], old)
    factory.active_runs["cw"] = "run-B"
    stale_inner: asyncio.Task[None] = asyncio.create_task(asyncio.sleep(60))
    await asyncio.sleep(0)
    assert factory._try_chain_result("cw", stale_inner, old, "run-A") is False
    await asyncio.sleep(0)
    assert stale_inner.cancelled()
    stale_coro = asyncio.sleep(60)
    assert factory._try_chain_result("cw", stale_coro, old, None) is False
    assert factory.process_tasks.get("cw") is old


@pytest.mark.asyncio
async def test_reap_detaches_done_tracked_slot_without_instance() -> None:
    """A done-but-tracked slot is detached even with no instance present.

    Given: Only a DONE task occupies ``process_tasks[name]`` (its pending
        done-callback could otherwise chain into the successor's window),
    When: ``_reap_superseded_instance`` runs,
    Then: The slot is cleared, nothing is cancelled, and the dangling run
        row is finalized.
    """
    factory = _make_factory()
    done_task = await _finished_task()
    factory.process_tasks["dd"] = cast(asyncio.Task[object], done_task)
    factory.active_runs["dd"] = "run-D"
    await factory._reap_superseded_instance("dd")
    assert "dd" not in factory.process_tasks
    assert "dd" not in factory.active_runs
    assert "run-D" in factory._finalized_run_ids


@pytest.mark.asyncio
async def test_reap_clears_done_but_tracked_task_alongside_instance() -> None:
    """A done-but-still-tracked task is cleared by the tail pops.

    Given: A DONE predecessor task still tracked plus a healthy instance,
    When: ``_reap_superseded_instance`` runs,
    Then: Both slots are cleared without cancelling anything.
    """
    factory = _make_factory()
    done_task = await _finished_task()
    factory.process_tasks["dt"] = cast(asyncio.Task[object], done_task)
    factory.started_processes["dt"] = SimpleNamespace(stop=AsyncMock())
    await factory._reap_superseded_instance("dt")
    assert "dt" not in factory.process_tasks
    assert "dt" not in factory.started_processes


@pytest.mark.asyncio
async def test_maybe_schedule_restart_drops_stale_decision_for_live_successor() -> None:
    """A stale death decision is dropped when a successor owns the name.

    Given: desired-RUNNING plus a restartable config, and a LIVE successor
        task (then instance) tracked under the name,
    When: ``_maybe_schedule_restart`` runs on behalf of the dead
        predecessor lineage,
    Then: No delayed restart is scheduled and no watchdog state is
        touched, while the same call passing the successor identities
        does schedule one.
    """
    factory = _make_factory()
    config = _make_config("n")
    factory._desired_state["n"] = _DesiredState.RUNNING
    factory._restart_configs["n"] = config
    old_task = await _cancelled_task()
    successor: asyncio.Task[None] = asyncio.create_task(asyncio.sleep(60))
    await asyncio.sleep(0)
    factory.process_tasks["n"] = cast(asyncio.Task[object], successor)
    await factory._maybe_schedule_restart("n", ProcessRunStatusEnum.FAILED, completed_task=old_task)
    assert "n" not in factory._restart_tasks
    factory.process_tasks.pop("n")
    successor_instance = object()
    factory.started_processes["n"] = successor_instance
    await factory._maybe_schedule_restart(
        "n", ProcessRunStatusEnum.FAILED, completed_task=old_task, completed_instance=None
    )
    assert "n" not in factory._restart_tasks
    await factory._maybe_schedule_restart(
        "n",
        ProcessRunStatusEnum.FAILED,
        completed_task=None,
        completed_instance=successor_instance,
    )
    assert "n" in factory._restart_tasks
    pending = factory._restart_tasks.pop("n")
    pending.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await pending
    successor.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await successor


@pytest.mark.asyncio
async def test_done_tracked_task_callback_in_successor_record_window_is_superseded() -> None:
    """Run identity outranks slot identity in supersession detection.

    Given: A done predecessor task STILL holding ``process_tasks[name]``
        while ``active_runs[name]`` already carries the successor's run
        id (the window between the successor's run-record insert and its
        task-slot overwrite),
    When: The predecessor's completion handler runs,
    Then: It is classified superseded — the successor's fresh run row is
        not finalized by name and the slot state is untouched.
    """
    factory = _make_factory()
    old_task = await _finished_task()
    factory.process_tasks["w2"] = cast(asyncio.Task[object], old_task)
    factory.active_runs["w2"] = "run-B"
    finalize_by_name = AsyncMock()
    finalize_superseded = AsyncMock()
    restart_mock = AsyncMock()
    with (
        mock.patch.object(factory, "_finalize_process_run", finalize_by_name),
        mock.patch.object(factory, "_finalize_superseded_run", finalize_superseded),
        mock.patch.object(factory, "_maybe_schedule_restart", restart_mock),
    ):
        await factory._handle_task_completion("w2", old_task, "run-A")
    finalize_by_name.assert_not_awaited()
    restart_mock.assert_not_awaited()
    finalize_superseded.assert_awaited_once()
    assert factory.active_runs.get("w2") == "run-B"
    assert factory.process_tasks.get("w2") is old_task


@pytest.mark.asyncio
async def test_record_failed_predecessor_callback_cannot_finalize_successor_run() -> None:
    """A lineage with no persisted run is superseded by any populated run.

    Given: A done predecessor task still in the slot whose own run record
        FAILED to persist (run id None), while ``active_runs[name]``
        already carries the successor's run id,
    When: The predecessor's completion handler runs,
    Then: It is classified superseded and the successor's row survives.
    """
    factory = _make_factory()
    old_task = await _finished_task()
    factory.process_tasks["w3"] = cast(asyncio.Task[object], old_task)
    factory.active_runs["w3"] = "run-B"
    finalize_by_name = AsyncMock()
    finalize_superseded = AsyncMock()
    with (
        mock.patch.object(factory, "_finalize_process_run", finalize_by_name),
        mock.patch.object(factory, "_finalize_superseded_run", finalize_superseded),
        mock.patch.object(factory, "_maybe_schedule_restart", AsyncMock()),
    ):
        await factory._handle_task_completion("w3", old_task, None)
    finalize_by_name.assert_not_awaited()
    assert factory.active_runs.get("w3") == "run-B"


@pytest.mark.asyncio
async def test_stale_generation_cannot_tombstone_failed_successor_config() -> None:
    """A reaped lineage's late completion cannot outlive a newer launch.

    Given: desired-RUNNING with the (failed) successor's ON_FAILURE
        config armed, NO live tracking (the successor start failed
        before installing any), and a watchdog call carrying the
        predecessor's OLD launch generation,
    When: ``_maybe_schedule_restart`` runs,
    Then: The decision is dropped — no terminal-no-restart tombstone, no
        watchdog-state clear — while the CURRENT generation still
        proceeds normally.
    """
    factory = _make_factory()
    config = _make_config("fg")
    factory._desired_state["fg"] = _DesiredState.RUNNING
    factory._restart_configs["fg"] = config
    factory._launch_generation["fg"] = 2
    await factory._maybe_schedule_restart("fg", ProcessRunStatusEnum.CANCELLED, launch_generation=1)
    assert "fg" not in factory._terminal_no_restart_generation
    assert factory._desired_state.get("fg") is _DesiredState.RUNNING
    await factory._maybe_schedule_restart("fg", ProcessRunStatusEnum.CANCELLED, launch_generation=2)
    assert "fg" in factory._terminal_no_restart_generation


@pytest.mark.asyncio
async def test_launch_generation_increments_per_start_and_stamps_lineage() -> None:
    """Every start attempt bumps the per-name generation and stamps it.

    Given: Two consecutive starts of the same name,
    When: Each start registers its completion,
    Then: The per-name counter advances so the first lineage's
        generation is stale for the second.
    """
    factory = _make_factory()
    factory._create_process_run_record = AsyncMock(side_effect=["run-1", "run-2"])
    factory.import_class = lambda path, name=None, template=None: _LongRunningProcess
    config = _make_config("lg")
    await factory.start_process(config)
    assert factory._launch_generation["lg"] == 1
    await factory.stop_process_by_name("lg")
    await factory.start_process(config)
    assert factory._launch_generation["lg"] == 2
    await factory.stop_process_by_name("lg")
    await asyncio.sleep(0.05)


@pytest.mark.asyncio
async def test_stale_generation_skips_cleanup_sparing_native_successor() -> None:
    """A generation gone stale mid-finalize cannot evict a native successor.

    Given: A completion that passed the entry guard (nothing tracked,
        empty active runs) whose awaited finalize lets a PROCESS-mode
        successor register (bumping the launch generation) — a successor
        with NO task slot,
    When: The handler's finally block runs,
    Then: The tracking cleanup is skipped and the successor's
        ``started_processes`` entry survives.
    """
    factory = _make_factory()
    old_task = await _finished_task()
    factory._launch_generation["nv"] = 1
    successor_instance = object()

    async def _successor_lands_mid_finalize(
        name: str,
        status: ProcessRunStatusEnum,
        result: object = None,
        error: str | None = None,
        exit_code: int | None = None,
    ) -> None:
        """Simulate a native successor start landing inside the await."""
        del name, status, result, error, exit_code
        factory._launch_generation["nv"] = 2
        factory.started_processes["nv"] = successor_instance

    with (
        mock.patch.object(factory, "_finalize_process_run", _successor_lands_mid_finalize),
        mock.patch.object(factory, "_maybe_schedule_restart", AsyncMock()),
    ):
        await factory._handle_task_completion("nv", old_task, None, 1)
    assert factory.started_processes.get("nv") is successor_instance


@pytest.mark.asyncio
async def test_finalize_process_run_skips_already_finalized_id() -> None:
    """The by-name finalizer no-ops on a row another path already closed.

    Given: ``active_runs`` points at a run id already in the finalized
        set (a superseded finalize won the race),
    When: ``_finalize_process_run`` runs,
    Then: The slot is cleared but no second DB update or event fires.
    """
    factory = _make_factory()
    factory.active_runs["p"] = "run-9"
    factory._mark_run_finalized("run-9")
    await factory._finalize_process_run("p", ProcessRunStatusEnum.CANCELLED)
    assert "p" not in factory.active_runs
    recorder = cast(SimpleNamespace, factory._run_recorder)
    recorder.update_run_record.assert_not_awaited()


@pytest.mark.asyncio
async def test_finalizers_unmark_run_id_when_update_fails() -> None:
    """A failed durable update releases the finalized-id claim.

    Given: A run recorder whose update raises,
    When: Either finalizer runs,
    Then: The exception propagates and the id leaves the finalized set,
        so a later retry is not suppressed.
    """
    factory = _make_factory()
    recorder = cast(SimpleNamespace, factory._run_recorder)
    recorder.update_run_record.side_effect = RuntimeError("db down")
    factory.active_runs["p"] = "run-a"
    with pytest.raises(RuntimeError, match="db down"):
        await factory._finalize_process_run("p", ProcessRunStatusEnum.CANCELLED)
    assert "run-a" not in factory._finalized_run_ids
    with pytest.raises(RuntimeError, match="db down"):
        await factory._finalize_superseded_run("p", "run-b", ProcessRunStatusEnum.CANCELLED)
    assert "run-b" not in factory._finalized_run_ids


@pytest.mark.asyncio
async def test_rapid_bounce_keeps_exactly_one_reachable_instance() -> None:
    """End-to-end bounce regression for the 2026-07-08 zombie incident.

    Given: A real start → stop → start sequence through the launcher's
        own wiring (done-callbacks included),
    When: The predecessor's late completion callback fires after the
        successor started,
    Then: The successor's tracking and active run survive, and a final
        stop reaches the successor (SUCCESS, not NOT_RUNNING) leaving no
        live instance behind.
    """
    factory = _make_factory()
    factory._create_process_run_record = AsyncMock(side_effect=["run-A", "run-B"])
    factory.import_class = lambda path, name=None, template=None: _LongRunningProcess
    config = _make_config("e")
    await factory.start_process(config)
    task_a = factory.process_tasks["e"]
    await factory.stop_process_by_name("e")
    assert task_a.cancelled()
    await factory.start_process(config)
    task_b = factory.process_tasks["e"]
    assert task_b is not task_a
    await asyncio.sleep(0.05)
    assert factory.process_tasks.get("e") is task_b
    assert isinstance(factory.started_processes.get("e"), _LongRunningProcess)
    assert factory.active_runs.get("e") == "run-B"
    result = await factory.stop_process_by_name("e")
    assert result.status is StopProcessStatusEnum.SUCCESS
    assert "e" not in factory.started_processes
    assert "e" not in factory.process_tasks
    await asyncio.sleep(0.05)


class _FastFailingAsyncProcess:
    """Async process stub that raises immediately inside the startup grace window."""

    def __init__(self, **_kwargs: Any) -> None:
        """Accept validated process parameters like registered updater services."""

    async def start(self) -> None:
        """Fail fast before the launcher grace sleep finishes."""
        raise RuntimeError("no VPN route")


@dataclass(frozen=True, slots=True)
class _OverlapOutcome:
    """Captured DB updates, events, restart decisions, and ProcessRun rows for an overlap run."""

    update_calls: int
    failed_events: int
    restart_decisions: list[tuple[str, ProcessRunStatusEnum]]
    has_restart_task: bool
    active_run_cleared: bool
    rows: list[tuple[str, bool]]


@dataclass
class _OverlapSpyState:
    """Mutable barrier and capture handles shared across overlap test helpers."""

    run_events: list[ProcessRunStatusEnum]
    restart_decisions: list[tuple[str, ProcessRunStatusEnum]]
    first_entered: asyncio.Event
    release_update: asyncio.Event
    allow_completion: asyncio.Event
    update_calls: int = 0


def _install_overlap_spies(
    factory: ProcessLauncherService,
    overlap_order: str,
) -> _OverlapSpyState:
    """Attach controlled DB barrier and completion-delay hooks onto ``factory``."""
    state = _OverlapSpyState(
        run_events=[],
        restart_decisions=[],
        first_entered=asyncio.Event(),
        release_update=asyncio.Event(),
        allow_completion=asyncio.Event(),
    )
    real_restart = factory._maybe_schedule_restart
    real_update = factory._run_recorder.update_run_record
    real_handle_completion = factory._handle_task_completion

    async def _capture_event(**kwargs: Any) -> None:
        state.run_events.append(kwargs["status"])

    async def _spy_restart(name: str, run_status: ProcessRunStatusEnum, **kwargs: Any) -> None:
        state.restart_decisions.append((name, run_status))
        await real_restart(name, run_status, **kwargs)

    async def _barrier_update(public_id: str, status: ProcessRunStatusEnum, **kwargs: Any) -> bool:
        state.update_calls += 1
        state.first_entered.set()
        await state.release_update.wait()
        return await real_update(public_id, status, **kwargs)

    async def _delayed_completion(*args: Any, **kwargs: Any) -> None:
        await state.allow_completion.wait()
        await real_handle_completion(*args, **kwargs)

    cast(Any, factory)._emit_run_event = _capture_event
    cast(Any, factory)._maybe_schedule_restart = _spy_restart
    cast(Any, factory._run_recorder).update_run_record = _barrier_update
    if overlap_order == "start-failure-first":
        cast(Any, factory)._handle_task_completion = _delayed_completion
        state.release_update.set()
    return state


async def _run_fast_failing_overlap(
    db_url: str,
    config: ProcessConfigModel,
    overlap_order: str,
) -> _OverlapOutcome:
    """Run one fast-failing async start with controlled completion/start-failure overlap."""
    repository = get_repository(db_url)
    assert isinstance(repository, SQLAlchemyRepository)
    await repository.create_all()
    try:
        factory = ProcessLauncherService(settings=cast(AppSettings, _StubSettings(db_url=db_url)))
        factory.import_class = lambda path, name=None, template=None: _FastFailingAsyncProcess
        state = _install_overlap_spies(factory, overlap_order)
        factory._arm_desired_running(config.name)

        async def _release_after_grace() -> None:
            await state.first_entered.wait()
            await asyncio.sleep(0.15)
            state.release_update.set()

        releaser = (
            asyncio.create_task(_release_after_grace())
            if overlap_order == "completion-first-barrier"
            else None
        )
        with pytest.raises(RuntimeError, match="no VPN route"):
            await factory.start_process(config)
        if releaser is not None:
            await releaser
        state.allow_completion.set()
        await asyncio.sleep(0.05)
        restart_task = factory._restart_tasks.pop(config.name, None)
        if restart_task is not None:
            restart_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await restart_task
        async with repository.session() as session:
            db_rows = (
                await session.scalars(
                    select(ProcessRun)
                    .where(ProcessRun.process_name == config.name)
                    .order_by(ProcessRun.id)
                )
            ).all()
        return _OverlapOutcome(
            update_calls=state.update_calls,
            failed_events=state.run_events.count(ProcessRunStatusEnum.FAILED),
            restart_decisions=state.restart_decisions,
            has_restart_task=restart_task is not None,
            active_run_cleared=config.name not in factory.active_runs,
            rows=[(row.status, row.known_to == KNOWN_TO_MAX) for row in db_rows],
        )
    finally:
        await repository.engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "overlap_order",
    ["completion-first-barrier", "start-failure-first"],
)
async def test_fast_failing_async_one_shot_controlled_overlap_finalizes_once(
    tmp_path: Path,
    overlap_order: str,
) -> None:
    """Finalize a fast-failing async ONE_SHOT once across overlapping completion and start failure.

    Given: A real ProcessLauncherService and ProcessRunRecorder on an isolated
        SQLite database launching an async ONE_SHOT process that fails inside
        the startup grace window, with controlled overlap forcing either
        _handle_task_completion or _handle_start_failure to reach finalization
        first while the other overlaps,
    When: start_process executes and the task completion callback settles,
    Then: Exactly one terminal DB row, one FAILED run event, and one restart
        decision (no restart scheduled for ONE_SHOT) are recorded.
    """
    config = ProcessConfigModel(
        name="kraken_symbol_updater",
        enabled=True,
        mode=ProcessModeEnum.THREAD,
        class_path="tests.dummy.FastFailOneShot",
        method="start",
        parameters={},
        note=None,
        lifecycle=ProcessLifecycleEnum.ONE_SHOT,
        role=ProcessRoleEnum.TASK,
        tags=("maintenance",),
        parameters_schema=None,
    )
    outcome = await _run_fast_failing_overlap(
        f"sqlite+aiosqlite:///{tmp_path / f'one_shot_{overlap_order}.db'}",
        config,
        overlap_order,
    )
    assert outcome.update_calls == 1
    assert outcome.failed_events == 1
    assert outcome.restart_decisions == [("kraken_symbol_updater", ProcessRunStatusEnum.FAILED)]
    assert outcome.has_restart_task is False
    assert outcome.active_run_cleared is True
    assert outcome.rows == [
        (ProcessRunStatusEnum.RUNNING.value, False),
        (ProcessRunStatusEnum.FAILED.value, True),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "overlap_order",
    ["completion-first-barrier", "start-failure-first"],
)
async def test_fast_failing_async_long_running_overlap_schedules_one_restart(
    tmp_path: Path,
    overlap_order: str,
) -> None:
    """Finalize a fast-failing async LONG_RUNNING process once and schedule one restart.

    Given: A real ProcessLauncherService launching a LONG_RUNNING ON_FAILURE
        async task that fails inside the grace window with controlled overlap
        in either completion-first or start-failure-first order,
    When: Both completion and start-failure unwind,
    Then: Exactly one terminal row, one FAILED event, and one scheduled restart
        decision occur.
    """
    config = ProcessConfigModel(
        name="executor_paper_wtest",
        enabled=True,
        mode=ProcessModeEnum.THREAD,
        class_path="tests.dummy.FastFailExec",
        method="start",
        parameters={},
        note=None,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.CORE,
        tags=(),
        parameters_schema=None,
        restart_policy=ProcessRestartPolicyEnum.ON_FAILURE,
    )
    outcome = await _run_fast_failing_overlap(
        f"sqlite+aiosqlite:///{tmp_path / f'long_running_{overlap_order}.db'}",
        config,
        overlap_order,
    )
    assert outcome.update_calls == 1
    assert outcome.failed_events == 1
    assert outcome.restart_decisions == [("executor_paper_wtest", ProcessRunStatusEnum.FAILED)]
    assert outcome.has_restart_task is True
    assert outcome.active_run_cleared is True
    assert outcome.rows == [
        (ProcessRunStatusEnum.RUNNING.value, False),
        (ProcessRunStatusEnum.FAILED.value, True),
    ]


@pytest.mark.asyncio
async def test_stale_start_failure_and_cancelled_start_leave_superseding_run_untouched() -> None:
    """Keep superseding tracking and active runs intact when stale start cleanup runs.

    Given: A process name now owned by launch generation 2 (run-2, live task,
        live instance, active_run_started_at),
    When: Stale generation 1 calls _handle_start_failure and
        _cleanup_cancelled_start (with both a known run ID and None), and a
        current-generation cancel cleans up its own known run ID,
    Then: Generation 2 tracking and run-2 stay completely untouched while the
        stale/cancelled run IDs finalize cleanly once each.
    """
    factory = _make_factory()
    recorder = cast(SimpleNamespace, factory._run_recorder)
    live_task: asyncio.Task[None] = asyncio.create_task(asyncio.sleep(60))
    await asyncio.sleep(0)
    try:
        live_instance = _LongRunningProcess()
        started_at = datetime(2026, 12, 16, 18, 0, tzinfo=UTC)
        factory._launch_generation["p"] = 2
        factory.active_runs["p"] = "run-2"
        factory.active_run_started_at["p"] = started_at
        factory.process_tasks["p"] = cast(asyncio.Task[object], live_task)
        factory.started_processes["p"] = live_instance
        factory.process_lifecycles["p"] = ProcessLifecycleEnum.LONG_RUNNING
        factory.process_roles["p"] = ProcessRoleEnum.CORE

        await factory._handle_start_failure(
            "p", "run-1", RuntimeError("stale boom"), launch_generation=1
        )
        await factory._cleanup_cancelled_start("p", "run-1", 1)
        await factory._cleanup_cancelled_start("p", None, 1)

        assert factory.active_runs["p"] == "run-2"
        assert factory.active_run_started_at["p"] == started_at
        assert factory.process_tasks["p"] is live_task
        assert factory.started_processes["p"] is live_instance
        assert factory.process_lifecycles["p"] is ProcessLifecycleEnum.LONG_RUNNING
        assert factory.process_roles["p"] is ProcessRoleEnum.CORE
        recorder.update_run_record.assert_awaited_once_with(
            "run-1", ProcessRunStatusEnum.FAILED, result=None, error="stale boom"
        )

        factory.active_runs["q"] = "run-q"
        factory._launch_generation["q"] = 1
        factory.process_lifecycles["q"] = ProcessLifecycleEnum.ONE_SHOT
        await factory._cleanup_cancelled_start("q", "run-q", 1)
        assert "q" not in factory.active_runs
        assert "q" not in factory.process_lifecycles
        assert "run-q" in factory._finalized_run_ids
    finally:
        live_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await live_task


@pytest.mark.asyncio
async def test_finalize_run_record_skips_event_when_db_update_returns_false() -> None:
    """Suppress terminal event emission when the DB reports the run was already terminal.

    Given: A run recorder whose update_run_record returns False,
    When: _finalize_run_record executes for an unfinalized run ID,
    Then: No terminal run event is emitted.
    """
    factory = _make_factory()
    recorder = cast(SimpleNamespace, factory._run_recorder)
    recorder.update_run_record = AsyncMock(return_value=False)
    emit_mock = AsyncMock()
    cast(Any, factory)._emit_run_event = emit_mock
    factory.active_runs["p"] = "run-already-done"

    await factory._finalize_run_record(
        _RunFinalization(
            name="p",
            public_id="run-already-done",
            status=ProcessRunStatusEnum.FAILED,
            error="duplicate",
        )
    )

    assert "p" not in factory.active_runs
    emit_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_handle_process_completion_with_run_public_id_uses_exact_run_id() -> None:
    """Finalize native completion by captured run_public_id without touching a newer active run.

    Given: A native ProcessInstanceInfo with run_public_id='run-native-1' whose
        process exited with code 0,
    When: _handle_process_completion runs,
    Then: It finalizes 'run-native-1' through the exact run-ID finalizer.
    """
    factory = _make_factory()
    spawner_mock = mock.create_autospec(ProcessSpawnerService, instance=True)
    factory.spawner = cast(ProcessSpawnerService, spawner_mock)
    proc_info = ProcessInstanceInfo(
        name="native_job",
        pid=999,
        started_at=datetime.now(UTC),
        config={},
        process=cast(subprocess.Popen[bytes], SimpleNamespace(returncode=0)),
        run_public_id="run-native-1",
        launch_generation=1,
    )
    factory.started_processes["native_job"] = proc_info
    factory.process_lifecycles["native_job"] = ProcessLifecycleEnum.ONE_SHOT
    factory.active_runs["native_job"] = "run-native-1"

    await factory._handle_process_completion("native_job", proc_info)

    recorder = cast(SimpleNamespace, factory._run_recorder)
    recorder.update_run_record.assert_awaited_once_with(
        "run-native-1", ProcessRunStatusEnum.SUCCEEDED, result=None, error=None
    )
    assert "native_job" not in factory.active_runs


def _make_fast_fail_one_shot_config(
    class_path: str = "tests.dummy.FastFailOneShot",
) -> ProcessConfigModel:
    """Return a standard ONE_SHOT config for fast-failing async startup tests."""
    return ProcessConfigModel(
        name="kraken_symbol_updater",
        enabled=True,
        mode=ProcessModeEnum.THREAD,
        class_path=class_path,
        method="start",
        parameters={},
        note=None,
        lifecycle=ProcessLifecycleEnum.ONE_SHOT,
        role=ProcessRoleEnum.TASK,
        tags=("maintenance",),
        parameters_schema=None,
    )


async def _wait_for_second_finalizer(
    factory: ProcessLauncherService,
    public_id: str,
) -> None:
    """Wait until a second finalizer is queued behind the active per-run lock."""
    for _ in range(100):
        if factory._run_finalization_waiters.get(public_id, 0) >= 2:
            return
        await asyncio.sleep(0.01)
    raise AssertionError(f"Second finalizer never queued for {public_id}")


def _install_transient_first_write_hook(
    factory: ProcessLauncherService,
    *,
    on_first_entry: asyncio.Event | None = None,
) -> list[int]:
    """Fail the first update_run_record call once a second finalizer queues on the run lock."""
    attempts = [0]
    real_update = factory._run_recorder.update_run_record

    async def _flaky_update(public_id: str, status: ProcessRunStatusEnum, **kwargs: Any) -> bool:
        attempts[0] += 1
        if attempts[0] == 1:
            if on_first_entry is not None:
                on_first_entry.set()
            await _wait_for_second_finalizer(factory, public_id)
            raise RuntimeError("transient db error")
        return await real_update(public_id, status, **kwargs)

    cast(Any, factory._run_recorder).update_run_record = _flaky_update
    return attempts


@pytest.mark.asyncio
@pytest.mark.parametrize("first_writer", ["completion-first", "start-failure-first"])
async def test_transient_first_write_failure_recovers_via_waiting_finalizer(
    tmp_path: Path,
    first_writer: str,
) -> None:
    """Recover exact-run persistence when the first finalizer fails before commit while another waits.

    Given: A real ProcessLauncherService and ProcessRunRecorder launching a fast-failing
        async ONE_SHOT process where the first terminal writer fails transiently before
        commit while the overlapping finalizer is queued on the per-run lock,
    When: Both handlers unwind and the database recovers for the waiting finalizer,
    Then: Exactly one terminal FAILED revision, one FAILED event, and one restart
        decision are recorded, and no finalization lock entries leak.
    """
    db_url = f"sqlite+aiosqlite:///{tmp_path / f'transient_{first_writer}.db'}"
    repository = get_repository(db_url)
    assert isinstance(repository, SQLAlchemyRepository)
    await repository.create_all()
    try:
        factory = ProcessLauncherService(settings=cast(AppSettings, _StubSettings(db_url=db_url)))
        factory.import_class = lambda path, name=None, template=None: _FastFailingAsyncProcess
        run_events: list[ProcessRunStatusEnum] = []
        restart_decisions: list[tuple[str, ProcessRunStatusEnum]] = []
        real_restart = factory._maybe_schedule_restart
        real_completion = factory._handle_task_completion
        allow_completion = asyncio.Event()

        async def _capture_event(**kwargs: Any) -> None:
            run_events.append(kwargs["status"])

        async def _spy_restart(name: str, status: ProcessRunStatusEnum, **kwargs: Any) -> None:
            restart_decisions.append((name, status))
            await real_restart(name, status, **kwargs)

        async def _delayed_completion(*args: Any, **kwargs: Any) -> None:
            await allow_completion.wait()
            await real_completion(*args, **kwargs)

        cast(Any, factory)._emit_run_event = _capture_event
        cast(Any, factory)._maybe_schedule_restart = _spy_restart
        attempts = _install_transient_first_write_hook(factory, on_first_entry=allow_completion)
        if first_writer == "start-failure-first":
            cast(Any, factory)._handle_task_completion = _delayed_completion

        config = _make_fast_fail_one_shot_config()
        factory._arm_desired_running(config.name)
        expected_error = "no VPN route" if first_writer == "completion-first" else "transient db"
        with pytest.raises(RuntimeError, match=expected_error):
            await factory.start_process(config)
        await asyncio.sleep(0.05)

        async with repository.session() as session:
            db_rows = (
                await session.scalars(
                    select(ProcessRun)
                    .where(ProcessRun.process_name == config.name)
                    .order_by(ProcessRun.id)
                )
            ).all()
        assert attempts == [2]
        assert run_events.count(ProcessRunStatusEnum.FAILED) == 1
        assert restart_decisions == [("kraken_symbol_updater", ProcessRunStatusEnum.FAILED)]
        assert config.name not in factory.active_runs
        assert not factory._run_finalization_locks
        assert not factory._run_finalization_waiters
        assert [(row.status, row.known_to == KNOWN_TO_MAX) for row in db_rows] == [
            (ProcessRunStatusEnum.RUNNING.value, False),
            (ProcessRunStatusEnum.FAILED.value, True),
        ]
    finally:
        await repository.engine.dispose()


@pytest.mark.asyncio
async def test_transient_first_write_retry_leaves_newer_superseding_run_untouched(
    tmp_path: Path,
) -> None:
    """Keep superseding run tracking untouched when an older run recovers after a failed write.

    Given: Run-1 whose first finalizer fails transiently while a second finalizer for run-1
        waits on the per-run lock and a newer generation (run-2) has already taken ownership
        of the process name,
    When: The first write raises and the waiting finalizer retries run-1,
    Then: Run-1 closes once with one FAILED event while run-2 tracking stays intact.
    """
    db_url = f"sqlite+aiosqlite:///{tmp_path / 'transient_superseded.db'}"
    repository = get_repository(db_url)
    assert isinstance(repository, SQLAlchemyRepository)
    await repository.create_all()
    live_task: asyncio.Task[None] = asyncio.create_task(asyncio.sleep(60))
    await asyncio.sleep(0)
    try:
        factory = ProcessLauncherService(settings=cast(AppSettings, _StubSettings(db_url=db_url)))
        config = _make_fast_fail_one_shot_config()
        run_one = await factory._run_recorder.create_run_record(
            config, {"mode": "thread", "parameters": {}}
        )
        live_instance = _LongRunningProcess()
        started_at_two = datetime(2026, 12, 16, 18, 50, tzinfo=UTC)
        factory._launch_generation[config.name] = 2
        factory.active_runs[config.name] = "run-2"
        factory.active_run_started_at[config.name] = started_at_two
        factory.process_tasks[config.name] = cast(asyncio.Task[object], live_task)
        factory.started_processes[config.name] = live_instance
        factory.process_lifecycles[config.name] = ProcessLifecycleEnum.LONG_RUNNING
        factory.process_roles[config.name] = ProcessRoleEnum.CORE

        run_events: list[tuple[str, ProcessRunStatusEnum]] = []

        async def _capture_event(**kwargs: Any) -> None:
            run_events.append((kwargs["run_id"], kwargs["status"]))

        cast(Any, factory)._emit_run_event = _capture_event
        attempts = _install_transient_first_write_hook(factory)

        first_task = asyncio.create_task(
            factory._finalize_run_record(
                _RunFinalization(
                    name=config.name,
                    public_id=run_one,
                    status=ProcessRunStatusEnum.FAILED,
                    error="first boom",
                )
            )
        )
        second_task = asyncio.create_task(
            factory._handle_start_failure(
                config.name,
                run_one,
                RuntimeError("retry boom"),
                launch_generation=1,
            )
        )
        with pytest.raises(RuntimeError, match="transient db error"):
            await first_task
        await second_task

        assert attempts == [2]
        assert run_events == [(run_one, ProcessRunStatusEnum.FAILED)]
        assert factory.active_runs[config.name] == "run-2"
        assert factory.active_run_started_at[config.name] == started_at_two
        assert factory.process_tasks[config.name] is live_task
        assert factory.started_processes[config.name] is live_instance
        assert factory.process_lifecycles[config.name] is ProcessLifecycleEnum.LONG_RUNNING
        assert factory.process_roles[config.name] is ProcessRoleEnum.CORE
        assert not factory._run_finalization_locks
        assert not factory._run_finalization_waiters
    finally:
        live_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await live_task
        await repository.engine.dispose()


@pytest.mark.asyncio
async def test_start_process_retries_finalization_in_finally_when_start_failure_write_fails(
    tmp_path: Path,
) -> None:
    """Retry exact-run persistence in start_process finally if _handle_start_failure fails pre-commit.

    Given: A launch that fails before spawning any task whose first update_run_record call
        inside _handle_start_failure raises transiently before commit,
    When: start_process unwinds through finally without having set failure_handled,
    Then: _cleanup_cancelled_start retries with the original failure message, writes one
        FAILED revision and one FAILED event, and does not strand the run as RUNNING.
    """
    db_url = f"sqlite+aiosqlite:///{tmp_path / 'finally_retry.db'}"
    repository = get_repository(db_url)
    assert isinstance(repository, SQLAlchemyRepository)
    await repository.create_all()
    try:
        factory = ProcessLauncherService(settings=cast(AppSettings, _StubSettings(db_url=db_url)))

        def _broken_import(_path: str, _name: str | None = None, _tpl: str | None = None) -> type:
            raise RuntimeError("import boom")

        factory.import_class = _broken_import
        run_events: list[ProcessRunStatusEnum] = []
        real_update = factory._run_recorder.update_run_record
        attempts = 0

        async def _capture_event(**kwargs: Any) -> None:
            run_events.append(kwargs["status"])

        async def _fail_once(public_id: str, status: ProcessRunStatusEnum, **kwargs: Any) -> bool:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise RuntimeError("transient db blip")
            return await real_update(public_id, status, **kwargs)

        cast(Any, factory)._emit_run_event = _capture_event
        cast(Any, factory._run_recorder).update_run_record = _fail_once
        config = ProcessConfigModel(
            name="kraken_symbol_updater",
            enabled=True,
            mode=ProcessModeEnum.THREAD,
            class_path="tests.dummy.BrokenImport",
            method="start",
            parameters={},
            note=None,
            lifecycle=ProcessLifecycleEnum.ONE_SHOT,
            role=ProcessRoleEnum.TASK,
            tags=("maintenance",),
            parameters_schema=None,
        )
        with pytest.raises(RuntimeError, match="transient db blip"):
            await factory.start_process(config)

        async with repository.session() as session:
            db_rows = (
                await session.scalars(
                    select(ProcessRun)
                    .where(ProcessRun.process_name == config.name)
                    .order_by(ProcessRun.id)
                )
            ).all()
        assert attempts == 2
        assert run_events.count(ProcessRunStatusEnum.FAILED) == 1
        assert config.name not in factory.active_runs
        assert [(row.status, row.error, row.known_to == KNOWN_TO_MAX) for row in db_rows] == [
            (ProcessRunStatusEnum.RUNNING.value, None, False),
            (ProcessRunStatusEnum.FAILED.value, "import boom", True),
        ]
    finally:
        await repository.engine.dispose()


@pytest.mark.asyncio
async def test_sole_failed_terminal_write_cannot_be_adopted_by_cancelled_next_launch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Detach a failed run A's name slot so cancelled launch B never finalizes A.

    Given: Run A whose sole completion finalizer raises transiently before commit,
    When: Launch B starts and is cancelled before publishing its own run ID,
    Then: Launch B never writes FAILED/'start cancelled before spawn' to run A,
        run A remains unfinalized for any explicit exact-ID retry (with preserved
        started_at and bounded eviction), and an explicit exact-ID retry closes A once.
    """
    factory = _make_factory()
    recorder = cast(SimpleNamespace, factory._run_recorder)
    db_down = True
    recorded_updates: list[tuple[str, ProcessRunStatusEnum, str | None]] = []
    emitted_events: list[tuple[str, ProcessRunStatusEnum, datetime, str | None]] = []

    async def _update_stub(
        public_id: str,
        status: ProcessRunStatusEnum,
        *,
        result: Any = None,
        error: str | None = None,
    ) -> bool:
        if db_down:
            raise RuntimeError("db offline")
        recorded_updates.append((public_id, status, error))
        return True

    async def _capture_event(**kwargs: Any) -> None:
        emitted_events.append(
            (kwargs["run_id"], kwargs["status"], kwargs["started_at"], kwargs["error"])
        )

    recorder.update_run_record = _update_stub
    cast(Any, factory)._emit_run_event = _capture_event
    started_at_a = datetime(2026, 12, 16, 19, 0, tzinfo=UTC)
    factory._launch_generation["p"] = 1
    factory.active_runs["p"] = "run-A"
    factory.active_run_started_at["p"] = started_at_a
    factory._active_run_generation["p"] = 1
    failed_task_a: asyncio.Task[None] = asyncio.create_task(_failing_coro("A boom"))
    with contextlib.suppress(RuntimeError):
        await failed_task_a
    factory.process_tasks["p"] = cast(asyncio.Task[object], failed_task_a)
    factory.process_lifecycles["p"] = ProcessLifecycleEnum.ONE_SHOT

    await factory._handle_task_completion(
        "p", cast(asyncio.Task[object], failed_task_a), "run-A", 1
    )
    assert "p" not in factory.active_runs
    assert "run-A" not in factory._finalized_run_ids
    assert factory._detached_run_started_at["run-A"] == started_at_a

    cancel_gate = asyncio.Event()

    async def _block_before_record(_cfg: ProcessConfigModel) -> None:
        cancel_gate.set()
        await asyncio.Event().wait()

    cast(Any, factory)._check_live_config_before_spawn = _block_before_record
    launch_b = asyncio.create_task(factory.start_process(_make_config("p")))
    await cancel_gate.wait()
    launch_b.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await launch_b

    assert recorded_updates == []
    assert "run-A" not in factory._finalized_run_ids

    db_down = False
    await factory._finalize_run_record(
        _RunFinalization(
            name="p",
            public_id="run-A",
            status=ProcessRunStatusEnum.FAILED,
            error="A boom",
            clear_active_if_matching=False,
        )
    )
    assert recorded_updates == [("run-A", ProcessRunStatusEnum.FAILED, "A boom")]
    assert emitted_events == [("run-A", ProcessRunStatusEnum.FAILED, started_at_a, "A boom")]
    assert not factory._detached_run_started_at

    monkeypatch.setattr(launcher_module, "_FINALIZED_RUN_IDS_CAP", 2)
    for idx in range(4):
        factory._remember_detached_started_at(f"old-{idx}", started_at_a)
    assert list(factory._detached_run_started_at) == ["old-2", "old-3"]


async def _failing_coro(message: str) -> None:
    """Raise RuntimeError immediately for synthetic failed task fixtures."""
    raise RuntimeError(message)


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", [ProcessModeEnum.THREAD, ProcessModeEnum.PROCESS])
async def test_failed_record_creation_for_next_launch_never_adopts_previous_run_id(
    mode: ProcessModeEnum,
) -> None:
    """Prevent launch B from adopting run A's leftover ID when B's record creation fails.

    Given: A leftover generation-1 active run 'run-A' and a failing _create_process_run_record
        for launch B in either thread (async) or process (native) mode,
    When: Launch B runs start_process,
    Then: Launch B detaches 'run-A' (preserving its started_at), captures run_public_id=None
        for B's task or native child, and never mutates 'run-A'.
    """
    factory = _make_factory()
    started_at_a = datetime(2026, 12, 16, 19, 1, tzinfo=UTC)
    factory._launch_generation["p"] = 1
    factory.active_runs["p"] = "run-A"
    factory.active_run_started_at["p"] = started_at_a
    factory._active_run_generation["p"] = 1
    factory._launch_generation["q"] = 2
    factory.active_runs["q"] = "stale-q"
    factory._active_run_generation["q"] = 1
    assert factory._active_run_for_current_generation("q") is None

    factory._create_process_run_record = AsyncMock(side_effect=RuntimeError("db insert down"))
    captured_task_runs: list[str | None] = []
    real_register = factory._register_task_completion

    def _spy_register(
        name: str,
        task: asyncio.Task[Any],
        run_public_id: str | None = None,
        launch_generation: int | None = None,
    ) -> None:
        captured_task_runs.append(run_public_id)
        real_register(name, task, run_public_id, launch_generation)

    cast(Any, factory)._register_task_completion = _spy_register
    factory.import_class = lambda path, name=None, template=None: _LongRunningProcess
    spawner_mock = mock.create_autospec(ProcessSpawnerService, instance=True)
    proc_info = ProcessInstanceInfo(
        name="p",
        pid=1234,
        started_at=datetime.now(UTC),
        config={},
        process=cast(subprocess.Popen[bytes], SimpleNamespace(returncode=None)),
    )
    spawner_mock.spawn.return_value = proc_info
    factory.spawner = cast(ProcessSpawnerService, spawner_mock)

    config = ProcessConfigModel(
        name="p",
        enabled=True,
        mode=mode,
        class_path="tests.dummy.Long",
        method="start",
        parameters={},
        note=None,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.CORE,
        tags=(),
        parameters_schema=None,
    )
    await factory.start_process(config)

    assert factory._detached_run_started_at["run-A"] == started_at_a
    assert "p" not in factory.active_runs
    if mode is ProcessModeEnum.THREAD:
        assert captured_task_runs == [None]
        task = factory.process_tasks.pop("p")
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
    else:
        assert proc_info.run_public_id is None
    recorder = cast(SimpleNamespace, factory._run_recorder)
    recorder.update_run_record.assert_not_awaited()


@pytest.mark.asyncio
async def test_same_generation_cancel_inside_try_create_run_record_still_finalizes_new_run() -> (
    None
):
    """Finalize a newly created same-generation run cancelled before returning to start_process.

    Given: A launch whose _try_create_run_record stores 'run-B' in active_runs for the current
        generation and is cancelled while emitting the RUNNING event before returning public_id,
    When: start_process unwinds through finally with local public_id=None,
    Then: _cleanup_cancelled_start still finalizes 'run-B' and clears active_runs.
    """
    factory = _make_factory()
    recorder = cast(SimpleNamespace, factory._run_recorder)
    factory._create_process_run_record = AsyncMock(return_value="run-B")
    emit_entered = asyncio.Event()

    async def _blocking_emit(**kwargs: Any) -> None:
        if kwargs["status"] is ProcessRunStatusEnum.RUNNING:
            emit_entered.set()
            await asyncio.Event().wait()

    cast(Any, factory)._emit_run_event = _blocking_emit
    task = asyncio.create_task(factory.start_process(_make_config("p")))
    await emit_entered.wait()
    assert factory.active_runs["p"] == "run-B"
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task

    assert "p" not in factory.active_runs
    assert "run-B" in factory._finalized_run_ids
    recorder.update_run_record.assert_awaited_once_with(
        "run-B",
        ProcessRunStatusEnum.FAILED,
        result=None,
        error="start cancelled before spawn",
    )


@pytest.mark.asyncio
async def test_reconcile_timeout_while_queued_behind_stalled_completion_advances_to_next_config(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ensure reconcile timeout does not block behind a stalled completion finalizer.

    Given: Process 'a' fails during startup after its completion callback already acquired
        the per-run finalization lock and stalled in update_run_record, followed by config 'b',
    When: reconcile_desired_state times out 'a' after 25 ms while the completion write stays stuck,
    Then: The cancelled startup unwinds immediately without re-entering the lock, config 'b'
        converges while 'a's completion write is still blocked, and releasing the writer closes
        'run-A' exactly once with its preserved started_at.
    """
    factory = _make_factory()
    monkeypatch.setattr(launcher_module, "_RECONCILE_ONE_TIMEOUT_S", 0.025)
    factory._run_finalization_timeout_s = 5.0
    factory._emit_summary_snapshot = AsyncMock()
    factory._emit_strategy_list_snapshot = AsyncMock()
    register_failure = AsyncMock()
    factory._register_reconcile_start_failure = register_failure

    run_counter = 0

    async def _create_run(config: ProcessConfigModel, _params: dict[str, Any] | None = None) -> str:
        nonlocal run_counter
        run_counter += 1
        return f"run-{config.name}-{run_counter}"

    writer_entered, writer_release = asyncio.Event(), asyncio.Event()
    update_calls: list[tuple[str, ProcessRunStatusEnum]] = []
    emitted: list[tuple[str, datetime]] = []

    async def _stalled_update(
        public_id: str,
        status: ProcessRunStatusEnum,
        *,
        result: dict[str, Any] | None = None,
        error: str | None = None,
    ) -> bool:
        del result, error
        update_calls.append((public_id, status))
        if public_id == "run-a-1":
            writer_entered.set()
            await writer_release.wait()
        return True

    async def _capture_emit(**kwargs: Any) -> None:
        if kwargs["status"] is not ProcessRunStatusEnum.RUNNING:
            emitted.append((kwargs["run_id"], kwargs["started_at"]))

    factory._create_process_run_record = _create_run
    factory._run_recorder = cast(
        ProcessRunRecorder, SimpleNamespace(update_run_record=_stalled_update)
    )
    cast(Any, factory)._emit_run_event = _capture_emit
    completion_tasks: list[asyncio.Task[None]] = []

    async def _start_in_process(config: ProcessConfigModel) -> None:
        if config.name == "a":
            completion_tasks.append(
                asyncio.create_task(
                    factory._finalize_run_record(
                        _RunFinalization(
                            name="a",
                            public_id="run-a-1",
                            status=ProcessRunStatusEnum.FAILED,
                            error="completion crash",
                        )
                    )
                )
            )
            await writer_entered.wait()
            raise RuntimeError("startup observed crash")
        factory.started_processes[config.name] = _LongRunningProcess()

    cast(Any, factory)._start_in_process = _start_in_process
    config_a, config_b = _make_config("a"), _make_config("b")
    factory.get_process_configs = AsyncMock(return_value=[config_a, config_b])

    await asyncio.wait_for(factory.reconcile_desired_state(), timeout=1.0)

    assert not writer_release.is_set()
    assert "b" in factory.started_processes and "a" not in factory.active_runs
    recorded_started_at = factory._detached_run_started_at["run-a-1"]
    register_failure.assert_awaited_once_with(config_a)

    writer_release.set()
    await completion_tasks[0]
    assert update_calls == [("run-a-1", ProcessRunStatusEnum.FAILED)]
    assert "run-a-1" in factory._finalized_run_ids and emitted == [("run-a-1", recorded_started_at)]


@pytest.mark.asyncio
async def test_finalize_run_record_timeout_detaches_and_releases_lock() -> None:
    """Timeout in _finalize_run_record detaches the slot and releases the per-ID lock.

    Given: A launcher with a short finalization timeout whose DB writer hangs on the first attempt,
    When: _finalize_run_record times out and then the DB recovers on a follow-up exact-ID call,
    Then: The first call raises TimeoutError, detaches active_runs while retaining started_at,
        releases the per-ID lock, and allows the follow-up write to commit cleanly.
    """
    factory = _make_factory()
    factory._run_finalization_timeout_s = 0.02
    started_at = datetime(2026, 12, 16, 19, 50, tzinfo=UTC)
    factory.active_runs["p"] = "run-timeout"
    factory.active_run_started_at["p"] = started_at
    factory._active_run_generation["p"] = 1
    factory._launch_generation["p"] = 1
    hang = True

    async def _maybe_hang(
        _public_id: str,
        _status: ProcessRunStatusEnum,
        *,
        result: dict[str, Any] | None = None,
        error: str | None = None,
    ) -> bool:
        del result, error
        if hang:
            await asyncio.Event().wait()
        return True

    factory._run_recorder = cast(
        ProcessRunRecorder,
        SimpleNamespace(update_run_record=_maybe_hang),
    )

    with pytest.raises(TimeoutError):
        await factory._finalize_run_record(
            _RunFinalization(
                name="p",
                public_id="run-timeout",
                status=ProcessRunStatusEnum.FAILED,
                error="boom",
            )
        )
    assert "p" not in factory.active_runs
    assert factory._detached_run_started_at["run-timeout"] == started_at
    assert not factory._is_finalization_in_progress("run-timeout")

    hang = False
    await factory._finalize_run_record(
        _RunFinalization(
            name="p",
            public_id="run-timeout",
            status=ProcessRunStatusEnum.FAILED,
            error="recovered",
        )
    )
    assert "run-timeout" in factory._finalized_run_ids


@pytest.mark.asyncio
async def test_cancelled_start_cleanup_bounds_hang_and_skips_active_lock() -> None:
    """Keep pre-spawn cancellation cleanup bounded on DB hangs and non-blocking on active locks.

    Given: A pre-spawn cancelled start facing either a hanging DB writer or another finalizer
        already holding the run's lock (for both owned and superseded active slots),
    When: start_process unwinds through finally and _cleanup_cancelled_start executes,
    Then: The hanging write times out cleanly so CancelledError propagates, and locked runs
        return immediately while detaching only the owned active slot.
    """
    factory = _make_factory()
    factory._run_finalization_timeout_s = 0.02
    started_at = datetime(2026, 12, 16, 19, 50, tzinfo=UTC)

    async def _always_hang(
        _public_id: str,
        _status: ProcessRunStatusEnum,
        *,
        result: dict[str, Any] | None = None,
        error: str | None = None,
    ) -> bool:
        del result, error
        await asyncio.Event().wait()
        return True

    factory._run_recorder = cast(
        ProcessRunRecorder,
        SimpleNamespace(update_run_record=_always_hang),
    )
    factory._create_process_run_record = AsyncMock(return_value="run-stall-cancel")
    emit_entered = asyncio.Event()

    async def _blocking_running_emit(**kwargs: Any) -> None:
        if kwargs["status"] is ProcessRunStatusEnum.RUNNING:
            emit_entered.set()
            await asyncio.Event().wait()

    cast(Any, factory)._emit_run_event = _blocking_running_emit
    task = asyncio.create_task(factory.start_process(_make_config("q")))
    await emit_entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=1.0)
    assert "q" not in factory.active_runs
    assert "run-stall-cancel" not in factory._finalized_run_ids

    locked_entered = asyncio.Event()
    locked_release = asyncio.Event()
    factory.active_runs["r"] = "run-locked-owned"
    factory.active_run_started_at["r"] = started_at
    factory._active_run_generation["r"] = 5
    factory._launch_generation["r"] = 5

    async def _hold_lock() -> None:
        async with factory._run_finalization_guard("run-locked-owned"):
            locked_entered.set()
            await locked_release.wait()

    holder = asyncio.create_task(_hold_lock())
    await locked_entered.wait()
    await asyncio.wait_for(
        factory._cleanup_cancelled_start("r", "run-locked-owned", 5, error="cancelled"),
        timeout=0.5,
    )
    assert "r" not in factory.active_runs
    assert factory._detached_run_started_at["run-locked-owned"] == started_at

    factory.active_runs["r"] = "run-newer"
    factory._active_run_generation["r"] = 6
    factory._launch_generation["r"] = 6
    await asyncio.wait_for(
        factory._cleanup_cancelled_start("r", "run-locked-owned", 5, error="cancelled"),
        timeout=0.5,
    )
    assert factory.active_runs["r"] == "run-newer"

    locked_release.set()
    await holder
