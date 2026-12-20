"""Cancellation of a launcher during its async child's startup grace period."""

import asyncio
from collections.abc import Awaitable
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from snapper.application.process_manager import launcher as launcher_module
from snapper.application.process_manager.launcher import ProcessLauncherService
from snapper.application.process_manager.models import ProcessConfigModel
from snapper.core.types import StopProcessStatusEnum


class _Child:
    """Expose entry, cancellation and release independently of the grace timer."""

    def __init__(self) -> None:
        self.entered = asyncio.Event()
        self.cancelling = asyncio.Event()
        self.release = asyncio.Event()
        self.released = asyncio.Event()
        self.resist = False

    async def run_with_cleanup(self) -> None:
        """Suspend in an asynchronous finally block until the test permits release."""
        self.entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            self.cancelling.set()
            await self.release.wait()
            self.released.set()

    async def run(self) -> None:
        """Wait for release, optionally deferring cancellation until then."""
        self.entered.set()
        while not self.release.is_set():
            try:
                await self.release.wait()
            except asyncio.CancelledError:
                self.cancelling.set()
                if not self.resist:
                    raise


class _Launch:
    """Run the real launcher with controlled grace, persistence and child execution."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.launcher = ProcessLauncherService(MagicMock())
        self.config = ProcessConfigModel(
            name="worker",
            enabled=True,
            mode="thread",
            class_path="tests.Child",
            method="run",
            parameters={},
        )
        self.child = _Child()
        self.create = AsyncMock(return_value="run-1")
        self.update = AsyncMock(return_value=True)
        self.allow_completion = asyncio.Event()
        self.allow_completion.set()
        self.completed = asyncio.Event()
        handle_completion = self.launcher._handle_task_completion

        async def hold_grace(seconds: float) -> None:
            if seconds:
                await asyncio.Event().wait()

        async def complete(
            name: str, task: asyncio.Task[object], run_id: str | None, generation: int | None
        ) -> None:
            await self.allow_completion.wait()
            await handle_completion(name, task, run_id, generation)
            self.completed.set()

        monkeypatch.setattr(asyncio, "sleep", hold_grace)
        monkeypatch.setattr(
            self.launcher, "import_class", MagicMock(return_value=lambda: self.child)
        )
        monkeypatch.setattr(self.launcher, "_create_process_run_record", self.create)
        monkeypatch.setattr(self.launcher, "_update_process_run_record", self.update)
        monkeypatch.setattr(self.launcher, "_emit_run_event", AsyncMock())
        monkeypatch.setattr(self.launcher, "_emit_summary_snapshot", AsyncMock())
        monkeypatch.setattr(self.launcher, "_handle_task_completion", complete)

    async def start(self) -> tuple[asyncio.Task[None], asyncio.Task[object]]:
        """Return the parent and child once the child is running."""
        parent = asyncio.create_task(self.launcher.start_process(self.config))
        await self.child.entered.wait()
        return parent, self.launcher.process_tasks[self.config.name]

    async def finish(self, task: asyncio.Task[object]) -> None:
        """Release the child and drain its real completion handler."""
        self.child.release.set()
        self.allow_completion.set()
        await asyncio.gather(task, return_exceptions=True)
        await self.completed.wait()


@pytest.mark.parametrize(
    ("persisted", "late_completion"), [(True, False), (True, True), (False, False)]
)
async def test_cancelled_start_joins_its_child(
    monkeypatch: pytest.MonkeyPatch, persisted: bool, late_completion: bool
) -> None:
    """Cancel the task even if recording a run failed.

    Given: The async method is running but startup is still in its grace period.
    When: The caller cancels startup while holding the per-name restart lock.
    Then: The child exits before cancellation propagates and a recorded run closes once
        regardless of which handler wins the race to finalize it.
    """
    launch = _Launch(monkeypatch)
    if not persisted:
        launch.create.side_effect = RuntimeError("persistence unavailable")
    if late_completion:
        launch.allow_completion.clear()
    launcher = launch.launcher
    async with launcher._restart_lock_for("worker"):
        parent, task = await launch.start()
        parent.cancel()
        with pytest.raises(asyncio.CancelledError):
            await parent
        joined = task.cancelled()
        detached = "worker" not in launcher.process_tasks
    await launch.finish(task)
    assert joined
    assert detached
    assert "worker" not in launcher.active_runs
    assert "worker" not in launcher.process_lifecycles
    assert launch.update.await_count == int(persisted)


@pytest.mark.parametrize("generation", [1, 2])
async def test_cancelled_start_preserves_successor(
    monkeypatch: pytest.MonkeyPatch, generation: int
) -> None:
    """Only the cancelled attempt's own child and run can be closed.

    Given: A different task and run own the name, with or without a generation change.
    When: The old parent is cancelled and its child completion runs.
    Then: The successor task and record remain untouched.
    """
    launch = _Launch(monkeypatch)
    launcher = launch.launcher
    parent, task = await launch.start()
    successor = asyncio.create_task(asyncio.Event().wait())
    launcher._launch_generation["worker"] = generation
    launcher._active_run_generation["worker"] = generation
    launcher.active_runs["worker"] = "run-2"
    launcher.process_tasks["worker"] = successor
    try:
        parent.cancel()
        with pytest.raises(asyncio.CancelledError):
            await parent
        assert task.cancelled()
        await launch.completed.wait()
        assert launcher.process_tasks["worker"] is successor
        assert not successor.cancelling()
        assert launcher.active_runs["worker"] == "run-2"
        launch.update.assert_awaited_once()
        assert launch.update.await_args is not None
        assert launch.update.await_args.args[0] == "run-1"
    finally:
        successor.cancel()
        await asyncio.gather(successor, return_exceptions=True)
        await launch.finish(task)


@pytest.mark.parametrize("cancel_again", [False, True])
async def test_stubborn_child_blocks_replacement(
    monkeypatch: pytest.MonkeyPatch, cancel_again: bool
) -> None:
    """A surviving child must remain reachable by the predecessor reaper.

    Given: The child defers cancellation until explicitly released.
    When: The bounded join expires or a second cancellation interrupts it.
    Then: The original task stays tracked and a successor cannot start over it.
    """
    launch = _Launch(monkeypatch)
    launcher = launch.launcher
    launch.child.resist = True
    parent, task = await launch.start()
    try:
        if not cancel_again:
            monkeypatch.setattr(launcher_module, "_REAP_PREDECESSOR_TIMEOUT_S", 0.0)
        parent.cancel()
        await launch.child.cancelling.wait()
        if cancel_again:
            assert not parent.done()
            parent.cancel()
        with pytest.raises(asyncio.CancelledError):
            await parent
        assert launcher.process_tasks["worker"] is task
        assert not task.done()
        assert launcher.active_runs["worker"] == "run-1"
        launch.update.assert_not_awaited()
        monkeypatch.setattr(launcher_module, "_REAP_PREDECESSOR_TIMEOUT_S", 0.0)
        with pytest.raises(RuntimeError, match="refusing to start a successor"):
            await launcher.start_process(launch.config)
        assert launcher.process_tasks["worker"] is task
        launch.create.assert_awaited_once()
    finally:
        await launch.finish(task)
    assert "worker" not in launcher.process_tasks
    assert "worker" not in launcher.active_runs
    launch.update.assert_awaited_once()


@pytest.mark.parametrize("as_task", [True, False], ids=["task", "coroutine"])
@pytest.mark.parametrize("phase", ["running", "pending-handoff", "superseded"])
async def test_cancelled_start_joins_its_continuation(
    monkeypatch: pytest.MonkeyPatch, as_task: bool, phase: str
) -> None:
    """Cancellation follows a returned task or coroutine across the handoff.

    Given: The start method returns a continuation during grace.
    When: Cancellation lands before or after tracking transfers, possibly after replacement.
    Then: The owned continuation exits before cancellation propagates and a successor survives.
    """
    launch = _Launch(monkeypatch)
    launcher = launch.launcher
    returned = asyncio.Event()
    handed_off = asyncio.Event()
    continuations: list[asyncio.Task[object]] = []
    try_chain = launcher._try_chain_result

    async def start_child() -> Awaitable[None]:
        returned.set()
        work = launch.child.run()
        return asyncio.create_task(work) if as_task else work

    def observe_chain(
        name: str, result: object, task: asyncio.Task[object], run_id: str | None
    ) -> bool:
        chained = try_chain(name, result, task, run_id)
        if chained:
            continuations.append(launcher.process_tasks[name])
            handed_off.set()
        return chained

    monkeypatch.setattr(launcher, "_try_chain_result", observe_chain)
    monkeypatch.setattr(
        launcher, "import_class", MagicMock(return_value=lambda: SimpleNamespace(run=start_child))
    )
    parent = asyncio.create_task(launcher.start_process(launch.config))
    await returned.wait()
    if phase != "pending-handoff":
        await handed_off.wait()
        await launch.child.entered.wait()
    successor = None
    if phase == "superseded":
        successor = asyncio.create_task(asyncio.Event().wait())
        launcher.process_tasks["worker"] = successor
        launcher.active_runs["worker"] = "run-2"
        launcher._launch_generation["worker"] = 2
        launcher._active_run_generation["worker"] = 2
    try:
        parent.cancel()
        with pytest.raises(asyncio.CancelledError):
            await parent
        assert handed_off.is_set()
        assert continuations[0].cancelled()
        await launch.completed.wait()
        if successor is not None:
            assert launcher.process_tasks["worker"] is successor
            assert not successor.cancelling()
            assert launcher.active_runs["worker"] == "run-2"
        else:
            assert "worker" not in launcher.process_tasks
        launch.update.assert_awaited_once()
    finally:
        launch.child.release.set()
        if successor is not None:
            successor.cancel()
            await asyncio.gather(successor, return_exceptions=True)
        await asyncio.gather(*continuations, return_exceptions=True)


async def test_cancelled_start_preserves_cancellation_on_write_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed cancellation write must not mask cancellation.

    Given: Child completion is delayed and the first terminal write fails.
    When: The caller cancels a spawned start during grace.
    Then: Cancellation propagates and the callback retries the original row.
    """
    launch = _Launch(monkeypatch)
    launch.allow_completion.clear()
    launch.update.side_effect = [RuntimeError("writer unavailable"), True]
    parent, task = await launch.start()
    try:
        parent.cancel()
        with pytest.raises(asyncio.CancelledError):
            await parent
        launch.update.assert_awaited_once()
    finally:
        await launch.finish(task)
    assert [call.args[0] for call in launch.update.await_args_list] == ["run-1", "run-1"]
    assert "run-1" in launch.launcher._finalized_run_ids


async def test_shutdown_cancels_restart_during_grace(monkeypatch: pytest.MonkeyPatch) -> None:
    """Shutdown tolerates a restart removing its own task from the watchdog registry.

    Given: A real delayed restart is in grace and a separate tracked task is live.
    When: Shutdown cancels the restart and its finally block removes the registry entry.
    Then: Shutdown also sweeps the remaining task and clears both registries.
    """
    launch = _Launch(monkeypatch)
    launcher = launch.launcher
    launcher._desired_state["worker"] = launcher_module._DesiredState.RUNNING
    launcher._restart_configs["worker"] = launch.config
    restart = asyncio.create_task(launcher._delayed_restart("worker", 0.0))
    launcher._restart_tasks["worker"] = restart
    await launch.child.entered.wait()
    child = launcher.process_tasks["worker"]
    other = asyncio.create_task(asyncio.Event().wait())
    launcher.process_tasks["other"] = other
    try:
        await launcher.stop_all_processes()
        assert restart.cancelled()
        assert child.cancelled()
        assert other.cancelled()
        assert not launcher._restart_tasks
        assert not launcher.process_tasks
    finally:
        other.cancel()
        await asyncio.gather(other, return_exceptions=True)
        await launch.finish(child)


async def test_successor_waits_for_interrupted_start_cleanup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An interrupted start retains the cleanup it already requested.

    Given: A child awaits resource release in its cancellation handler.
    When: The bounded startup join expires and a successor attempts to start.
    Then: The reaper refuses the start without interrupting the release a second time.
    """
    launch = _Launch(monkeypatch)
    monkeypatch.setattr(launch.child, "run", launch.child.run_with_cleanup)
    monkeypatch.setattr(launcher_module, "_REAP_PREDECESSOR_TIMEOUT_S", 0.0)
    parent, task = await launch.start()
    try:
        parent.cancel()
        with pytest.raises(asyncio.CancelledError):
            await parent
        await launch.child.cancelling.wait()
        with pytest.raises(RuntimeError, match="refusing to start a successor"):
            await launch.launcher._reap_superseded_instance("worker")
        assert launch.launcher.process_tasks["worker"] is task
        assert task.cancelling() == 1
        assert not task.done()
        launch.create.assert_awaited_once()
    finally:
        await launch.finish(task)
    assert launch.child.released.is_set()
    launch.update.assert_awaited_once()


@pytest.mark.parametrize("shutdown", [False, True], ids=["stop", "shutdown"])
@pytest.mark.parametrize("cancel_waiter", [False, True], ids=["join", "cancel-waiter"])
async def test_stop_preserves_interrupted_start_cleanup(
    monkeypatch: pytest.MonkeyPatch, shutdown: bool, cancel_waiter: bool
) -> None:
    """A later stop must not interrupt cleanup started by startup cancellation.

    Given: The startup join timed out while the child was releasing a resource.
    When: An explicit stop or shutdown joins the child, possibly losing its own caller.
    Then: The resource is released exactly once and the child stays tracked until it exits.
    """
    launch = _Launch(monkeypatch)
    launcher = launch.launcher
    stopping = asyncio.Event()

    async def stop() -> None:
        stopping.set()
        if shutdown:
            await launcher.stop_all_processes()
        else:
            result = await launcher.stop_process_by_name("worker")
            assert result.status is StopProcessStatusEnum.SUCCESS

    monkeypatch.setattr(launch.child, "run", launch.child.run_with_cleanup)
    parent, task = await launch.start()
    with monkeypatch.context() as grace:
        grace.setattr(launcher_module, "_REAP_PREDECESSOR_TIMEOUT_S", 0.0)
        parent.cancel()
        with pytest.raises(asyncio.CancelledError):
            await parent
    await launch.child.cancelling.wait()
    waiter = asyncio.create_task(stop())
    try:
        await stopping.wait()
        assert not waiter.done()
        if cancel_waiter:
            waiter.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiter
        assert task.cancelling() == 1
        assert not task.done()
        assert launcher.process_tasks["worker"] is task
        assert launcher.active_runs["worker"] == "run-1"
        launch.child.release.set()
        if not cancel_waiter:
            await waiter
            assert launch.child.released.is_set()
    finally:
        launch.child.release.set()
        await asyncio.gather(waiter, return_exceptions=True)
        await launch.finish(task)
    assert launch.child.released.is_set()
    assert "worker" not in launcher.process_tasks
    launch.update.assert_awaited_once()


async def test_successor_cannot_skip_a_pending_task_handoff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The predecessor still owns a returned task before its callback runs.

    Given: A cancelled start returns an already running continuation after its join expired.
    When: A successor starts before the completed wrapper's callback can adopt the task.
    Then: The successor is refused while the continuation cleans up under the original run.
    """
    launch = _Launch(monkeypatch)
    launcher = launch.launcher
    handoff = asyncio.Event()
    returned = asyncio.Event()
    continuation: asyncio.Task[None]

    async def start_child() -> asyncio.Task[None]:
        nonlocal continuation
        continuation = asyncio.create_task(launch.child.run_with_cleanup())
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            await handoff.wait()
        returned.set()
        return continuation

    importer = MagicMock(side_effect=[lambda: SimpleNamespace(run=start_child), AssertionError()])
    monkeypatch.setattr(launcher, "import_class", importer)
    monkeypatch.setattr(launcher_module, "_REAP_PREDECESSOR_TIMEOUT_S", 0.0)
    parent, wrapper = await launch.start()
    try:
        parent.cancel()
        with pytest.raises(asyncio.CancelledError):
            await parent
        handoff.set()
        await returned.wait()
        assert wrapper.done()
        assert launcher.process_tasks["worker"] is wrapper
        with pytest.raises(RuntimeError, match="refusing to start a successor"):
            await launcher.start_process(launch.config)
        await launch.child.cancelling.wait()
        assert not continuation.done()
        assert launcher.process_tasks["worker"] is continuation
        assert launcher.active_runs["worker"] == "run-1"
        launch.create.assert_awaited_once()
        launch.update.assert_not_awaited()
    finally:
        handoff.set()
        if not continuation.cancelling():
            continuation.cancel()
        await launch.finish(continuation)
    assert launch.child.released.is_set()
    launch.update.assert_awaited_once()


@pytest.mark.parametrize("delay_completion", [True, False])
async def test_reap_joins_a_registered_child(
    monkeypatch: pytest.MonkeyPatch, delay_completion: bool
) -> None:
    """A reaped child remains owned until its work has settled.

    Given: The child is running with a completion handler that can lag behind.
    When: A replacement reaps it while the old handle is still registered.
    Then: The join detaches only the original task, irrespective of callback ordering.
    """
    launch = _Launch(monkeypatch)
    launcher = launch.launcher
    if delay_completion:
        launch.allow_completion.clear()
    task = asyncio.create_task(launch.child.run())
    launcher.process_tasks["worker"] = task
    launcher._register_task_completion("worker", task)
    try:
        await launch.child.entered.wait()
        await launcher._reap_superseded_instance("worker")
        assert task.cancelled()
        assert "worker" not in launcher.process_tasks
    finally:
        await launch.finish(task)


@pytest.mark.parametrize("finish_early", [False, True])
async def test_shutdown_follows_handoff_while_stopping_a_higher_priority_task(
    monkeypatch: pytest.MonkeyPatch, finish_early: bool
) -> None:
    """Shutdown resolves the current child when its priority is reached.

    Given: A high-priority task blocks shutdown while a second wrapper returns a child.
    When: The child continues or finishes before shutdown reaches its name.
    Then: Shutdown joins any surviving continuation before clearing the registry.
    """
    launch = _Launch(monkeypatch)
    launcher = launch.launcher
    high = _Child()
    handoff = asyncio.Event()
    monkeypatch.setattr(
        launcher_module,
        "get_registered_processes",
        MagicMock(return_value={"high": SimpleNamespace(priority=100)}),
    )

    async def wrapper() -> Awaitable[None]:
        await handoff.wait()
        return launch.child.run()

    lower = asyncio.create_task(wrapper())
    launcher.process_tasks["worker"] = lower
    launcher._register_task_completion("worker", lower)
    first = asyncio.create_task(high.run_with_cleanup())
    launcher.process_tasks["high"] = first
    await high.entered.wait()
    shutdown = asyncio.create_task(launcher.stop_all_processes())
    await high.cancelling.wait()
    handoff.set()
    await launch.child.entered.wait()
    continuation = launcher.process_tasks["worker"]
    try:
        assert continuation is not lower
        if finish_early:
            launch.child.release.set()
            await launch.completed.wait()
            assert "worker" not in launcher.process_tasks
        high.release.set()
        await shutdown
        assert high.released.is_set()
        assert continuation.done()
        assert continuation.cancelled() is not finish_early
        assert not launcher.process_tasks
    finally:
        high.release.set()
        await launch.finish(continuation)
        await asyncio.gather(shutdown, return_exceptions=True)
