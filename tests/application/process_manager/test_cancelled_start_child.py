"""Cancellation of a launcher during its async child's startup grace period."""

import asyncio
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from snapper.application.process_manager import launcher as launcher_module
from snapper.application.process_manager.launcher import ProcessLauncherService
from snapper.application.process_manager.models import ProcessConfigModel


class _Child:
    """Expose entry, cancellation and release independently of the grace timer."""

    def __init__(self) -> None:
        self.entered = asyncio.Event()
        self.cancelling = asyncio.Event()
        self.release = asyncio.Event()
        self.resist = False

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

        async def hold_grace(_seconds: float) -> None:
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
