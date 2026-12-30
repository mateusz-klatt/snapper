"""Verify that the managed backtest slot and child lifecycle protect the server."""

import asyncio
import os
import subprocess
import sys
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from io import BytesIO
from pathlib import Path
from statistics import median
from threading import Event
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import Mock
from uuid import uuid7

import psutil
import pytest

from snapper.application.backtest.progress import _WORKER_PROGRESS_PREFIX
from snapper.application.backtest.progress import BacktestProgressEmitter
from snapper.application.backtest.worker_limits import BACKTEST_RUNNER_CLASS
from snapper.application.process_manager import launcher as launcher_module
from snapper.application.process_manager import spawner
from snapper.application.process_manager.launcher import BacktestWorkerBusyError
from snapper.application.process_manager.launcher import BacktestWorkerSpawnError
from snapper.application.process_manager.launcher import ProcessLauncherService
from snapper.application.process_manager.models import ProcessConfigModel
from snapper.application.process_manager.models import ProcessInstanceInfo
from snapper.application.process_manager.spawner import ProcessSpawnerService
from snapper.core.types import ProcessLifecycleEnum
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRoleEnum
from snapper.data.backtest_repository import BacktestRepository
from snapper.data.models import Candle
from snapper.data.models import Instrument
from snapper.data.models import Symbol
from snapper.data.models import SymbolAlias
from snapper.data.models import SymbolExchangeCapability
from snapper.data.repository import SQLAlchemyRepository
from snapper.messaging.infrastructure.publisher import SequenceTracker


def _worker_config(name: str) -> ProcessConfigModel:
    """Build a subprocess config with a synthetic run ID.

    Args:
        name: Name used to derive the synthetic run ID.

    Returns:
        A one-shot backtest process configuration.
    """
    return ProcessConfigModel(
        name=name,
        enabled=True,
        mode=ProcessModeEnum.PROCESS,
        class_path=BACKTEST_RUNNER_CLASS,
        method="start",
        parameters={"run_public_id": f"{name}-run"},
        lifecycle=ProcessLifecycleEnum.ONE_SHOT,
        role=ProcessRoleEnum.BACKTEST,
    )


def _install_busy_strategy(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Install a strategy that signals entry into sustained computation."""
    package = tmp_path / "backtest_fixture"
    package.mkdir()
    (package / "__init__.py").touch()
    (package / "busy.py").write_text(
        '''
import os
import subprocess
from pathlib import Path
from time import monotonic

from snapper.strategies.base import BaseStrategy
from snapper.strategies.decorators import register_strategy
from snapper.strategies.models import StrategySignal


@register_strategy()
class BusyStrategy(BaseStrategy):
    """Keep the worker busy until the parent can test responsiveness."""

    async def _handle_candle_data(self, instrument: str, payload: str) -> list[StrategySignal]:
        """Confirm process creation is blocked, then perform CPU work."""
        try:
            subprocess.Popen(["launch-must-be-blocked"])
        except PermissionError:
            Path(__file__).with_suffix(".busy").write_text(str(os.getpid()), encoding="ascii")
        if self.config.params["hold"]:
            limit = monotonic() + 30
            while monotonic() < limit:
                sum(range(10_000))
        return []

    async def reset(self) -> None:
        """Reset the stateless test strategy."""
''',
        encoding="utf-8",
    )
    root = Path(__file__).resolve().parents[3]
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join(map(str, (tmp_path, root / "src", root))))
    bootstrap = Mock(strategy_extra_packages=package.name, paper_fee_bps=0, paper_futures_fee_bps=0)
    monkeypatch.setattr(spawner, "get_bootstrap_settings", Mock(return_value=bootstrap))
    return package / "busy.busy"


async def _create_busy_run(
    database: SQLAlchemyRepository,
    repository: BacktestRepository,
    *,
    mode: str = "direct_db",
    hold: bool = True,
) -> str:
    """Seed one known instrument and candle for the subprocess to replay."""
    now = datetime.now(UTC)
    bar_time = now - timedelta(hours=1)
    session_id = str(uuid7())
    symbol_id, instrument_id = str(uuid7()), str(uuid7())
    revision = {"timestamp": bar_time, "session_id": session_id, "sequence_id": 1}
    async with database.session() as session:
        session.add_all(
            [
                Symbol(
                    public_id=symbol_id,
                    native_symbol="BTC-USD",
                    base="BTC",
                    quote="USD",
                    created_at=bar_time,
                    **revision,
                ),
                SymbolAlias(
                    symbol_public_id=symbol_id,
                    exchange="kraken",
                    channel="ws",
                    exchange_symbol="BTC/USD",
                    created_at=bar_time,
                    **revision,
                ),
                SymbolExchangeCapability(
                    symbol_public_id=symbol_id,
                    exchange="kraken",
                    can_market_data=True,
                    created_at=bar_time,
                    **revision,
                ),
                Instrument(
                    public_id=instrument_id,
                    symbol_public_id=symbol_id,
                    exchange="kraken",
                    **revision,
                ),
                Candle(
                    instrument_public_id=instrument_id,
                    open_at=bar_time,
                    timeframe="1h",
                    open=100,
                    high=100,
                    low=100,
                    close=100,
                    volume=1,
                    source="native",
                    complete=True,
                    **revision,
                ),
            ]
        )
        await session.commit()
    _, run_id = await repository.create_run(
        row={
            "wallet_public_id": str(uuid7()),
            "strategy_name": "BusyStrategy",
            "strategy_params": {"hold": hold},
            "execution_mode": mode,
            "instrument_public_id": instrument_id,
            "exchange": "kraken",
            "timeframe": "1h",
            "start_date": now - timedelta(days=1),
            "end_date": now,
            "session_id": session_id,
            "sequence_id": 1,
            "timestamp": now,
        },
        bus_time=now,
        session_id=session_id,
        sequence_id=1,
    )
    return run_id


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["cancelled", "failed"])
async def test_busy_backtest_leaves_server_responsive_and_settles_on_exit(
    outcome: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Serve callbacks while a real worker computes and settle the run on exit.

    Given: The strategy has signaled that it entered a sustained CPU loop in the child.
    When: The server schedules callbacks and the child exits after shutdown or an abrupt kill.
    Then: The server responds within budget and settles the run according to accepted cancellation.

    Args:
        outcome: Expected status after shutdown with cancellation or abrupt worker death.
        tmp_path: Private directory for disposable test files and databases.
        monkeypatch: Fixture for temporary runtime patches.
    """
    marker = _install_busy_strategy(tmp_path, monkeypatch)
    database = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'worker.db'}")
    await database.create_all()
    repo = BacktestRepository(database.session_factory)
    run_id = await _create_busy_run(database, repo)
    launcher = ProcessLauncherService(Mock(db_url=database.db_url))
    monkeypatch.setattr(launcher, "_backtest_repository", Mock(return_value=repo))
    config = _worker_config("worker-fixture")
    config.parameters = {"run_public_id": run_id}
    launcher.process_roles[config.name] = ProcessRoleEnum.BACKTEST

    try:
        await launcher._start_backtest_worker(config)
        worker = launcher.spawner.processes[config.name]
        async with asyncio.timeout(45):
            while not marker.exists() or not marker.stat().st_size:
                assert worker.process.poll() is None
                await asyncio.sleep(0.01)
        assert int(marker.read_text(encoding="ascii")) != os.getpid()
        running = await repo.get_current_run(run_id)
        assert running is not None and running["status"] == "running"
        loop = asyncio.get_running_loop()
        samples: list[float] = []
        for _ in range(9):
            ready = asyncio.Event()
            started = loop.time()
            loop.call_soon(ready.set)
            await ready.wait()
            samples.append(loop.time() - started)
            await asyncio.sleep(0.01)
        assert worker.process.poll() is None
        assert median(samples) < 0.05, samples
        if outcome == "cancelled":
            assert await repo.request_cancel(run_id, datetime.now(UTC), str(uuid7()), 1)
        else:
            await asyncio.to_thread(launcher.spawner.stop_backtest, worker.process)
            async with asyncio.timeout(12):
                while config.name in launcher.started_processes:
                    await asyncio.sleep(0.05)
    finally:
        try:
            await launcher.stop_all_processes()
        finally:
            await database.engine.dispose()

    assert worker.process.poll() is not None
    finished = await repo.get_current_run(run_id)
    assert finished is not None and finished["status"] == outcome
    assert await repo.get_result(run_id, datetime.now(UTC)) is None
    await database.engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["direct_db", "zmq_replay"])
async def test_worker_completes_and_persists_result(
    mode: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Complete a real managed backtest in both supported modes.

    Given: One stored candle and a strategy with no simulated orders.
    When: A fresh interpreter runs the Direct DB or ZMQ replay engine.
    Then: The worker exits successfully and the result and status are both visible.

    Args:
        mode: Backtest execution mode to exercise in the child.
        tmp_path: Private directory for disposable test files and databases.
        monkeypatch: Fixture for temporary runtime patches.
    """
    marker = _install_busy_strategy(tmp_path, monkeypatch)
    database = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'worker.db'}")
    await database.create_all()
    repo = BacktestRepository(database.session_factory)
    run_id = await _create_busy_run(database, repo, mode=mode, hold=False)
    launcher = ProcessLauncherService(Mock(db_url=database.db_url))
    monkeypatch.setattr(launcher, "_backtest_repository", Mock(return_value=repo))
    monkeypatch.setattr(launcher, "_record_launch", AsyncMock(return_value=None))
    config = _worker_config("worker-fixture")
    config.parameters = {"run_public_id": run_id}
    try:
        await launcher.start_process(config)
        (worker,) = launcher.spawner.processes.values()
        assert worker.name.startswith("backtest_runner_") and worker.name != config.name
        assert await asyncio.to_thread(worker.process.wait, 45) == 0
        assert marker.exists()
        finished = await repo.get_current_run(run_id)
        assert finished is not None and finished["status"] == "completed"
        result = await repo.get_result(run_id, datetime.now(UTC))
        assert result is not None and result["total_trades"] == 0
    finally:
        try:
            await launcher.stop_all_processes()
        finally:
            await database.engine.dispose()


@pytest.mark.asyncio
async def test_backtest_spawn_yields_to_server_loop(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep the loop responsive during native launch.

    Given: A native launch held until the server loop signals readiness.
    When: The spawner starts the backtest worker.
    Then: The loop signals readiness and the spawner registers a separate PID.

    Args:
        monkeypatch: Fixture for temporary runtime patches.
    """
    spawner = ProcessSpawnerService()
    entered = Event()
    ready = Event()
    original_launch = spawner._launch_subprocess

    def launch(
        _cmd: list[str], environment: dict[str, str], *, backtest: bool
    ) -> subprocess.Popen[bytes]:
        """Hold native launch until the active server loop gives permission."""
        assert backtest
        entered.set()
        assert ready.wait(2)
        return original_launch([sys.executable, "-c", "pass"], environment, backtest=True)

    monkeypatch.setattr(spawner, "_launch_subprocess", launch)
    task = asyncio.create_task(
        spawner.spawn_backtest(_worker_config("b1"), db_url="sqlite+aiosqlite:///unused.sqlite")
    )
    try:
        async with asyncio.timeout(4):
            while not entered.is_set():
                await asyncio.sleep(0.005)
            assert not task.done()
            ready.set()
            worker = await task
        assert worker.pid != os.getpid()
        assert await asyncio.to_thread(worker.process.wait, 4) == 0
    finally:
        ready.set()
        await asyncio.gather(task, return_exceptions=True)
        if task.done() and not task.cancelled() and task.exception() is None:
            pipe = task.result().process.stdout
            if pipe is not None:
                pipe.close()
        spawner.cleanup("b1")


@pytest.mark.asyncio
async def test_backtest_slot_survives_startup_until_child_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reserve one slot throughout startup and execution.

    Given: A launch whose subprocess is still starting.
    When: Another launch is attempted first during startup and then after registration.
    Then: Both competing launches are refused.

    Args:
        monkeypatch: Fixture for temporary runtime patches.
    """
    launcher = ProcessLauncherService(Mock())
    ready = asyncio.Event()
    entered = asyncio.Event()
    worker = Mock(spec=ProcessInstanceInfo)
    worker.process = Mock(stdout=None)
    worker.config = {"parameters": {"run_public_id": "first-run"}}

    async def spawn(_config: ProcessConfigModel, *, db_url: str) -> ProcessInstanceInfo:
        """Hold an in-flight child launch while another request tries to start."""
        assert db_url == launcher.settings.db_url
        entered.set()
        await ready.wait()
        return worker

    monkeypatch.setattr(launcher.spawner, "spawn_backtest", spawn)
    repository = Mock(reserve_worker=AsyncMock(return_value=True))
    monkeypatch.setattr(launcher, "_backtest_repository", Mock(return_value=repository))
    monkeypatch.setattr(launcher, "_start_native_process_monitoring", Mock())
    first = _worker_config("first")
    second = _worker_config("second")
    launcher.process_roles[first.name] = ProcessRoleEnum.BACKTEST
    pending = asyncio.create_task(launcher._start_backtest_worker(first))
    try:
        async with asyncio.timeout(2):
            await entered.wait()
            with pytest.raises(BacktestWorkerBusyError):
                await launcher._start_backtest_worker(second)
            ready.set()
            await pending
        with pytest.raises(BacktestWorkerBusyError):
            await launcher._start_backtest_worker(second)
        reap = AsyncMock()
        monkeypatch.setattr(launcher, "_reap_superseded_instance", reap)
        with pytest.raises(BacktestWorkerBusyError):
            await launcher.start_process(first)
        reap.assert_not_awaited()
        launcher._start_native_process_monitoring.assert_called_once()
    finally:
        ready.set()
        await asyncio.gather(pending, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("reserved,settled", [(False, False), (True, False), (True, True)])
async def test_backtest_launch_failure_only_settles_its_reserved_run(
    reserved: bool, settled: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Settle a spawn fault through ownership and release the launch lock.

    Given: Reservation can lose, and an OS error can race a terminal transition.
    When: The launcher tries to start the child.
    Then: Only a reservation owner attempts settlement and the caller sees the correct error.

    Args:
        reserved: Whether the launch obtained the run reservation.
        settled: Whether the failure observer could still transition the reserved row.
        monkeypatch: Fixture for temporary runtime patches.
    """
    launcher = ProcessLauncherService(Mock())
    repository = Mock(
        reserve_worker=AsyncMock(return_value=reserved),
        record_worker_exit=AsyncMock(return_value=settled),
    )
    monkeypatch.setattr(launcher, "_backtest_repository", Mock(return_value=repository))
    spawn = AsyncMock(side_effect=OSError("failed to create child"))
    monkeypatch.setattr(launcher.spawner, "spawn_backtest", spawn)
    expected = (
        BacktestWorkerSpawnError if settled else OSError if reserved else BacktestWorkerBusyError
    )
    with pytest.raises(expected):
        await launcher._start_backtest_worker(_worker_config("attempt"))
    assert spawn.await_count == int(reserved)
    assert repository.record_worker_exit.await_count == int(reserved)
    assert not launcher._backtest_launch_lock.locked()
    await launcher.stop_all_processes()
    with pytest.raises(BacktestWorkerBusyError, match="shutting down"):
        await launcher._start_backtest_worker(_worker_config("late"))


@pytest.mark.asyncio
async def test_backtest_launch_preflight_and_interrupted_reservation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reject unsafe launches and clean up an interrupted reservation.

    Given: A managed process configuration and an available server slot.
    When: The request uses thread mode, supplies no run ID or is interrupted during spawn.
    Then: Only the reserved attempt is settled and the slot becomes available again.

    Args:
        monkeypatch: Fixture for the database and native spawn stubs.
    """
    launcher = ProcessLauncherService(Mock())
    config = _worker_config("attempt")
    config.mode = ProcessModeEnum.THREAD
    with pytest.raises(ValueError, match="require process mode"):
        await launcher.start_process(config)
    config.mode = ProcessModeEnum.PROCESS
    config.parameters = {}
    with pytest.raises(ValueError, match="requires a run_public_id"):
        await launcher._start_backtest_worker(config)
    config.parameters = {"run_public_id": "run-1"}
    repo = Mock(reserve_worker=AsyncMock(return_value=True), record_worker_exit=AsyncMock())
    monkeypatch.setattr(launcher, "_backtest_repository", Mock(return_value=repo))
    monkeypatch.setattr(
        launcher.spawner, "spawn_backtest", AsyncMock(side_effect=asyncio.CancelledError)
    )
    with pytest.raises(asyncio.CancelledError):
        await launcher._start_backtest_worker(config)
    assert repo.record_worker_exit.await_args.args[0].public_id == "run-1"
    assert repo.record_worker_exit.await_args.kwargs["worker_name"] == "attempt"
    assert not launcher._backtest_launch_lock.locked()


@pytest.mark.parametrize("condition", ["expired", "memory", "gone", "healthy"])
def test_worker_limits_follow_the_native_process(
    condition: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Use elapsed time and RSS to enforce the correct worker limit.

    Given: A native process that is expired, oversized, gone or within its budget.
    When: The supervisor samples the worker.
    Then: Only an expired or oversized process returns a stop reason.

    Args:
        condition: Resource or process state to simulate.
        monkeypatch: Fixture for the clock and psutil handle.
    """
    process = Mock()
    process.memory_info.return_value.rss = (
        launcher_module.BACKTEST_WORKER_MAX_MEMORY_BYTES if condition == "memory" else 1024
    )
    handle = (
        Mock(side_effect=psutil.NoSuchProcess(123))
        if condition == "gone"
        else Mock(return_value=process)
    )
    monkeypatch.setattr(launcher_module, "sys", SimpleNamespace(platform="linux"))
    monkeypatch.setattr(launcher_module, "_monotonic", lambda: 10_000.0)
    monkeypatch.setattr(launcher_module.psutil, "Process", handle)
    info = Mock(pid=123, started_monotonic=0.0 if condition == "expired" else 9999.0)
    assert (
        ProcessLauncherService._backtest_worker_limit(info)
        == {
            "expired": "Backtest worker exceeded its runtime limit",
            "memory": "Backtest worker exceeded its memory limit",
            "gone": None,
            "healthy": None,
        }[condition]
    )


@pytest.mark.asyncio
async def test_worker_limit_stops_child_then_settles_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Settle a run after the resource limit stops its worker.

    Given: A worker that crosses its memory limit.
    When: The supervisor sees it running and subsequently sees it exit.
    Then: It kills the worker and settles only the corresponding backtest.

    Args:
        monkeypatch: Fixture for temporary runtime patches.
    """
    launcher = ProcessLauncherService(Mock())
    worker = Mock(spec=ProcessInstanceInfo)
    worker.name = "worker-occurrence"
    worker.pid = 1234
    worker.config = {"parameters": {"run_public_id": "run-1"}}
    worker.process = Mock()
    worker.process.poll.return_value = None
    failure = "Backtest worker exceeded its memory limit"
    monkeypatch.setattr(launcher, "_backtest_worker_limit", Mock(return_value=failure))
    monkeypatch.setattr(launcher, "_backtest_worker_processes", Mock(return_value=[]))

    def stop_process(process: subprocess.Popen[bytes]) -> None:
        """Record the kill without inspecting the mock's PID on Windows."""
        process.kill()

    monkeypatch.setattr(launcher.spawner, "stop_backtest", stop_process)
    repo = Mock()
    repo.record_worker_exit = AsyncMock(return_value=True)
    namespace = "snapper.application.process_manager.launcher"
    monkeypatch.setattr(f"{namespace}.get_repository", Mock())
    monkeypatch.setattr(f"{namespace}.BacktestRepository", Mock(return_value=repo))

    await launcher._supervise_backtest_worker(worker, running=True)
    worker.process.kill.assert_called_once()
    repo.record_worker_exit.assert_not_awaited()

    await launcher._supervise_backtest_worker(worker, running=False)
    repo.record_worker_exit.assert_awaited_once()
    assert repo.record_worker_exit.await_args.args[0].public_id == "run-1"
    assert repo.record_worker_exit.await_args.args[-1] == failure
    assert repo.record_worker_exit.await_args.kwargs["worker_name"] == worker.name


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["online", "offline", "wrong_owner", "send_failed"])
async def test_progress_relay_accepts_only_the_current_run_and_wallet(
    mode: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Restrict the parent publisher to progress from the tracked worker.

    Given: Child output with diagnostics, malformed frames and unrelated run or wallet IDs.
    When: The coordinator drains stdout from the worker.
    Then: The shared broker receives only the validated progress frame for this run and wallet.

    Args:
        mode: Coordinator publisher and worker ownership state.
        monkeypatch: Fixture for temporary runtime patches.
    """
    launcher = ProcessLauncherService(Mock())
    publisher = AsyncMock()
    if mode != "offline":
        launcher.set_msg_publisher(publisher)
    if mode == "send_failed":
        publisher.send.side_effect = RuntimeError("broker offline")
    run_id, wallet_id = str(uuid7()), str(uuid7())
    progress = BacktestProgressEmitter(run_id, wallet_id, 10, SequenceTracker())._build(
        "progress", None
    )
    wrong_wallet = progress.model_copy(update={"wallet_public_id": str(uuid7())})
    wrong_run = progress.model_copy(update={"run_public_id": str(uuid7())})
    frames = [
        _WORKER_PROGRESS_PREFIX + item.model_dump_json().encode() + b"\n"
        for item in (wrong_run, wrong_wallet, progress)
    ]
    pipe = BytesIO(b"diagnostic\n" + _WORKER_PROGRESS_PREFIX + b"invalid\n" + b"".join(frames))
    worker = Mock(spec=ProcessInstanceInfo)
    worker.name = "worker-occurrence"
    worker.process = Mock(stdout=pipe)
    worker.config = {"parameters": {"run_public_id": run_id}}
    repository = Mock(
        get_current_run=AsyncMock(
            return_value={
                "wallet_public_id": wallet_id,
                "process_name": "other-worker" if mode == "wrong_owner" else worker.name,
            }
        )
    )
    monkeypatch.setattr(launcher, "_backtest_repository", Mock(return_value=repository))

    await launcher._relay_backtest_progress(worker)

    if mode in {"online", "send_failed"}:
        publisher.send.assert_awaited_once_with(f"backtest.{wallet_id}.{run_id}.progress", progress)
    else:
        publisher.send.assert_not_awaited()
    assert pipe.closed


@pytest.mark.asyncio
@pytest.mark.parametrize("owned", [True, False])
async def test_manual_worker_stop_checks_run_ownership(
    owned: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Settle a stopped child only when its registration carries a run ID.

    Given: A tracked backtest child with or without a recoverable run identifier.
    When: An operator stops the native process by name.
    Then: The child is released and only a run owned by that child can be settled.

    Args:
        owned: Whether the child registration associates it with a run.
        monkeypatch: Fixture for the child termination and status store.
    """
    launcher = ProcessLauncherService(Mock())
    worker = Mock(spec=ProcessInstanceInfo, name="worker")
    worker.name = "worker"
    worker.config = {"parameters": {"run_public_id": "run-1"}} if owned else {}
    worker.process = Mock(returncode=1, poll=Mock(return_value=1))
    launcher.started_processes[worker.name] = worker
    launcher.process_roles[worker.name] = ProcessRoleEnum.BACKTEST
    repo = Mock(record_worker_exit=AsyncMock(return_value=True))
    monkeypatch.setattr(launcher, "_backtest_repository", Mock(return_value=repo))
    cleanup = Mock()
    monkeypatch.setattr(launcher.spawner, "cleanup", cleanup)

    result = await launcher.stop_process_by_name(worker.name)
    assert result.status.value == "success"
    assert not launcher.started_processes
    cleanup.assert_called_once_with(worker.name)
    assert repo.record_worker_exit.await_count == int(owned)


@pytest.mark.asyncio
async def test_shutdown_cancels_stalled_progress_relay(monkeypatch: pytest.MonkeyPatch) -> None:
    """Join progress readers that finish promptly and cancel a stalled relay.

    Given: A progress reader that remains pending past the shutdown grace period.
    When: The launcher stops all processes.
    Then: The pending relay is cancelled and awaited before shutdown completes.

    Args:
        monkeypatch: Fixture for simulating the elapsed shutdown grace period.
    """
    launcher = ProcessLauncherService(Mock())
    relay = asyncio.create_task(asyncio.Event().wait())
    launcher._backtest_progress_tasks.add(relay)
    wait = AsyncMock(return_value=(set(), {relay}))
    monkeypatch.setattr(launcher_module.asyncio, "wait", wait)
    await launcher.stop_all_processes()
    wait.assert_awaited_once_with({relay}, timeout=2)
    assert relay.cancelled()
