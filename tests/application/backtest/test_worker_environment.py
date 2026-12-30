"""Verify the restricted environment used to launch managed backtests."""

import asyncio
import json
import os
import subprocess
import sys
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import Mock

import psutil
import pytest

from snapper.application.process_manager import registry
from snapper.application.process_manager import spawner
from snapper.application.process_manager.models import ProcessConfigModel
from snapper.config.bootstrap import BACKTEST_WORKER_ENV_MARKER
from snapper.config.bootstrap import BootstrapSettingsLoader
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRoleEnum
from snapper.server import process_runner

_DB_URL = "sqlite+aiosqlite:///unused.sqlite"
_CANARY_ENV = {
    "DB_URL": "postgresql+asyncpg://parent-canary/ignored",
    "MASTER_PASSWORD": "password-canary",
    "KRAKEN_API_KEY": "exchange-key-canary",
    "HTTPS_PROXY": "http://proxy-canary.invalid:8888",
    "SSH_AUTH_SOCK": "sock-canary",
    "ZMQ_BROKER_XSUB": "tcp://broker-canary.invalid:5555",
    "ZMQ_BROKER_XPUB": "tcp://broker-canary.invalid:5556",
    "SNAPPER_API_TOKEN": "token-canary",
    "OPENBLAS_NUM_THREADS": "42",
}


def test_worker_discovers_strategies_without_discovering_server_modules(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep worker autodiscovery scoped to strategies and configured extensions.

    Given: A worker configured with one external strategy package.
    When: It discovers its supported strategy classes.
    Then: The strategy tree and extension are scanned without walking the server package.

    Args:
        monkeypatch: Fixture for the package scanner and bootstrap settings.
    """
    scan = Mock(return_value=1)
    monkeypatch.setattr(registry, "import_all_under", scan)
    monkeypatch.setattr(registry, "import_module", Mock())
    monkeypatch.setattr(
        registry,
        "get_bootstrap_settings",
        Mock(return_value=SimpleNamespace(strategy_extra_packages="custom_strategies")),
    )
    registry.discover_backtest_strategies()
    assert [call.args[0] for call in scan.call_args_list] == [
        "snapper.strategies",
        "custom_strategies",
    ]


@pytest.mark.parametrize("parameters", [None, {}, {"run_public_id": ""}])
def test_managed_worker_rejects_invalid_run_parameters(parameters: object) -> None:
    """Reject malformed managed commands before applying worker policy.

    Given: The command lacks a usable run identifier.
    When: The managed runner receives it.
    Then: Argument validation fails before strategy discovery.

    Args:
        parameters: Malformed parameters supplied to the managed runner.
    """
    with pytest.raises(ValueError, match="managed backtest"):
        process_runner._run_managed_backtest("occurrence", parameters)


@pytest.mark.parametrize("marked", [False, True])
def test_managed_worker_dispatch_cannot_select_another_target(
    marked: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Run only the backtest target after verifying the worker environment.

    Given: A command with the backtest role and an unrelated class and method.
    When: The process entry point decodes the command.
    Then: The marked worker selects the backtest runner and the unmarked process refuses.

    Args:
        marked: Whether the child environment marks the process as managed.
        monkeypatch: Fixture for temporary runtime patches.
    """
    monkeypatch.setenv(BACKTEST_WORKER_ENV_MARKER, str(int(marked)))
    command = {
        "name": "occurrence",
        "role": ProcessRoleEnum.BACKTEST.value,
        "class_path": "other.Target",
        "method": "start_live",
        "parameters": {"run_public_id": "run-1", "db_url": "ignored"},
    }
    monkeypatch.setattr(sys, "argv", ["process_runner", "--config", json.dumps(command)])
    monkeypatch.setattr(process_runner, "setup_logging", Mock())
    monkeypatch.setattr(process_runner, "configure_backtest_worker", Mock())
    monkeypatch.setattr(sys, "addaudithook", Mock())
    discover = Mock()
    monkeypatch.setattr(process_runner, "discover_backtest_strategies", discover)
    runner = Mock(start=AsyncMock())
    constructor = Mock(return_value=runner)
    resolve = Mock(return_value=constructor)
    monkeypatch.setattr(process_runner, "_resolve_process_class", resolve)

    assert process_runner.main() == int(not marked)
    if marked:
        discover.assert_called_once_with()
        resolve.assert_called_once_with(process_runner.BACKTEST_RUNNER_CLASS, "occurrence", None)
        constructor.assert_called_once_with(run_public_id="run-1", worker_name="occurrence")
        runner.start.assert_awaited_once_with()
    else:
        resolve.assert_not_called()


def test_worker_environment_does_not_inherit_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pass only the canonical DB URL, selected runtime inputs and worker limits.

    Given: Parent credentials, infrastructure settings and runtime paths.
    When: The spawner builds a backtest worker environment.
    Then: The worker receives only approved settings and fixed compute limits.

    Args:
        monkeypatch: Fixture for temporary runtime patches.
    """
    for key, value in _CANARY_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("SYSTEMROOT", "os-root-canary")
    monkeypatch.setenv("PYTHONPATH", "python-path-canary")
    bootstrap = SimpleNamespace(
        strategy_extra_packages="test_strategies", paper_fee_bps=14.0, paper_futures_fee_bps=3.0
    )
    monkeypatch.setattr(spawner, "get_bootstrap_settings", Mock(return_value=bootstrap))

    environment = spawner._build_backtest_environment(_DB_URL)

    assert environment == {
        **{key: os.environ[key] for key in ("PATH", "TEMP", "TMP", "TMPDIR") if key in os.environ},
        "SYSTEMROOT": "os-root-canary",
        "PYTHONPATH": "python-path-canary",
        BACKTEST_WORKER_ENV_MARKER: "1",
        "SNAPPER_BACKTEST_PARENT_PID": str(os.getpid()),
        "DB_URL": _DB_URL,
        "ZMQ_BROKER_XSUB": "inproc://backtest-disabled-xsub",
        "ZMQ_BROKER_XPUB": "inproc://backtest-disabled-xpub",
        "STRATEGY_EXTRA_PACKAGES": "test_strategies",
        "PAPER_FEE_BPS": "14.0",
        "PAPER_FUTURES_FEE_BPS": "3.0",
        "PYTHON_DOTENV_DISABLED": "1",
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONUNBUFFERED": "1",
        "PYTHONUTF8": "1",
        "OPENBLAS_NUM_THREADS": "1",
        "OMP_NUM_THREADS": "1",
        "MKL_NUM_THREADS": "1",
    }


def test_server_passes_strategy_packages_and_paper_fees_from_dotenv(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Resolve selected application settings using the server's normal sources.

    Given: Strategy discovery and paper fees specified in the server's .env file.
    When: The spawner builds a managed worker environment.
    Then: The parsed package and fee settings are passed explicitly.

    Args:
        monkeypatch: Fixture for temporary runtime patches.
        tmp_path: Private directory for disposable test files and databases.
    """
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv(BACKTEST_WORKER_ENV_MARKER, raising=False)
    monkeypatch.delenv("PYTHON_DOTENV_DISABLED", raising=False)
    for key in ("STRATEGY_EXTRA_PACKAGES", "PAPER_FEE_BPS", "PAPER_FUTURES_FEE_BPS"):
        monkeypatch.delenv(key, raising=False)
    Path(".env").write_text(
        "STRATEGY_EXTRA_PACKAGES=test_bound_strategies\nPAPER_FEE_BPS=37\nPAPER_FUTURES_FEE_BPS=13\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(spawner, "get_bootstrap_settings", BootstrapSettingsLoader)

    environment = spawner._build_backtest_environment(_DB_URL)

    assert environment["STRATEGY_EXTRA_PACKAGES"] == "test_bound_strategies"
    assert environment["PAPER_FEE_BPS"] == "37.0"
    assert environment["PAPER_FUTURES_FEE_BPS"] == "13.0"


def test_managed_worker_does_not_recover_dotenv_credentials(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Verify bootstrap defaults and generic dotenv loading in a real child.

    Given: A worker working directory with .env credentials and a canary key.
    When: The launched interpreter constructs settings and tries dotenv loading.
    Then: It retains its sanitized bootstrap and does not import the canaries.

    Args:
        monkeypatch: Fixture for temporary runtime patches.
        tmp_path: Private directory for disposable test files and databases.
    """
    (tmp_path / ".env").write_text(
        "MASTER_PASSWORD=password-file-canary\n"
        "ZMQ_BROKER_XSUB=tcp://broker-file-canary.invalid:5555\n"
        "DOTENV_CANARY=unrecognized-file-key\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("PYTHONPATH", str(Path(__file__).resolve().parents[3] / "src"))
    subprocess_environment = spawner._build_backtest_environment(_DB_URL)
    script = """
import json
import os
from dotenv import load_dotenv
from snapper.config.bootstrap import BootstrapSettingsLoader, DEFAULT_MASTER_PASSWORD
from snapper.config.settings import get_bootstrap_settings

cached = get_bootstrap_settings()
direct = BootstrapSettingsLoader()
automatic_load = load_dotenv('.env')
print(json.dumps({
    'db': cached.db_url,
    'default_passwords': cached.master_password == direct.master_password == DEFAULT_MASTER_PASSWORD,
    'disabled_broker': cached.zmq_broker_xsub == direct.zmq_broker_xsub
        == 'inproc://backtest-disabled-xsub',
    'dotenv_loaded': automatic_load,
    'canary_set': 'DOTENV_CANARY' in os.environ,
}))
"""

    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=tmp_path,
        env=subprocess_environment,
        capture_output=True,
        text=True,
        check=True,
        timeout=40,
    )

    assert json.loads(result.stdout) == {
        "db": _DB_URL,
        "default_passwords": True,
        "disabled_broker": True,
        "dotenv_loaded": False,
        "canary_set": False,
    }


def test_worker_launch_pipes_only_stdout(monkeypatch: pytest.MonkeyPatch) -> None:
    """The relay owns stdout while worker errors retain normal process logging.

    Given: A managed backtest launch request and generic output capture enabled.
    When: The spawner creates the worker process.
    Then: Only stdout is piped and an explicit environment is required.

    Args:
        monkeypatch: Fixture for temporary runtime patches.
    """
    launch = Mock()
    monkeypatch.setattr(spawner.subprocess, "Popen", launch)
    service = spawner.ProcessSpawnerService(capture_output=True)
    environment = {BACKTEST_WORKER_ENV_MARKER: "1"}

    service._launch_subprocess([sys.executable], environment, backtest=True)

    launch.assert_called_once_with(
        [sys.executable],
        stdout=subprocess.PIPE,
        stderr=None,
        stdin=subprocess.DEVNULL,
        creationflags=spawner.CREATE_NEW_PROCESS_GROUP if spawner.IS_WINDOWS else 0,
        start_new_session=not spawner.IS_WINDOWS,
        env=environment,
    )
    with pytest.raises(ValueError, match="requires an explicit environment"):
        service._launch_subprocess([sys.executable], backtest=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("run_public_id", [None, "", "run-1"])
async def test_worker_spawn_serializes_only_run_id(
    monkeypatch: pytest.MonkeyPatch, run_public_id: str | None
) -> None:
    """Keep the canonical DB URL in the environment and reject a missing run ID.

    Given: A runner config containing a proposed run ID and an extraneous URL.
    When: The spawner prepares the managed worker.
    Then: Only a valid run ID enters argv and the canonical URL stays in the environment.

    Args:
        monkeypatch: Fixture for temporary runtime patches.
        run_public_id: Run identifier passed to the spawn request.
    """
    service = spawner.ProcessSpawnerService()
    config = ProcessConfigModel(
        name="backtest-run",
        enabled=False,
        mode=ProcessModeEnum.PROCESS,
        class_path="snapper.application.backtest.runner.BacktestRunnerProcess",
        method="start",
        parameters={"run_public_id": run_public_id, "db_url": _CANARY_ENV["DB_URL"]},
        role=ProcessRoleEnum.BACKTEST,
    )
    launch = Mock()
    register = Mock()
    monkeypatch.setattr(service, "_launch_subprocess", launch)
    monkeypatch.setattr(service, "_register_spawned_process", register)
    monkeypatch.setattr(service, "_validate_class_path", Mock())

    if not run_public_id:
        with pytest.raises(ValueError, match="requires a run_public_id"):
            await service.spawn_backtest(config, db_url=_DB_URL)
        launch.assert_not_called()
        return

    assert await service.spawn_backtest(config, db_url=_DB_URL) is register.return_value
    command, child_environment = launch.call_args.args
    expected_parameters = {"run_public_id": run_public_id}
    assert json.loads(command[-1])["parameters"] == expected_parameters
    assert child_environment["DB_URL"] == f"{_DB_URL}?plugin=snapper_backtest_pool"
    assert register.call_args.args[3] == expected_parameters


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "database",
    [
        "sqlite+aiosqlite://",
        "sqlite+aiosqlite:///:memory:",
        "sqlite+aiosqlite:///file:mem?mode=memory&uri=true",
    ],
)
async def test_worker_rejects_process_local_sqlite(database: str) -> None:
    """Report an inaccessible database before starting an isolated interpreter.

    Given: The API uses a SQLite memory URL.
    When: It attempts to launch a backtest worker.
    Then: The launch fails with a diagnostic explaining the shared-file requirement.

    Args:
        database: Database URL exercised by the test.
    """
    config = ProcessConfigModel(
        name="backtest-run",
        enabled=True,
        mode=ProcessModeEnum.PROCESS,
        class_path="snapper.application.backtest.runner.BacktestRunnerProcess",
        method="start",
        parameters={"run_public_id": "run-1"},
        role=ProcessRoleEnum.BACKTEST,
    )
    with pytest.raises(ValueError, match="require file-backed SQLite"):
        await spawner.ProcessSpawnerService().spawn_backtest(config, db_url=database)


@pytest.mark.asyncio
async def test_worker_rejects_non_runner_target() -> None:
    """Keep the worker-only spawn path tied to its backtest entry point.

    Given: A process configuration targeting a different class.
    When: It is submitted to the backtest spawner.
    Then: The launch is rejected before creating a child.
    """
    config = ProcessConfigModel(
        name="unexpected-target",
        enabled=True,
        mode=ProcessModeEnum.PROCESS,
        class_path="other.Target",
        method="start",
        parameters={"run_public_id": "run-1"},
        role=ProcessRoleEnum.BACKTEST,
    )
    with pytest.raises(ValueError, match="requires the backtest runner"):
        await spawner.ProcessSpawnerService().spawn_backtest(config, db_url=_DB_URL)


@pytest.mark.asyncio
@pytest.mark.parametrize("launch_failed", [False, True])
async def test_interrupted_spawn_cleans_up_after_os_error(
    launch_failed: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Handle errors while reaping a child created after its caller cancelled.

    Given: The OS either refuses the spawn or returns an interpreter that fails to stop.
    When: The cancelled launch is cleaned up.
    Then: A captured pipe is closed if a process exists and no child is registered.

    Args:
        launch_failed: Whether process creation raised before producing a handle.
        monkeypatch: Fixture for the worker stop operation.
    """
    child = Mock()
    stopped = Mock(side_effect=OSError("worker stop failed"))
    monkeypatch.setattr(spawner.ProcessSpawnerService, "stop_backtest", stopped)
    launch = asyncio.get_running_loop().create_future()
    if launch_failed:
        launch.set_exception(OSError("process creation failed"))
    else:
        launch.set_result(child)
    await spawner.ProcessSpawnerService._discard_cancelled_backtest_spawn(launch)
    assert stopped.call_count == int(not launch_failed)
    assert child.stdout.close.call_count == int(not launch_failed)


@pytest.mark.parametrize("platform", ["linux", "win32"])
def test_stop_backtest_observes_interpreter_exit(
    platform: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Join the native worker and detect a lingering Windows interpreter.

    Given: A native child and, on Windows, a launcher with an interpreter behind it.
    When: The operating system reports whether the interpreter exited after a kill.
    Then: The parent is joined and any orphaned interpreter is reported.

    Args:
        platform: Operating system whose child topology is simulated.
        monkeypatch: Fixture for process handles and psutil waits.
    """
    parent = Mock(pid=42, poll=Mock(return_value=None))
    interpreter = Mock()
    tree = Mock(children=Mock(return_value=[interpreter]))
    monkeypatch.setattr(spawner, "IS_WINDOWS", platform == "win32")
    monkeypatch.setattr(psutil, "Process", Mock(return_value=tree))
    monkeypatch.setattr(psutil, "wait_procs", Mock(return_value=([], [interpreter])))
    if platform == "win32":
        with pytest.raises(TimeoutError, match="interpreter did not exit"):
            spawner.ProcessSpawnerService.stop_backtest(parent)
        interpreter.kill.assert_called_once()
    else:
        spawner.ProcessSpawnerService.stop_backtest(parent)
        tree.children.assert_not_called()
    parent.kill.assert_called_once()
    parent.wait.assert_called_once_with(timeout=2)


@pytest.mark.asyncio
@pytest.mark.parametrize("has_stdout", [True, False])
async def test_unregistered_worker_cleanup_releases_stdout(
    has_stdout: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Close the progress pipe when no relay has taken ownership.

    Given: A worker spawned after its requesting task was cancelled.
    When: The spawner disposes of the unregistered subprocess.
    Then: It kills the worker and closes its stdout pipe if one exists.

    Args:
        has_stdout: Whether the spawned worker has a progress pipe.
        monkeypatch: Fixture for temporary runtime patches.
    """
    stream = Mock() if has_stdout else None
    process = Mock(stdout=stream)
    stop = Mock()
    monkeypatch.setattr(spawner.ProcessSpawnerService, "stop_backtest", stop)
    launch = asyncio.get_running_loop().create_future()
    launch.set_result(process)

    await spawner.ProcessSpawnerService._discard_cancelled_backtest_spawn(launch)

    stop.assert_called_once_with(process)
    if stream is not None:
        stream.close.assert_called_once_with()


@pytest.mark.asyncio
async def test_repeated_launch_cancellation_waits_for_child_cleanup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep the launch owner until even a late child has been stopped.

    Given: The operating system has entered a worker launch on a separate thread.
    When: The initiating task is cancelled twice before the OS returns the child.
    Then: The launch waits for the child to be reaped before releasing the slot.

    Args:
        monkeypatch: Fixture for temporary runtime patches.
    """
    enter = Event()
    release = Event()
    process = Mock()
    stop = Mock()
    service = spawner.ProcessSpawnerService()

    def delayed_launch(
        command: list[str], environment: dict[str, str], *, backtest: bool
    ) -> subprocess.Popen[bytes]:
        """Hold the OS start until the caller has received both cancellations."""
        enter.set()
        assert release.wait(5)
        return process

    monkeypatch.setattr(service, "_launch_subprocess", delayed_launch)
    monkeypatch.setattr(spawner.ProcessSpawnerService, "stop_backtest", stop)
    config = ProcessConfigModel(
        name="backtest-run",
        enabled=True,
        mode=ProcessModeEnum.PROCESS,
        class_path="snapper.application.backtest.runner.BacktestRunnerProcess",
        method="start",
        parameters={"run_public_id": "run-1"},
        role=ProcessRoleEnum.BACKTEST,
    )
    launch = asyncio.create_task(service.spawn_backtest(config, db_url=_DB_URL))
    try:
        assert await asyncio.to_thread(enter.wait, 5)
        launch.cancel()
        await asyncio.sleep(0)
        launch.cancel()
        await asyncio.sleep(0)
        assert not launch.done()
    finally:
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await launch
    stop.assert_called_once_with(process)
    process.stdout.close.assert_called_once_with()
    assert not service.processes
