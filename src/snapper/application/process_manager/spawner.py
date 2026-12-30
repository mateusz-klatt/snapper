"""Process spawner service module.

This module provides subprocess spawning and management functionality.
It handles cross-platform (Windows/POSIX) process creation, termination,
and cleanup with proper process group management.
"""

import asyncio
import contextlib
import importlib
import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import Callable
from datetime import UTC
from datetime import datetime
from typing import Any
from typing import Final
from typing import cast

import psutil
from loguru import logger
from sqlalchemy.engine import make_url

from snapper.application.backtest.worker_limits import BACKTEST_POOL_PLUGIN
from snapper.application.backtest.worker_limits import BACKTEST_RUNNER_CLASS
from snapper.application.process_manager.delegate_config_guard import is_delegate_config
from snapper.application.process_manager.delegate_config_guard import (
    validate_delegate_config_references,
)
from snapper.application.process_manager.models import ProcessConfigModel
from snapper.application.process_manager.models import ProcessInstanceInfo
from snapper.application.process_manager.models import SpawnerStatusSnapshot
from snapper.application.process_manager.registry import get_registered_processes
from snapper.config.bootstrap import BACKTEST_WORKER_ENV_MARKER
from snapper.config.settings import get_bootstrap_settings
from snapper.core.json_types import JsonObject
from snapper.core.process_exit import EX_TEMPFAIL
from snapper.core.types import ProcessRoleEnum

IS_WINDOWS = sys.platform == "win32"
CREATE_NEW_PROCESS_GROUP = 0x00000200 if IS_WINDOWS else 0
CTRL_BREAK_EVENT: Final[int] = getattr(signal, "CTRL_BREAK_EVENT", signal.SIGTERM)
SIGKILL_SIGNAL: Final[int] = getattr(signal, "SIGKILL", signal.SIGTERM)
_DELEGATE_SAFE_PATH: Final[str] = "/opt/appenv/bin:/usr/local/bin:/usr/bin:/bin"
_DELEGATE_LOG_FILE: Final[str] = "data/log/delegate/{model_alias}/delegate.log"
_BACKTEST_RUNTIME_ENV: Final[tuple[str, ...]] = (
    "SYSTEMROOT",
    "PATH",
    "PYTHONPATH",
    "TMPDIR",
    "TEMP",
    "TMP",
)
_preexec_setsid: Callable[[], None] | None
_posix_killpg: Callable[[int, int], None] | None
_posix_getpgid: Callable[[int], int] | None
if IS_WINDOWS:
    _preexec_setsid = None
    _posix_killpg = None
    _posix_getpgid = None
else:
    _posix_os = cast(Any, os)
    _preexec_setsid = cast("Callable[[], None]", _posix_os.setsid)
    _posix_killpg = cast("Callable[[int, int], None]", _posix_os.killpg)
    _posix_getpgid = cast("Callable[[int], int]", _posix_os.getpgid)


def _build_delegate_environment(model_alias: str) -> dict[str, str]:
    """Build the complete allowlisted environment for a delegate child.

    Args:
        model_alias: Validated route alias that scopes the delegate logfile.

    Returns:
        Exact environment exposed to the delegate subprocess.
    """
    return {
        "PATH": _DELEGATE_SAFE_PATH,
        "LANG": "C.UTF-8",
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONUNBUFFERED": "1",
        "PYTHONNOUSERSITE": "1",
        "PYTHONSAFEPATH": "1",
        "SNAPPER_LOG_FILE": _DELEGATE_LOG_FILE.format(model_alias=model_alias),
        "STRATEGY_EXTRA_PACKAGES": "snapper_delegate",
    }


def _build_backtest_environment(db_url: str) -> dict[str, str]:
    """Pass runtime paths, simulation settings and the canonical DB endpoint.

    The import path can contain the mounted strategy package. Windows also
    needs its system root for native libraries and both platforms use the
    platform temporary directory when an override is set.

    Args:
        db_url: Database URL of the server handling the run.

    Returns:
        Exact environment exposed to the backtest subprocess.
    """
    bootstrap = get_bootstrap_settings()
    return {
        **{key: os.environ[key] for key in _BACKTEST_RUNTIME_ENV if key in os.environ},
        BACKTEST_WORKER_ENV_MARKER: "1",
        "SNAPPER_BACKTEST_PARENT_PID": str(os.getpid()),
        "DB_URL": db_url,
        "ZMQ_BROKER_XSUB": "inproc://backtest-disabled-xsub",
        "ZMQ_BROKER_XPUB": "inproc://backtest-disabled-xpub",
        "STRATEGY_EXTRA_PACKAGES": bootstrap.strategy_extra_packages,
        "PAPER_FEE_BPS": str(bootstrap.paper_fee_bps),
        "PAPER_FUTURES_FEE_BPS": str(bootstrap.paper_futures_fee_bps),
        "PYTHON_DOTENV_DISABLED": "1",
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONUNBUFFERED": "1",
        "PYTHONUTF8": "1",
        "OPENBLAS_NUM_THREADS": "1",
        "OMP_NUM_THREADS": "1",
        "MKL_NUM_THREADS": "1",
    }


def _build_process_command(
    name: str,
    class_path: str,
    method: str,
    parameters: dict[str, Any],
    template_name: str | None = None,
    role: ProcessRoleEnum | None = None,
) -> list[str]:
    """Build command line for subprocess execution.

    Creates command to run process_runner module with JSON config.

    Args:
        name: Process name identifier.
        class_path: Fully qualified class path.
        method: Method name to execute.
        parameters: Constructor parameters dict.
        template_name: Optional source-template registry name the runner
            resolves before attempting a dynamic class_path import.
        role: Process role used to select role-specific subprocess plumbing.

    Returns:
        Command list for subprocess.Popen.
    """
    config: JsonObject = {
        "name": name,
        "class_path": class_path,
        "method": method,
        "parameters": parameters,
        "template_name": template_name,
    }
    if role is not None:
        config["role"] = role.value
    validate_delegate_config_references(name, template_name, parameters)
    config_json = json.dumps(config)
    return [
        sys.executable,
        "-m",
        "snapper.server.process_runner",
        "--config",
        config_json,
    ]


class ProcessSpawnerService:
    """Service for spawning and managing subprocesses.

    Provides cross-platform subprocess management with:
    - Process group creation for clean termination
    - Graceful shutdown with SIGTERM followed by SIGKILL
    - Status monitoring and health checks
    - Output capture (optional)

    Attributes:
        processes: Dict mapping process name to ProcessInstanceInfo.
    """

    def __init__(self, capture_output: bool = False) -> None:
        """Initialize the spawner service.

        Args:
            capture_output: Whether to capture stdout/stderr.
                Defaults to False for cleaner console output.
        """
        self.processes: dict[str, ProcessInstanceInfo] = {}
        self._shutdown_timeout = 10.0
        self._startup_grace_period = 0.1
        self._capture_output = capture_output

    def _validate_class_path(
        self, name: str, class_path: str, template_name: str | None = None
    ) -> None:
        """Validate that a class path is importable.

        A registered template resolves FIRST: configs created from a
        registry template store a function-local wrapper class_path that
        can never be imported dynamically, but the runner resolves the
        class through the registry, so validation must accept it too.
        Temporarily adds cwd to sys.path if needed for import resolution.

        Args:
            name: Process name for error messages.
            class_path: Fully qualified class path.
            template_name: Optional source-template registry name.

        Raises:
            RuntimeError: If class cannot be imported.
        """
        if template_name and template_name in get_registered_processes():
            return
        validation_path_added = False
        cwd = os.getcwd()
        if cwd not in sys.path:
            sys.path.insert(0, cwd)
            validation_path_added = True
        try:
            module_path, class_name = class_path.rsplit(".", 1)
            module = importlib.import_module(module_path)
            getattr(module, class_name)
        except (ValueError, ModuleNotFoundError, AttributeError) as exc:
            raise RuntimeError(
                f"Process '{name}' failed to start (invalid class '{class_path}')"
            ) from exc
        finally:
            if validation_path_added:
                with contextlib.suppress(ValueError):
                    sys.path.remove(cwd)

    def _build_process_info(
        self,
        name: str,
        class_path: str,
        method: str,
        parameters: dict[str, Any],
        process: subprocess.Popen[bytes],
        exit_code: int | None = None,
    ) -> ProcessInstanceInfo:
        """Build a ProcessInstanceInfo instance.

        Args:
            name: Process name.
            class_path: Fully qualified class path.
            method: Entry method name.
            parameters: Constructor parameters dict.
            process: Subprocess handle.
            exit_code: Optional exit code if process already exited.

        Returns:
            ProcessInstanceInfo with all fields populated.
        """
        now = datetime.now(UTC)
        monotonic_now = time.monotonic()
        info = ProcessInstanceInfo(
            name=name,
            pid=process.pid,
            started_at=now,
            config={
                "class_path": class_path,
                "method": method,
                "parameters": parameters,
            },
            process=process,
            spawner=self,
            last_heartbeat=now,
            started_monotonic=monotonic_now,
            last_heartbeat_monotonic=monotonic_now,
        )
        if exit_code is not None:
            info.exit_code = exit_code
        return info

    def _build_early_exit_detail(
        self,
        process: subprocess.Popen[bytes],
        status: int,
    ) -> str:
        """Build detail suffix for a process that exited immediately.

        Args:
            process: Subprocess handle.
            status: Exit code.

        Returns:
            Detail suffix string for error messages.
        """
        stdout_msg = ""
        stderr_msg = ""
        if self._capture_output:
            stdout, stderr = process.communicate()
            stdout_msg = stdout.decode().strip() if stdout else ""
            stderr_msg = stderr.decode().strip() if stderr else ""
        detail_parts = [part for part in [stdout_msg, stderr_msg] if part]
        detail_suffix = f": {' '.join(detail_parts)}" if detail_parts else ""
        if not self._capture_output and detail_suffix == "" and status != 0:
            detail_suffix = "; see console output for details"
        return detail_suffix

    def _launch_subprocess(
        self,
        cmd: list[str],
        environment: dict[str, str] | None = None,
        *,
        backtest: bool = False,
    ) -> subprocess.Popen[bytes]:
        """Create and start a subprocess with platform-appropriate settings.

        Args:
            cmd: Command list for subprocess.Popen.
            environment: Explicit environment for a restricted child, or None
                to preserve native parent-environment inheritance.
            backtest: Use the native session flag without a Python pre-exec callback.

        Returns:
            Started Popen handle.
        """
        preexec_fn: Callable[[], None] | None = _preexec_setsid
        creation_flags = CREATE_NEW_PROCESS_GROUP if IS_WINDOWS else 0
        stdout_stream: int | None = subprocess.PIPE if self._capture_output else None
        stderr_stream: int | None = subprocess.PIPE if self._capture_output else None
        if backtest:
            if environment is None:
                raise ValueError("The managed backtest worker requires an explicit environment")
            return subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=None,
                stdin=subprocess.DEVNULL,
                creationflags=creation_flags,
                start_new_session=not IS_WINDOWS,
                env=environment,
            )
        if environment is not None:
            return subprocess.Popen(
                cmd,
                stdout=stdout_stream,
                stderr=stderr_stream,
                preexec_fn=preexec_fn,
                creationflags=creation_flags,
                env=environment,
            )
        return subprocess.Popen(
            cmd,
            stdout=stdout_stream,
            stderr=stderr_stream,
            preexec_fn=preexec_fn,
            creationflags=creation_flags,
        )

    def _register_spawned_process(
        self,
        name: str,
        class_path: str,
        method: str,
        parameters: dict[str, Any],
        process: subprocess.Popen[bytes],
        exit_code: int | None = None,
    ) -> ProcessInstanceInfo:
        """Build process info, store it in the registry, and return it.

        Args:
            name: Process name.
            class_path: Fully qualified class path.
            method: Entry method name.
            parameters: Constructor parameters dict.
            process: Subprocess handle.
            exit_code: Optional exit code if process already exited.

        Returns:
            Registered ProcessInstanceInfo.
        """
        info = self._build_process_info(
            name, class_path, method, parameters, process, exit_code=exit_code
        )
        self.processes[name] = info
        return info

    async def spawn_backtest(
        self, config: ProcessConfigModel, *, db_url: str
    ) -> ProcessInstanceInfo:
        """Spawn a managed backtest without blocking the server's event loop.

        Args:
            config: Backtest runner definition and associated run ID.
            db_url: Database URL of the server handling the run.

        Returns:
            The registered subprocess handle.
        """
        if (config.class_path, config.method) != (BACKTEST_RUNNER_CLASS, "start"):
            raise ValueError("The managed backtest worker requires the backtest runner")
        run_public_id = config.parameters.get("run_public_id")
        if not isinstance(run_public_id, str) or not run_public_id:
            raise ValueError("The managed backtest worker requires a run_public_id")
        database = make_url(db_url)
        if database.get_backend_name() == "sqlite" and (
            not database.database
            or database.database == ":memory:"
            or database.query.get("mode") == "memory"
        ):
            raise ValueError("Managed backtests require file-backed SQLite or PostgreSQL")
        parameters = {"run_public_id": run_public_id}
        command = _build_process_command(
            config.name,
            config.class_path,
            config.method,
            parameters,
            role=ProcessRoleEnum.BACKTEST,
        )
        worker_url = database.update_query_dict({"plugin": BACKTEST_POOL_PLUGIN}, append=True)
        environment = _build_backtest_environment(worker_url.render_as_string(hide_password=False))
        launch = asyncio.create_task(
            asyncio.to_thread(self._launch_subprocess, command, environment, backtest=True)
        )
        try:
            process = await asyncio.shield(launch)
        except asyncio.CancelledError:
            cleanup = asyncio.create_task(self._discard_cancelled_backtest_spawn(launch))
            while not cleanup.done():
                with contextlib.suppress(asyncio.CancelledError):
                    await asyncio.shield(cleanup)
            raise
        return self._register_spawned_process(
            config.name, config.class_path, config.method, parameters, process
        )

    @staticmethod
    async def _discard_cancelled_backtest_spawn(
        launch: asyncio.Future[subprocess.Popen[bytes]],
    ) -> None:
        """Stop an unregistered child if its caller left during the OS launch."""
        try:
            process = await launch
        except Exception:
            return
        try:
            await asyncio.to_thread(ProcessSpawnerService.stop_backtest, process)
        except Exception as exc:
            logger.warning("Could not reap abandoned backtest worker ({})", type(exc).__name__)
        finally:
            if process.stdout is not None:
                process.stdout.close()

    @staticmethod
    def stop_backtest(process: subprocess.Popen[bytes]) -> None:
        """Stop and reap a managed child, including the Windows venv interpreter.

        Args:
            process: Handle of the managed worker to stop.
        """
        if process.poll() is not None:
            return
        children: list[psutil.Process] = []
        if IS_WINDOWS:
            with contextlib.suppress(psutil.NoSuchProcess):
                children = psutil.Process(process.pid).children(recursive=True)
            for child in children:
                with contextlib.suppress(psutil.NoSuchProcess):
                    child.kill()
        with contextlib.suppress(ProcessLookupError):
            process.kill()
        process.wait(timeout=2)
        if children and psutil.wait_procs(children, timeout=2)[1]:
            raise TimeoutError("Backtest interpreter did not exit")

    def spawn(
        self,
        name: str,
        class_path: str,
        method: str,
        parameters: dict[str, Any],
        template_name: str | None = None,
        role: ProcessRoleEnum | None = None,
    ) -> ProcessInstanceInfo:
        """Spawn a new subprocess.

        Validates the class path, builds the command, and starts
        the subprocess in a new process group. Register immediate
        EX_TEMPFAIL exits so the watchdog owns their retry backoff.

        Args:
            name: Unique process identifier.
            class_path: Fully qualified class path to instantiate.
            method: Method to call on the instantiated class.
            parameters: Constructor parameters dict.
            template_name: Optional source-template registry name for
                class resolution (function-local class_paths).
            role: Process role used to select role-specific runner services.

        Returns:
            ProcessInstanceInfo with subprocess details.

        Raises:
            RuntimeError: If process already exists or fails to start.
        """
        if name in self.processes:
            raise RuntimeError(f"Process '{name}' already exists")
        logger.info(f"Spawning process '{name}' (class: {class_path}, method: {method})")
        self._validate_class_path(name, class_path, template_name)
        cmd = _build_process_command(name, class_path, method, parameters, template_name, role)
        if is_delegate_config(name, template_name):
            model_alias = cast(str, parameters["model_alias"])
            process = self._launch_subprocess(cmd, _build_delegate_environment(model_alias))
        else:
            process = self._launch_subprocess(cmd)
        time.sleep(0.1)
        status = process.poll()
        if status is None:
            info = self._register_spawned_process(name, class_path, method, parameters, process)
            logger.info(f"Process '{name}' spawned with PID {info.pid}")
            return info
        if status in (0, EX_TEMPFAIL):
            logger.info("Process '{}' exited immediately after start", name)
            return self._register_spawned_process(
                name, class_path, method, parameters, process, exit_code=status
            )
        detail_suffix = self._build_early_exit_detail(process, status)
        raise RuntimeError(f"Process '{name}' failed to start (exit code: {status}){detail_suffix}")

    @staticmethod
    def _send_signal_to_process(
        process: subprocess.Popen[bytes],
        sig: int,
        name: str,
        *,
        force: bool = False,
    ) -> None:
        """Send a signal to a process or its process group.

        On POSIX, sends to the process group. On Windows, sends
        directly to the process. Falls back to process.terminate()
        or process.kill() on OSError.

        Args:
            process: Subprocess handle.
            sig: Signal number to send.
            name: Process name for logging.
            force: If True, use kill() instead of graceful termination.
        """
        try:
            if IS_WINDOWS:
                if force:
                    process.kill()
                else:
                    process.send_signal(CTRL_BREAK_EVENT)
            else:
                assert _posix_killpg is not None
                assert _posix_getpgid is not None
                _posix_killpg(_posix_getpgid(process.pid), sig)
        except OSError as e:
            fallback_name = "kill" if force else "terminate"
            logger.debug(
                f"Signal {sig} failed for '{name}': {e}, falling back to {fallback_name}()"
            )
            if force:
                process.kill()
            else:
                process.terminate()

    def _wait_for_graceful_exit(
        self,
        name: str,
        info: ProcessInstanceInfo,
        timeout: float,
    ) -> bool:
        """Wait for process to exit gracefully within timeout.

        Args:
            name: Process name for logging.
            info: Process info with subprocess handle.
            timeout: Seconds to wait.

        Returns:
            True if process exited within timeout, False otherwise.
        """
        process = info.process
        t0 = time.monotonic()
        while time.monotonic() - t0 < timeout:
            if process.poll() is not None:
                info.exit_code = process.returncode
                logger.info(
                    f"Process '{name}' terminated gracefully (exit code: {process.returncode})"
                )
                return True
            time.sleep(0.1)
        return False

    def terminate(self, name: str, timeout: float | None = None) -> bool:
        """Terminate a process gracefully.

        First sends SIGTERM (or CTRL_BREAK on Windows), waits for
        graceful shutdown, then sends SIGKILL if timeout exceeded.

        Args:
            name: Process name to terminate.
            timeout: Seconds to wait for graceful shutdown.
                Defaults to _shutdown_timeout (10s).

        Returns:
            True if process was terminated, False if not found.

        Raises:
            TimeoutError: If process could not be killed.
        """
        if name not in self.processes:
            logger.warning(f"Process '{name}' not found")
            return False
        info = self.processes[name]
        process = info.process
        if process.poll() is not None:
            logger.info(f"Process '{name}' already dead (exit code: {process.returncode})")
            info.exit_code = process.returncode
            return True
        effective_timeout = self._shutdown_timeout if timeout is None else timeout
        logger.info(f"Terminating process '{name}' (PID: {info.pid})")
        self._send_signal_to_process(process, signal.SIGTERM, name)
        if self._wait_for_graceful_exit(name, info, effective_timeout):
            return True
        logger.warning(
            f"Process '{name}' didn't stop within {effective_timeout}s, force killing (SIGKILL)"
        )
        self._send_signal_to_process(process, SIGKILL_SIGNAL, name, force=True)
        try:
            process.wait(timeout=2.0)
        except subprocess.TimeoutExpired:
            raise TimeoutError(f"Process '{name}' (PID: {info.pid}) could not be killed") from None
        info.exit_code = process.returncode
        logger.info(f"Process '{name}' force killed (exit code: {process.returncode})")
        return True

    def get_status(self, name: str) -> SpawnerStatusSnapshot:
        """Get status information for a process.

        Args:
            name: Process name to query.

        Returns:
            SpawnerStatusSnapshot with running state, pid, uptime,
            exit_code (if terminated), and heartbeat info.
        """
        if name not in self.processes:
            return SpawnerStatusSnapshot(
                name=name,
                running=False,
                error="Process not found",
            )
        info = self.processes[name]
        is_alive = info.process.poll() is None
        now = datetime.now(UTC)
        now_monotonic = time.monotonic()
        uptime_seconds = (
            now_monotonic - info.started_monotonic
            if info.started_monotonic is not None
            else max(0.0, (now - info.started_at).total_seconds())
        )
        snapshot = SpawnerStatusSnapshot(
            name=name,
            running=is_alive,
            pid=info.pid,
            started_at=info.started_at.isoformat(),
            uptime_seconds=uptime_seconds,
        )
        if not is_alive:
            snapshot.exit_code = info.process.returncode
            snapshot.stopped_at = now.isoformat()
        if info.last_heartbeat:
            snapshot.last_heartbeat = info.last_heartbeat.isoformat()
            snapshot.heartbeat_age_seconds = (
                now_monotonic - info.last_heartbeat_monotonic
                if info.last_heartbeat_monotonic is not None
                else max(0.0, (now - info.last_heartbeat).total_seconds())
            )
        return snapshot

    def cleanup(self, name: str) -> None:
        """Clean up resources for a terminated process.

        Terminates if still running and removes from registry.

        Args:
            name: Process name to clean up.
        """
        if name in self.processes:
            info = self.processes[name]
            if info.process.poll() is None:
                logger.warning(f"Process '{name}' still alive during cleanup, terminating")
                self.terminate(name)
            del self.processes[name]
            logger.debug(f"Process '{name}' cleaned up")

    def cleanup_all(self) -> None:
        """Terminate and clean up all managed processes.

        Iterates through all processes and terminates/cleans each.
        Continues on errors to ensure all processes are attempted.
        """
        logger.info(f"Cleaning up {len(self.processes)} processes")
        for name in tuple(self.processes):
            try:
                self.terminate(name)
                self.cleanup(name)
            except Exception as e:
                logger.error(f"Error cleaning up process '{name}': {e}")

    def list_processes(self) -> list[SpawnerStatusSnapshot]:
        """List status of all managed processes.

        Returns:
            List of SpawnerStatusSnapshot for each process.
        """
        return [self.get_status(name) for name in self.processes]
