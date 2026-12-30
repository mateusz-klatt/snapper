"""Resource limits installed in an isolated backtest subprocess."""

import contextlib
import ctypes
import importlib
import os
import signal
import sys
from threading import Thread
from typing import Final
from typing import Protocol
from typing import cast

import psutil
from loguru import logger
from sqlalchemy.dialects import plugins
from sqlalchemy.engine import URL
from sqlalchemy.engine import CreateEnginePlugin
from sqlalchemy.pool import AsyncAdaptedQueuePool
from sqlalchemy.pool import Pool
from sqlalchemy.pool import QueuePool

from snapper.core.types import ProcessRoleEnum

BACKTEST_WORKER_MAX_MEMORY_BYTES: Final[int] = 2 * 1024**3
BACKTEST_WORKER_WALL_TIMEOUT_S: Final[int] = 30 * 60
BACKTEST_WORKER_PARENT_EXIT_CODE: Final[int] = 81
BACKTEST_RUNNER_CLASS: Final[str] = "snapper.application.backtest.runner.BacktestRunnerProcess"
BACKTEST_POOL_PLUGIN: Final[str] = "snapper_backtest_pool"
_PARENT_PID_ENV: Final[str] = "SNAPPER_BACKTEST_PARENT_PID"
_LINUX_PR_SET_PDEATHSIG: Final[int] = 1
_LOW_NICE: Final[int] = 10
_PROCESS_CREATION_EVENTS = frozenset(
    {
        "_winapi.CreateProcess",
        "os.exec",
        "os.fork",
        "os.forkpty",
        "os.posix_spawn",
        "os.spawn",
        "os.startfile",
        "os.startfile/2",
        "os.system",
        "subprocess.Popen",
    }
)


class _ResourceModule(Protocol):
    """The process memory limit interface available on Linux."""

    RLIMIT_AS: int
    RLIM_INFINITY: int

    def getrlimit(self, resource_id: int) -> tuple[int, int]:
        """Read the current soft and hard limits."""

    def setrlimit(self, resource_id: int, limits: tuple[int, int]) -> None:
        """Install the soft and hard limits."""


class BacktestPoolPlugin(CreateEnginePlugin):
    """Bound queue pools on worker URLs, including synchronous symbol lookups."""

    def update_url(self, url: URL) -> URL:
        """Return the SQLAlchemy URL after framework-level plugin options are removed.

        Args:
            url: Database URL prepared by SQLAlchemy.

        Returns:
            The input URL. This plugin adds no dialect options.
        """
        return url

    def handle_pool_kwargs(self, pool_cls: type[Pool], pool_args: dict[str, object]) -> None:
        """Cap async pools at two connections and sync pools at one.

        Args:
            pool_cls: SQLAlchemy's pool type for this database and driver.
            pool_args: Mutable arguments to the pool constructor.
        """
        if issubclass(pool_cls, QueuePool):
            pool_args.update(
                pool_size=2 if issubclass(pool_cls, AsyncAdaptedQueuePool) else 1,
                max_overflow=0,
            )


def _lower_priority(process: psutil.Process) -> None:
    """Yield CPU time to other processes while respecting a lower inherited priority."""
    try:
        priority = process.nice()
        if sys.platform == "win32":
            if priority not in (psutil.BELOW_NORMAL_PRIORITY_CLASS, psutil.IDLE_PRIORITY_CLASS):
                process.nice(psutil.BELOW_NORMAL_PRIORITY_CLASS)
        elif priority < _LOW_NICE:
            process.nice(_LOW_NICE)
    except (OSError, psutil.Error) as exc:
        logger.warning("Could not lower backtest worker CPU priority: {}", exc)


def _apply_linux_limits() -> None:
    """Constrain virtual memory and wall time in the kernel on Linux."""
    resource = cast(_ResourceModule, importlib.import_module("resource"))
    soft, hard = resource.getrlimit(resource.RLIMIT_AS)
    candidates = (BACKTEST_WORKER_MAX_MEMORY_BYTES, soft, hard)
    ceiling = min(bound for bound in candidates if bound != resource.RLIM_INFINITY)
    resource.setrlimit(resource.RLIMIT_AS, (ceiling, ceiling))
    signal.signal(signal.SIGALRM, signal.SIG_DFL)
    signal.setitimer(signal.ITIMER_REAL, BACKTEST_WORKER_WALL_TIMEOUT_S)


def _kill_when_linux_parent_exits(parent_pid: int) -> None:
    """Let the kernel stop the worker and check for death before registration."""
    libc = ctypes.CDLL(None, use_errno=True)
    result = libc.prctl(
        _LINUX_PR_SET_PDEATHSIG,
        ctypes.c_ulong(signal.SIGKILL),
        ctypes.c_ulong(0),
        ctypes.c_ulong(0),
        ctypes.c_ulong(0),
    )
    if result != 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))
    if os.getppid() != parent_pid:
        os._exit(BACKTEST_WORKER_PARENT_EXIT_CODE)


def _exit_when_parent_exits(parent: psutil.Process) -> None:
    """Stop a worker after its parent exits on platforms without PDEATHSIG."""
    with contextlib.suppress(psutil.NoSuchProcess, psutil.AccessDenied):
        parent.wait()
    os._exit(BACKTEST_WORKER_PARENT_EXIT_CODE)


def _tie_worker_to_parent(process: psutil.Process) -> None:
    """Watch the server and any Python launcher that is the immediate parent."""
    expected_pid = os.getenv(_PARENT_PID_ENV)
    if expected_pid is None:
        return
    parent_pid = int(expected_pid)
    if sys.platform == "linux":
        _kill_when_linux_parent_exits(parent_pid)
        return
    direct_parent = process.parent()
    if direct_parent is None:
        os._exit(BACKTEST_WORKER_PARENT_EXIT_CODE)
    server = direct_parent
    while server.pid != parent_pid:
        ancestor = server.parent()
        if ancestor is None:
            os._exit(BACKTEST_WORKER_PARENT_EXIT_CODE)
        server = ancestor
    for parent in {direct_parent, server}:
        Thread(target=_exit_when_parent_exits, args=(parent,), daemon=True).start()


def configure_backtest_worker(role: object) -> None:
    """Apply process-local backtest limits before importing or running its target.

    The launcher also supervises elapsed time and RSS, including on platforms
    where Python cannot configure Linux process resource limits.

    Args:
        role: The process role from the launch configuration.
    """
    if role != ProcessRoleEnum.BACKTEST.value:
        return
    process = psutil.Process()
    _tie_worker_to_parent(process)
    _lower_priority(process)
    plugins.register(BACKTEST_POOL_PLUGIN, __name__, "BacktestPoolPlugin")
    if sys.platform == "linux":
        _apply_linux_limits()


def prevent_worker_process_creation(event: str, _args: tuple[object, ...]) -> None:
    """Reject Python process launches from managed strategy code.

    Args:
        event: Name of the Python audit event.
        _args: Arguments supplied by the Python audit event.
    """
    if event in _PROCESS_CREATION_EVENTS:
        raise PermissionError("A managed backtest cannot launch another process")
