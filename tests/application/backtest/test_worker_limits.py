"""Tests for the isolated backtest worker resource limits."""

import errno
import os
from types import SimpleNamespace
from unittest.mock import Mock

import psutil
import pytest
from sqlalchemy import create_engine
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool
from sqlalchemy.pool import QueuePool

from snapper.application.backtest import worker_limits


def test_other_roles_keep_inherited_limits(monkeypatch: pytest.MonkeyPatch) -> None:
    """Generic process roles do not construct the worker resource controller.

    Given: A strategy role and a launch without role metadata.
    When: The subprocess applies its role policy.
    Then: Neither launch creates a backtest resource controller.

    Args:
        monkeypatch: Fixture for temporary runtime patches.
    """
    process = Mock()
    monkeypatch.setattr(worker_limits.psutil, "Process", process)
    worker_limits.configure_backtest_worker("strategy")
    worker_limits.configure_backtest_worker(None)
    process.assert_not_called()


def test_audit_policy_blocks_process_creation_only() -> None:
    """Allow ordinary worker operations while rejecting process launches.

    Given: The audit policy of a backtest worker.
    When: A file is opened and a process is launched.
    Then: Only the process launch is refused.
    """
    worker_limits.prevent_worker_process_creation("open", ())
    with pytest.raises(PermissionError, match="cannot launch another process"):
        worker_limits.prevent_worker_process_creation("subprocess.Popen", ())


@pytest.mark.parametrize("platform", ["linux", "win32"])
def test_backtest_bootstrap_restricts_pool(monkeypatch: pytest.MonkeyPatch, platform: str) -> None:
    """Every backtest worker caps its pool and supports parent lifetime binding.

    Given: A backtest inheriting a large database pool.
    When: The worker configures its resources on Linux or Windows.
    Then: It shrinks the pool and applies the platform's priority and parent policy.

    Args:
        monkeypatch: Fixture for temporary runtime patches.
        platform: Worker operating system under test.
    """
    process = Mock()
    tie_worker_to_parent = Mock()
    lower_priority = Mock()
    apply_linux_limits = Mock()
    monkeypatch.setattr(worker_limits, "sys", SimpleNamespace(platform=platform))
    monkeypatch.setattr(worker_limits.psutil, "Process", Mock(return_value=process))
    monkeypatch.setattr(worker_limits, "_tie_worker_to_parent", tie_worker_to_parent)
    monkeypatch.setattr(worker_limits, "_lower_priority", lower_priority)
    monkeypatch.setattr(worker_limits, "_apply_linux_limits", apply_linux_limits)
    register = Mock()
    monkeypatch.setattr(worker_limits.plugins, "register", register)

    worker_limits.configure_backtest_worker("backtest")

    register.assert_called_once_with(
        worker_limits.BACKTEST_POOL_PLUGIN, worker_limits.__name__, "BacktestPoolPlugin"
    )
    tie_worker_to_parent.assert_called_once_with(process)
    lower_priority.assert_called_once_with(process)
    assert apply_linux_limits.call_count == int(platform == "linux")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "database", ["sqlite+aiosqlite:///unused.sqlite", "postgresql+asyncpg://localhost/unused"]
)
async def test_worker_url_caps_queue_pool(database: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Apply the same worker pool cap to file-backed SQLite and PostgreSQL URLs.

    Given: The application repository builds an engine for a managed worker URL.
    When: SQLAlchemy instantiates its pool without connecting to the database.
    Then: The async pool has two slots, the sync pool one and neither permits overflow.

    Args:
        database: Database URL exercised by the test.
        monkeypatch: Fixture for temporary runtime patches.
    """
    monkeypatch.setattr(worker_limits.plugins, "impls", worker_limits.plugins.impls.copy())
    plugin = worker_limits.BACKTEST_POOL_PLUGIN
    worker_limits.plugins.register(plugin, worker_limits.__name__, "BacktestPoolPlugin")
    engine = create_async_engine(f"{database}?plugin={plugin}", pool_size=8, max_overflow=5)
    sync_engine = create_engine(f"sqlite:///unused.sqlite?plugin={plugin}")
    try:
        assert isinstance(engine.pool, QueuePool)
        assert (engine.pool.size(), engine.pool._max_overflow) == (2, 0)
        assert isinstance(sync_engine.pool, QueuePool)
        assert (sync_engine.pool.size(), sync_engine.pool._max_overflow) == (1, 0)
        no_pool_engine = create_engine(f"sqlite://?plugin={plugin}", poolclass=NullPool)
        try:
            assert isinstance(no_pool_engine.pool, NullPool)
        finally:
            no_pool_engine.dispose()
    finally:
        await engine.dispose()
        sync_engine.dispose()


@pytest.mark.parametrize(
    ("platform", "priority", "new_priority"),
    [("linux", 0, 10), ("linux", 15, None), ("win32", 32, 16384), ("win32", 64, None)],
)
def test_priority_never_increases(
    monkeypatch: pytest.MonkeyPatch, platform: str, priority: int, new_priority: int | None
) -> None:
    """Lower high priorities and retain inherited priorities already below normal.

    Given: A worker with normal or reduced priority on Linux or Windows.
    When: The worker applies its CPU-priority policy.
    Then: Normal priority is reduced and existing lower priority is kept.

    Args:
        monkeypatch: Fixture for temporary runtime patches.
        platform: Worker operating system under test.
        priority: Inherited priority of the worker.
        new_priority: Priority expected after adjustment, if any.
    """
    process = Mock()
    process.nice.return_value = priority
    monkeypatch.setattr(worker_limits, "sys", SimpleNamespace(platform=platform))
    monkeypatch.setattr(worker_limits.psutil, "BELOW_NORMAL_PRIORITY_CLASS", 16384, raising=False)
    monkeypatch.setattr(worker_limits.psutil, "IDLE_PRIORITY_CLASS", 64, raising=False)
    worker_limits._lower_priority(process)
    assert [call.args for call in process.nice.call_args_list] == (
        [()] if new_priority is None else [(), (new_priority,)]
    )


def test_priority_permission_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """Warn when the OS disallows changing priority.

    Given: A process handle that raises AccessDenied while reading priority.
    When: The worker applies its CPU-priority policy.
    Then: It logs the OS refusal.

    Args:
        monkeypatch: Fixture for temporary runtime patches.
    """
    process = Mock()
    process.nice.side_effect = psutil.AccessDenied(123)
    warning = Mock()
    monkeypatch.setattr(worker_limits, "logger", SimpleNamespace(warning=warning))
    worker_limits._lower_priority(process)
    warning.assert_called_once()


@pytest.mark.parametrize(("soft", "hard"), [(-1, -1), (1024, 2048), (4096, 4096)])
def test_linux_limits_preserve_stricter_inherited_bound(
    monkeypatch: pytest.MonkeyPatch, soft: int, hard: int
) -> None:
    """Install kernel limits without relaxing a stricter inherited cap.

    Given: A Linux process with optional inherited address-space limits.
    When: The worker installs its new memory and wall-time limits.
    Then: It preserves the stricter memory bound and arms the wall timer.

    Args:
        monkeypatch: Fixture for temporary runtime patches.
        soft: Inherited soft address-space limit.
        hard: Inherited hard address-space limit.
    """
    resource = SimpleNamespace(
        RLIM_INFINITY=-1,
        RLIMIT_AS=9,
        getrlimit=Mock(return_value=(soft, hard)),
        setrlimit=Mock(),
    )
    timers = SimpleNamespace(SIGALRM=14, SIG_DFL=0, ITIMER_REAL=0, signal=Mock(), setitimer=Mock())
    monkeypatch.setattr(
        worker_limits, "importlib", SimpleNamespace(import_module=Mock(return_value=resource))
    )
    monkeypatch.setattr(worker_limits, "signal", timers)
    worker_limits._apply_linux_limits()
    expected = soft if soft != -1 else worker_limits.BACKTEST_WORKER_MAX_MEMORY_BYTES
    resource.setrlimit.assert_called_once_with(9, (expected, expected))
    timers.signal.assert_called_once_with(14, 0)
    timers.setitimer.assert_called_once_with(0, worker_limits.BACKTEST_WORKER_WALL_TIMEOUT_S)


@pytest.mark.parametrize(("prctl_result", "parent_pid"), [(0, 123), (0, 1), (-1, 123)])
def test_linux_parent_death_registration(
    monkeypatch: pytest.MonkeyPatch, prctl_result: int, parent_pid: int
) -> None:
    """Handle registration failure and detect a parent lost before registration.

    Given: Linux parent-death registration with a live parent, a lost parent or an OS error.
    When: The worker sets its parent-death signal.
    Then: It retains the signal for a live parent, exits on a lost parent and reports OS errors.

    Args:
        monkeypatch: Fixture for temporary runtime patches.
        prctl_result: Return code from registering the Linux parent-death signal.
        parent_pid: Parent identity observed or configured by the test.
    """
    libc = SimpleNamespace(prctl=Mock(return_value=prctl_result))
    exit_process = Mock(side_effect=SystemExit(worker_limits.BACKTEST_WORKER_PARENT_EXIT_CODE))
    monkeypatch.setattr(worker_limits.ctypes, "CDLL", Mock(return_value=libc))
    monkeypatch.setattr(worker_limits.ctypes, "get_errno", Mock(return_value=errno.EINVAL))
    monkeypatch.setattr(worker_limits, "signal", SimpleNamespace(SIGKILL=9))
    monkeypatch.setattr(worker_limits.os, "getppid", Mock(return_value=parent_pid))
    monkeypatch.setattr(worker_limits.os, "_exit", exit_process)

    if prctl_result == -1:
        with pytest.raises(OSError, match=os.strerror(errno.EINVAL)):
            worker_limits._kill_when_linux_parent_exits(123)
    elif parent_pid != 123:
        with pytest.raises(SystemExit) as exc_info:
            worker_limits._kill_when_linux_parent_exits(123)
        assert exc_info.value.code == worker_limits.BACKTEST_WORKER_PARENT_EXIT_CODE
    else:
        worker_limits._kill_when_linux_parent_exits(123)
        exit_process.assert_not_called()
    libc.prctl.assert_called_once()


def test_parent_binding_is_optional(monkeypatch: pytest.MonkeyPatch) -> None:
    """Direct entry-point calls without parent metadata do not get a watcher.

    Given: A launch without an expected server PID.
    When: The worker starts its parent-lifetime setup.
    Then: It does not look up a parent process.

    Args:
        monkeypatch: Fixture for temporary runtime patches.
    """
    monkeypatch.delenv("SNAPPER_BACKTEST_PARENT_PID", raising=False)
    process = Mock()
    worker_limits._tie_worker_to_parent(process)
    process.parent.assert_not_called()


def test_linux_uses_kernel_parent_binding(monkeypatch: pytest.MonkeyPatch) -> None:
    """Forward the server PID to the Linux kernel binding.

    Given: A Linux worker with an expected server PID.
    When: The worker starts its parent-lifetime setup.
    Then: The kernel binding receives that PID.

    Args:
        monkeypatch: Fixture for temporary runtime patches.
    """
    apply_binding = Mock()
    monkeypatch.setenv("SNAPPER_BACKTEST_PARENT_PID", "123")
    monkeypatch.setattr(worker_limits, "sys", SimpleNamespace(platform="linux"))
    monkeypatch.setattr(worker_limits, "_kill_when_linux_parent_exits", apply_binding)
    worker_limits._tie_worker_to_parent(Mock())
    apply_binding.assert_called_once_with(123)


@pytest.mark.parametrize("parent_pid", [None, 42, 123])
def test_portable_parent_binding(monkeypatch: pytest.MonkeyPatch, parent_pid: int | None) -> None:
    """Watch the real parent and stop immediately when it has already disappeared.

    Given: A Windows worker that can or cannot reach the expected server PID.
    When: The worker binds its lifetime to the server.
    Then: It watches a known parent or exits when the expected server is missing.

    Args:
        monkeypatch: Fixture for temporary runtime patches.
        parent_pid: Parent identity observed or configured by the test.
    """
    parent = Mock(pid=parent_pid) if parent_pid is not None else None
    if parent is not None:
        parent.parent.return_value = None
    process = Mock()
    process.parent.return_value = parent
    watcher = Mock()
    exit_process = Mock(side_effect=SystemExit(worker_limits.BACKTEST_WORKER_PARENT_EXIT_CODE))
    monkeypatch.setenv("SNAPPER_BACKTEST_PARENT_PID", "123")
    monkeypatch.setattr(worker_limits, "sys", SimpleNamespace(platform="win32"))
    monkeypatch.setattr(worker_limits, "Thread", watcher)
    monkeypatch.setattr(worker_limits.os, "_exit", exit_process)

    if parent_pid == 123:
        worker_limits._tie_worker_to_parent(process)
        watcher.assert_called_once_with(
            target=worker_limits._exit_when_parent_exits, args=(parent,), daemon=True
        )
        watcher.return_value.start.assert_called_once_with()
        exit_process.assert_not_called()
    else:
        with pytest.raises(SystemExit) as exc_info:
            worker_limits._tie_worker_to_parent(process)
        assert exc_info.value.code == worker_limits.BACKTEST_WORKER_PARENT_EXIT_CODE
        watcher.assert_not_called()


def test_portable_parent_binding_handles_venv_launcher(monkeypatch: pytest.MonkeyPatch) -> None:
    """Watch both the Windows virtual environment redirector and the server.

    Given: A Windows child launched through a virtual-environment redirector.
    When: The worker traces its ancestry to the server.
    Then: It starts separate watchers for the redirector and the server.

    Args:
        monkeypatch: Fixture for temporary runtime patches.
    """
    server = Mock(pid=123)
    launcher = Mock(pid=456)
    launcher.parent.return_value = server
    process = Mock()
    process.parent.return_value = launcher
    watcher = Mock()
    monkeypatch.setenv("SNAPPER_BACKTEST_PARENT_PID", "123")
    monkeypatch.setattr(worker_limits, "sys", SimpleNamespace(platform="win32"))
    monkeypatch.setattr(worker_limits, "Thread", watcher)

    worker_limits._tie_worker_to_parent(process)

    assert {call.kwargs["args"][0] for call in watcher.call_args_list} == {launcher, server}
    assert watcher.return_value.start.call_count == 2


@pytest.mark.parametrize("disappeared", [False, True])
def test_portable_parent_watcher_exits_worker(
    monkeypatch: pytest.MonkeyPatch, disappeared: bool
) -> None:
    """Stop the worker even if the tracked parent exited before the watch began.

    Given: A Windows parent that exits normally or disappears before waiting.
    When: The watcher waits for that process.
    Then: The worker exits with the parent-death status.

    Args:
        monkeypatch: Fixture for temporary runtime patches.
        disappeared: Whether the watched process disappears while the worker waits.
    """
    parent = Mock()
    if disappeared:
        parent.wait.side_effect = psutil.NoSuchProcess(123)
    exit_process = Mock(side_effect=SystemExit(worker_limits.BACKTEST_WORKER_PARENT_EXIT_CODE))
    monkeypatch.setattr(worker_limits.os, "_exit", exit_process)
    with pytest.raises(SystemExit) as exc_info:
        worker_limits._exit_when_parent_exits(parent)
    assert exc_info.value.code == worker_limits.BACKTEST_WORKER_PARENT_EXIT_CODE
