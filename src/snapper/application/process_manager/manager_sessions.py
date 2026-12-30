"""Tell a dead process manager from one that still runs.

Several containers run a process manager on the same database. Each row of
``process_runs`` has the random session ID of the manager that wrote it, but that
doesn't say whether this manager still runs. So each manager locks a file that is
named after its session ID. The operating system frees the lock when the process
ends, even after a kill, and never before that. A file that somebody else can lock
therefore belongs to a dead manager.

The files lie in ``data``, which the containers of an installation share. A manager
on another computer or of an older version has no file here. Nobody can know whether
it still runs, so its rows have to stay as they are.
"""

import contextlib
import os
import sys
from collections.abc import Generator
from pathlib import Path
from typing import Final

from snapper.utils.file_lock import acquire_nonblocking_file_lock

SESSION_DIRECTORY: Final[Path] = Path("data/process-managers")
"""Directory of the lock files, relative to the working directory like the logs."""

_LOCK_SUFFIX: Final[str] = ".lock"
_PENDING_SUFFIX: Final[str] = ".new"
_READY_SUFFIX: Final[str] = ".ready"
CLI_BACKTEST_OWNER_PREFIX: Final[str] = "backtest-cli-"


def cli_backtest_sessions_directory() -> Path:
    """Keep CLI backtest locks out of process-manager session recovery.

    Returns:
        Shared directory dedicated to backtest ownership locks.
    """
    return SESSION_DIRECTORY / "backtests"


class ManagerSession:
    """The lock that shows the other process managers that this one runs."""

    def __init__(self, session_id: str, *, directory: Path | None = None) -> None:
        """Prepare a session without a lock.

        Args:
            session_id: Session ID that this manager writes into its rows.
            directory: Optional separate session namespace.
        """
        self._session_id = session_id
        self._directory = SESSION_DIRECTORY if directory is None else directory
        self._descriptor: int | None = None

    def claim(self) -> None:
        """Lock the file of this session until the process ends.

        On POSIX, the lock file gets its final ``.lock`` name only after it is
        locked. On Windows, an open file cannot be renamed, so the locked
        ``.lock`` file is published by creating a sibling ``.ready`` marker
        after the lock is held. Either way, a manager starting at the same
        moment is never taken for dead.
        """
        if self._descriptor is not None:
            return
        self._directory.mkdir(parents=True, exist_ok=True)
        if sys.platform == "win32":
            self._descriptor = self._claim_windows()
            return
        self._descriptor = self._claim_posix()

    def close(self) -> None:
        """Release liveness ownership and leave the marker for recovery."""
        if self._descriptor is not None:
            os.close(self._descriptor)
            self._descriptor = None

    def _claim_posix(self) -> int:
        """Create, lock, and atomically rename the session lock file on POSIX."""
        unlocked = self._directory / f"{self._session_id}{_PENDING_SUFFIX}"
        descriptor = os.open(unlocked, os.O_CREAT | os.O_EXCL | os.O_RDWR, mode=0o644)
        try:
            acquire_nonblocking_file_lock(descriptor)
            unlocked.rename(self._directory / f"{self._session_id}{_LOCK_SUFFIX}")
        except BaseException:
            os.close(descriptor)
            raise
        return descriptor

    def _claim_windows(self) -> int:
        """Create and lock ``.lock`` first, then publish ``.ready`` on Windows."""
        lock_path = self._directory / f"{self._session_id}{_LOCK_SUFFIX}"
        descriptor = os.open(lock_path, os.O_CREAT | os.O_EXCL | os.O_RDWR, mode=0o644)
        try:
            os.write(descriptor, b"\0")
            acquire_nonblocking_file_lock(descriptor)
            ready_path = self._directory / f"{self._session_id}{_READY_SUFFIX}"
            ready_path.write_bytes(b"")
        except BaseException:
            os.close(descriptor)
            raise
        return descriptor


def dead_sessions(directory: Path | None = None) -> Generator[str]:
    """Go through the sessions of dead process managers.

    A session marker is deleted only when the caller asks for the next session.
    If the caller fails before that, the marker stays for the next start of a
    manager.

    Args:
        directory: Optional separate session namespace to scan.

    Yields:
        The session ID of one dead manager, which no other manager gets meanwhile.
    """
    root = SESSION_DIRECTORY if directory is None else directory
    if sys.platform == "win32":
        yield from _dead_windows_sessions(root)
        return
    yield from _dead_posix_sessions(root)


def _dead_posix_sessions(directory: Path) -> Generator[str]:
    """Yield dead sessions on POSIX by locking each ``.lock`` file.

    Args:
        directory: Directory containing the published session locks.

    Yields:
        Dead session identifiers whose locks were acquired.
    """
    for path in sorted(directory.glob(f"*{_LOCK_SUFFIX}")):
        with contextlib.suppress(OSError), path.open("r+b") as file:
            acquire_nonblocking_file_lock(file.fileno())
            yield path.stem
            path.unlink()


def _dead_windows_sessions(directory: Path) -> Generator[str]:
    """Yield dead sessions on Windows by locking ``.lock`` for each ``.ready`` marker.

    Args:
        directory: Directory containing session locks and their ready markers.

    Yields:
        Dead session identifiers whose locks were acquired.
    """
    for ready_path in sorted(directory.glob(f"*{_READY_SUFFIX}")):
        lock_path = ready_path.with_suffix(_LOCK_SUFFIX)
        cleaned = False
        with contextlib.suppress(OSError), lock_path.open("r+b") as file:
            acquire_nonblocking_file_lock(file.fileno())
            yield ready_path.stem
            ready_path.unlink()
            cleaned = True
        if cleaned:
            with contextlib.suppress(OSError):
                lock_path.unlink()
