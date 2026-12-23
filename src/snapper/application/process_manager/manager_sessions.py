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
import importlib
import os
from collections.abc import Iterator
from pathlib import Path
from typing import Final
from typing import Protocol
from typing import cast

SESSION_DIRECTORY: Final[Path] = Path("data/process-managers")
"""Directory of the lock files, relative to the working directory like the logs."""


class _PosixLockApi(Protocol):
    """Typed surface of ``fcntl``, which native Windows doesn't have."""

    LOCK_EX: int
    LOCK_NB: int

    def flock(self, descriptor: int, operation: int) -> None:
        """Apply one advisory lock operation to an open descriptor."""


def _lock_api() -> _PosixLockApi:
    """Load ``fcntl``, or raise ``ImportError`` where the platform has none."""
    return cast(_PosixLockApi, importlib.import_module("fcntl"))


class ManagerSession:
    """The lock that shows the other process managers that this one runs."""

    def __init__(self, session_id: str) -> None:
        """Prepare a session without a lock.

        Args:
            session_id: Session ID that this manager writes into its rows.
        """
        self._session_id = session_id
        self._descriptor: int | None = None

    def claim(self) -> None:
        """Lock the file of this session until the process ends.

        The file gets its final name only after it is locked. Otherwise a manager
        that starts at the same moment could take this one for dead.
        """
        if self._descriptor is not None:
            return
        fcntl = _lock_api()
        SESSION_DIRECTORY.mkdir(parents=True, exist_ok=True)
        unlocked = SESSION_DIRECTORY / f"{self._session_id}.new"
        descriptor = os.open(unlocked, os.O_CREAT | os.O_EXCL | os.O_RDWR, mode=0o644)
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        unlocked.rename(SESSION_DIRECTORY / f"{self._session_id}.lock")
        self._descriptor = descriptor


def dead_sessions() -> Iterator[str]:
    """Go through the sessions of dead process managers.

    A file is deleted when the caller asks for the next session. If the caller
    fails before that, the file stays for the next start of a manager.

    Yields:
        The session ID of one dead manager, which no other manager gets meanwhile.
    """
    fcntl = _lock_api()
    for path in sorted(SESSION_DIRECTORY.glob("*.lock")):
        with contextlib.suppress(OSError), path.open("r+b") as file:
            fcntl.flock(file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            yield path.stem
            path.unlink()
