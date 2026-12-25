"""Cross-platform non-blocking exclusive file descriptor locks.

POSIX systems use advisory locks via ``fcntl.flock``. Native Windows uses
single-byte mandatory locks at offset 0 via ``msvcrt.locking``. In both cases
the operating system releases the lock automatically when the descriptor is
closed or the owning process terminates.
"""

import importlib
import os
import sys
from typing import Protocol
from typing import cast


class _WindowsLockApi(Protocol):
    """Typed surface of the deferred Windows byte-lock module."""

    LK_NBLCK: int
    LK_UNLCK: int

    def locking(self, descriptor: int, operation: int, length: int) -> None:
        """Lock or unlock one byte on an open descriptor."""


class _PosixLockApi(Protocol):
    """Typed surface of the deferred POSIX advisory-lock module."""

    LOCK_EX: int
    LOCK_NB: int
    LOCK_UN: int

    def flock(self, descriptor: int, operation: int) -> None:
        """Apply one advisory lock operation to an open descriptor."""


def acquire_nonblocking_file_lock(descriptor: int) -> None:
    """Acquire a platform-native non-blocking exclusive lock on ``descriptor``.

    Rewinds ``descriptor`` to byte 0 before locking so Windows byte-range locks
    always target byte 0 even after writing an initial sentinel byte.

    Args:
        descriptor: Open file descriptor for a readable/writable regular file
            containing at least one byte on Windows.

    Raises:
        OSError: When another open handle already holds the lock or the lock
            system call fails.
    """
    os.lseek(descriptor, 0, os.SEEK_SET)
    if sys.platform == "win32":
        msvcrt = cast(_WindowsLockApi, importlib.import_module("msvcrt"))
        msvcrt.locking(descriptor, msvcrt.LK_NBLCK, 1)
        return
    fcntl = cast(_PosixLockApi, importlib.import_module("fcntl"))
    fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)


def release_file_lock(descriptor: int) -> None:
    """Release a platform-native lock previously acquired on ``descriptor``.

    Args:
        descriptor: Open file descriptor currently holding the lock.
    """
    os.lseek(descriptor, 0, os.SEEK_SET)
    if sys.platform == "win32":
        msvcrt = cast(_WindowsLockApi, importlib.import_module("msvcrt"))
        msvcrt.locking(descriptor, msvcrt.LK_UNLCK, 1)
        return
    fcntl = cast(_PosixLockApi, importlib.import_module("fcntl"))
    fcntl.flock(descriptor, fcntl.LOCK_UN)
