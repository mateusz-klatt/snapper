"""Unit and native tests for cross-platform non-blocking file locks."""

import os
from pathlib import Path
from types import ModuleType

import pytest

from snapper.utils.file_lock import acquire_nonblocking_file_lock
from snapper.utils.file_lock import release_file_lock


def test_native_file_lock_blocks_second_handle_until_released(tmp_path: Path) -> None:
    """Native OS locks reject concurrent handles until released or closed.

    Given: A lock file containing one byte opened by two independent handles.
    When: The first handle acquires the lock, the second tries to lock, and
        the first then releases it.
    Then: The second handle raises OSError while locked and succeeds once
        released.
    """
    lock_path = tmp_path / "shared.lock"
    lock_path.write_bytes(b"\0")
    first = os.open(lock_path, os.O_RDWR)
    second = os.open(lock_path, os.O_RDWR)
    try:
        acquire_nonblocking_file_lock(first)
        with pytest.raises(OSError):
            acquire_nonblocking_file_lock(second)
        release_file_lock(first)
        acquire_nonblocking_file_lock(second)
        release_file_lock(second)
    finally:
        os.close(first)
        os.close(second)


def test_file_lock_posix_branch_uses_fcntl_nonblocking_flock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The POSIX branch rewinds to offset 0 and delegates to ``fcntl.flock``.

    Given: A Linux platform marker and a fake ``fcntl`` module.
    When: Acquire and release run on an open file descriptor positioned past 0.
    Then: The descriptor is rewound to 0 and ``LOCK_EX | LOCK_NB`` followed by
        ``LOCK_UN`` are passed to ``flock``.
    """
    recorded: list[tuple[int, int, int]] = []
    posix_api = ModuleType("fcntl")
    posix_api.LOCK_EX = 2
    posix_api.LOCK_NB = 4
    posix_api.LOCK_UN = 8

    def flock(descriptor: int, operation: int) -> None:
        """Record descriptor, current offset, and flock operation."""
        recorded.append((descriptor, os.lseek(descriptor, 0, os.SEEK_CUR), operation))

    posix_api.flock = flock
    monkeypatch.setattr("snapper.utils.file_lock.sys.platform", "linux")
    monkeypatch.setattr("snapper.utils.file_lock.importlib.import_module", lambda _name: posix_api)

    lock_path = tmp_path / "posix.lock"
    lock_path.write_bytes(b"\0")
    descriptor = os.open(lock_path, os.O_RDWR)
    try:
        os.lseek(descriptor, 1, os.SEEK_SET)
        acquire_nonblocking_file_lock(descriptor)
        os.lseek(descriptor, 1, os.SEEK_SET)
        release_file_lock(descriptor)
    finally:
        os.close(descriptor)
    assert recorded == [(descriptor, 0, 6), (descriptor, 0, 8)]


def test_file_lock_windows_branch_uses_msvcrt_single_byte_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The Windows branch rewinds to offset 0 and locks byte 0 via ``msvcrt``.

    Given: A ``win32`` platform marker and a fake ``msvcrt`` module.
    When: Acquire and release run on an open file descriptor positioned past 0.
    Then: The descriptor is rewound to 0 and ``LK_NBLCK`` followed by
        ``LK_UNLCK`` are invoked for 1 byte.
    """
    recorded: list[tuple[int, int, int, int]] = []
    windows_api = ModuleType("msvcrt")
    windows_api.LK_NBLCK = 11
    windows_api.LK_UNLCK = 12

    def locking(descriptor: int, operation: int, length: int) -> None:
        """Record descriptor, current offset, mode, and locked byte count."""
        recorded.append((descriptor, os.lseek(descriptor, 0, os.SEEK_CUR), operation, length))

    windows_api.locking = locking
    monkeypatch.setattr("snapper.utils.file_lock.sys.platform", "win32")
    monkeypatch.setattr(
        "snapper.utils.file_lock.importlib.import_module", lambda _name: windows_api
    )

    lock_path = tmp_path / "windows.lock"
    lock_path.write_bytes(b"\0")
    descriptor = os.open(lock_path, os.O_RDWR)
    try:
        os.lseek(descriptor, 1, os.SEEK_SET)
        acquire_nonblocking_file_lock(descriptor)
        os.lseek(descriptor, 1, os.SEEK_SET)
        release_file_lock(descriptor)
    finally:
        os.close(descriptor)
    assert recorded == [(descriptor, 0, 11, 1), (descriptor, 0, 12, 1)]
