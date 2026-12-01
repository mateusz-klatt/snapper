"""Keep real SQLite publication tests inside the suite timeout.

The admitted native position graph is rebound from SQLite on every publication
and projection pass. Each statement waits on the aiosqlite worker thread, and
that hop is large enough that workers beside these tests push them past the
15 second suite timeout. Statements still use the real file connection and run
on the calling task. Reads stay on the production path, including lifetime,
guard and source checks.
"""

from collections.abc import Callable
from collections.abc import Iterator
from contextlib import contextmanager

import aiosqlite.core
import pytest


async def _execute_inline(
    self: aiosqlite.core.Connection,
    fn: Callable[..., object],
    *args: object,
    **kwargs: object,
) -> object:
    """Run one SQLite operation on the calling task.

    The connection stays the real file connection opened by aiosqlite. Skipping
    the worker queue removes the socket-pair hop that dominates these tests
    under parallel load.

    Args:
        self: Open aiosqlite connection whose SQLite handle was created for this file.
        fn: Synchronous SQLite operation, the same callable the worker thread would run.
        args: Positional arguments for that operation.
        kwargs: Keyword arguments for that operation.

    Returns:
        The operation result.

    Raises:
        ValueError: If the connection is already closed.
    """
    if not self._running or self._connection is None:
        raise ValueError("Connection closed")
    return fn(*args, **kwargs)


@contextmanager
def fast_real_sqlite_scope(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Execute SQLite on the calling task.

    Args:
        monkeypatch: Restores the aiosqlite worker hop.

    Yields:
        None. The real database connection and publication path stay in place.
    """
    monkeypatch.setattr(aiosqlite.core.Connection, "_execute", _execute_inline)
    yield
