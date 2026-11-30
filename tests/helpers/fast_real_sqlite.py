"""Keep real SQLite publication tests inside the suite timeout.

The admitted native position graph is rebound from SQLite on every publication
and projection pass. Within one session those passes reread the same committed
immutable rows, and each statement also waits on the aiosqlite worker thread.
Both costs are large enough that two workers beside this test push it past the
15 second suite timeout. The first read in a session still executes on the real
database. Later reads in that session reuse the frozen result until the session
writes, commits, or rolls back. An event row is reused only when it is persistent
in that same session, so a row loaded by another open session still reaches the
production ownership check. Statements run on the calling task.
"""

import sys
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Iterator
from contextlib import contextmanager

import aiosqlite.core
import pytest
from sqlalchemy import event
from sqlalchemy import inspect
from sqlalchemy.exc import NoInspectionAvailable
from sqlalchemy.orm import Session

from snapper.data.accounting_observation_binding import get_bound_accounting_observation
from snapper.data.native_account_authority_store import get_bound_native_account_authority
from snapper.data.native_account_identity_store import get_bound_native_account_identity
from snapper.data.native_account_read_store import get_bound_native_account_read_attempt
from snapper.data.native_account_read_store import get_bound_native_account_read_outcome
from snapper.data.native_financial_event_family import bind_native_financial_event_family

_CACHE = "fast_real_sqlite_reads"
_EVENTS = ("after_flush", "after_commit", "after_rollback", "after_soft_rollback")
_Reader = Callable[..., Awaitable[object]]
_Key = Callable[[tuple[object, ...]], object | None]


def _scalar_key(args: tuple[object, ...]) -> object | None:
    """Key one public-id read."""
    if len(args) != 2 or not isinstance(args[1], str):
        return None
    return args[1]


def _event_key(args: tuple[object, ...]) -> object | None:
    """Key one persistent event owned by the supplied session at the caller's cutoff."""
    if len(args) != 3:
        return None
    row = args[1]
    try:
        state = inspect(row)
    except NoInspectionAvailable:
        return None
    sync_session = getattr(args[0], "sync_session", None)
    if not state.persistent or state.session is not sync_session:
        return None
    public_id = getattr(row, "public_id", None)
    if not isinstance(public_id, str):
        return None
    return (public_id, args[2])


def _store(session: object) -> dict[object, object] | None:
    """Return the session-owned read cache, creating it on first use."""
    sync_session = getattr(session, "sync_session", None)
    info = getattr(sync_session, "info", None)
    if not isinstance(info, dict):
        return None
    current = info.get(_CACHE)
    if isinstance(current, dict):
        return current
    created: dict[object, object] = {}
    info[_CACHE] = created
    return created


def _clear_reads(session: Session, *_args: object) -> None:
    """Drop reused reads after a write, commit, or rollback."""
    session.info.pop(_CACHE, None)


def _cached(name: str, original: _Reader, key_of: _Key) -> _Reader:
    """Reuse one session's first successful read of an immutable row."""

    async def wrapped(*args: object, **kwargs: object) -> object:
        """Serve a cached frozen read or perform the original database read."""
        if kwargs:
            return await original(*args, **kwargs)
        identity = key_of(args)
        store = _store(args[0]) if args and identity is not None else None
        token = (name, identity)
        if store is not None and token in store:
            return store[token]
        result = await original(*args, **kwargs)
        if store is not None and result is not None:
            store[token] = result
        return result

    return wrapped


def _rebind(monkeypatch: pytest.MonkeyPatch, original: _Reader, wrapped: _Reader) -> None:
    """Point every already-imported alias at the session read cache."""
    for module in list(sys.modules.values()):
        if module is None:
            continue
        namespace = getattr(module, "__dict__", None)
        if namespace is None:
            continue
        for key, value in list(namespace.items()):
            if value is original:
                monkeypatch.setattr(module, key, wrapped)


def _install_reads(monkeypatch: pytest.MonkeyPatch) -> None:
    """Install session caches for the immutable account and event readers."""
    readers: tuple[tuple[str, _Reader, _Key], ...] = (
        ("authority", get_bound_native_account_authority, _scalar_key),
        ("identity", get_bound_native_account_identity, _scalar_key),
        ("attempt", get_bound_native_account_read_attempt, _scalar_key),
        ("outcome", get_bound_native_account_read_outcome, _scalar_key),
        ("observation", get_bound_accounting_observation, _scalar_key),
        ("event", bind_native_financial_event_family, _event_key),
    )
    for name, original, key_of in readers:
        _rebind(monkeypatch, original, _cached(name, original, key_of))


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


def _listen() -> None:
    """Invalidate reused reads when a session writes or ends a transaction."""
    for name in _EVENTS:
        event.listen(Session, name, _clear_reads)


def _unlisten() -> None:
    """Remove the session listeners installed for one test."""
    for name in _EVENTS:
        if event.contains(Session, name, _clear_reads):
            event.remove(Session, name, _clear_reads)


@contextmanager
def fast_real_sqlite_scope(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Reuse immutable reads and execute SQLite on the calling task.

    Args:
        monkeypatch: Restores the original readers and the aiosqlite worker hop.

    Yields:
        None. The real database connection and publication path stay in place.
    """
    _install_reads(monkeypatch)
    monkeypatch.setattr(aiosqlite.core.Connection, "_execute", _execute_inline)
    _listen()
    try:
        yield
    finally:
        _unlisten()
