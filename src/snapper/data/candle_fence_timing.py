"""Measure how long transactions hold locks that block the live candle writer.

The live candle writer takes ``ROW EXCLUSIVE`` on ``candles`` and then a
shared advisory lock per instrument, and waits at most one second for each
of the two steps. A transaction holding a conflicting lock (the exclusive
instrument locks of a reconciler, ``ACCESS EXCLUSIVE`` for a
partition step) for longer makes that write fail with a lock timeout, and
so does one still waiting for such a lock, because PostgreSQL queues the
writer behind it.

Each lock site records when it asked for and got the lock. The hold is
reported once the transaction has really ended: after the database
acknowledged the commit or rollback, so the commit's own flush is part of
the hold. A lock request that fails is reported with its wait. A wait or
hold at or above :data:`SLOW_FENCE_SECONDS` is logged as a warning naming
the path, so the next burst of writer lock timeouts names its holder.

The report also gives ``db_s``, the time from sending each of the
holder's statements after the grant until its cursor returned, and how many
there were. It includes the driver, the network and any database waits, and
leaves out failed statements and the commit. A hold much longer than
``db_s`` was spent between statements while the lock stayed held: in the
process, waiting for its event loop, or in the commit.

The timer lives in the connection's ``info``, which outlives the
transaction because the pool reuses the connection. It is detached when the
hold is reported and again when the connection goes back to the pool, so a
later, unrelated checkout of the same connection is never timed.
"""

import time
from collections.abc import MutableMapping
from dataclasses import dataclass
from dataclasses import field
from typing import Final

from loguru import logger
from sqlalchemy import event
from sqlalchemy.engine import Connection
from sqlalchemy.engine import Engine
from sqlalchemy.engine import ExceptionContext
from sqlalchemy.orm import Session
from sqlalchemy.orm import SessionTransaction
from sqlalchemy.pool import ConnectionPoolEntry
from sqlalchemy.pool import Pool

SLOW_FENCE_SECONDS: Final[float] = 1.0
"""The live candle writer's lock wait; a longer wait or hold can time it out."""

_INFO_KEY: Final[str] = "snapper_candle_fence_hold"
_OUTCOME_KEY: Final[str] = "snapper_candle_fence_outcome"
_STATEMENTS_KEY: Final[str] = "snapper_candle_fence_statements"
_STARTED_KEY: Final[str] = "snapper_candle_fence_statement_started"
_TIMED_KEY: Final[str] = "snapper_candle_fence_timed_connection"


@dataclass(slots=True)
class StatementTime:
    """Database time of the statements a fence holder executed after its grant.

    Attributes:
        seconds: Total execution time of those statements.
        count: Number of statements.
    """

    seconds: float = 0.0
    count: int = 0


@dataclass(frozen=True, slots=True)
class FenceHold:
    """One lock a transaction holds on a table the candle writer writes.

    Attributes:
        path: Name of the code path that took the lock.
        table: Locked table.
        mode: Lock mode.
        requested_at: Monotonic time just before the lock was requested.
        granted_at: Monotonic time just after the lock was granted.
        statements: Database time of the holder's statements since the grant.
    """

    path: str
    table: str
    mode: str
    requested_at: float
    granted_at: float
    statements: StatementTime = field(default_factory=StatementTime)


def record_fence_granted(
    info: MutableMapping[object, object],
    hold: FenceHold,
    connection_info: MutableMapping[object, object] | None = None,
) -> None:
    """Remember a granted lock until the transaction holding it ends.

    For an ORM session ``info`` is the session's, and the end of its root
    transaction reports it. A Core connection's
    caller reports it with :func:`report_fence_released` once its
    transaction block has exited. When one transaction locks twice, the
    first hold is kept: the lock is held from its first grant.

    Args:
        info: The session's or connection's ``info`` dictionary.
        hold: The lock just granted.
        connection_info: ``info`` of the connection that executes the
            holder's statements, read while the connection is valid; its
            statements are timed into the hold. ``None`` times nothing.
    """
    install_candle_fence_timing()
    if _INFO_KEY in info:
        return
    info[_INFO_KEY] = hold
    if connection_info is not None:
        connection_info[_STATEMENTS_KEY] = hold.statements
        info[_TIMED_KEY] = connection_info


def report_fence_released(info: MutableMapping[object, object], outcome: str) -> None:
    """Report a remembered lock whose transaction has ended, then forget it.

    Args:
        info: The dictionary the hold was recorded in.
        outcome: ``commit``, ``rollback``, or ``ended`` for a session closed without either.
    """
    hold = info.pop(_INFO_KEY, None)
    timed = info.pop(_TIMED_KEY, None)
    if not isinstance(hold, FenceHold):
        return
    if isinstance(timed, MutableMapping) and timed.get(_STATEMENTS_KEY) is hold.statements:
        _detach_statement_timer(timed)
    held_s = time.monotonic() - hold.granted_at
    wait_s = hold.granted_at - hold.requested_at
    if held_s >= SLOW_FENCE_SECONDS or wait_s >= SLOW_FENCE_SECONDS:
        logger.warning(
            f"slow candle fence: path={hold.path} table={hold.table} mode={hold.mode} "
            f"outcome={outcome} held_s={held_s:.3f} wait_s={wait_s:.3f} "
            f"db_s={hold.statements.seconds:.3f} statements={hold.statements.count}"
        )


def report_fence_request_failed(path: str, table: str, mode: str, requested_at: float) -> None:
    """Report a lock request that never got its lock, if it waited long enough to matter.

    Args:
        path: Name of the code path that asked for the lock.
        table: Table it asked to lock.
        mode: Lock mode it asked for.
        requested_at: Monotonic time just before the request.
    """
    wait_s = time.monotonic() - requested_at
    if wait_s >= SLOW_FENCE_SECONDS:
        logger.warning(
            f"slow candle fence: path={path} table={table} mode={mode} "
            f"outcome=lock_failed held_s=0.000 wait_s={wait_s:.3f}"
        )


def _note_session_commit(session: Session) -> None:
    """Note that the session's latest transaction step committed.

    ``after_commit`` also fires when a SAVEPOINT commits, while the outer
    transaction still holds the fence, so it only notes the outcome; the
    root transaction's end reports the hold.

    Args:
        session: Session whose transaction or SAVEPOINT committed.
    """
    session.info[_OUTCOME_KEY] = "commit"


def _note_session_rollback(session: Session) -> None:
    """Note that the session's latest transaction step rolled back.

    Args:
        session: Session whose transaction or SAVEPOINT rolled back.
    """
    session.info[_OUTCOME_KEY] = "rollback"


def _report_session_transaction_end(session: Session, transaction: SessionTransaction) -> None:
    """Report a session's fence once its root transaction has ended.

    The root transaction ends after the database acknowledged its commit or
    rollback, and also when the session is closed without either, which
    ``after_rollback`` does not see. A SAVEPOINT ending reports nothing,
    since the outer transaction still holds the lock, and forgets the
    outcome it noted, so a root transaction closed afterwards without a
    commit or rollback is reported as ``ended``.

    Args:
        session: Session whose transaction ended.
        transaction: The transaction that ended.
    """
    if transaction.parent is not None:
        session.info.pop(_OUTCOME_KEY, None)
        return
    outcome = session.info.pop(_OUTCOME_KEY, "ended")
    report_fence_released(session.info, str(outcome))


def _start_statement_timer(
    conn: Connection,
    _cursor: object,
    _statement: str,
    _parameters: object,
    _context: object,
    _executemany: bool,
) -> None:
    """Note when a statement starts on a connection that times a fence holder.

    Args:
        conn: Connection executing the statement.
    """
    if _STATEMENTS_KEY in conn.info:
        conn.info[_STARTED_KEY] = time.perf_counter()


def _stop_statement_timer(
    conn: Connection,
    _cursor: object,
    _statement: str,
    _parameters: object,
    _context: object,
    _executemany: bool,
) -> None:
    """Add a finished statement's time to the fence holder it belongs to.

    Args:
        conn: Connection that executed the statement.
    """
    timing = conn.info.get(_STATEMENTS_KEY)
    started = conn.info.pop(_STARTED_KEY, None)
    if isinstance(timing, StatementTime) and isinstance(started, float):
        timing.seconds += time.perf_counter() - started
        timing.count += 1


def _forget_failed_statement(context: ExceptionContext) -> None:
    """Drop the start of a statement whose cursor raised, so it is never counted.

    Args:
        context: The failed statement's context.
    """
    if context.connection is not None:
        context.connection.info.pop(_STARTED_KEY, None)


def _detach_statement_timer(connection_info: MutableMapping[object, object]) -> None:
    """Stop timing a connection's statements.

    Args:
        connection_info: ``info`` of the connection.
    """
    connection_info.pop(_STATEMENTS_KEY, None)
    connection_info.pop(_STARTED_KEY, None)


def _detach_timer_on_checkin(_dbapi_connection: object, record: ConnectionPoolEntry) -> None:
    """Stop timing a connection that goes back to the pool.

    A transaction that ends without reporting its hold, for example one
    whose session is discarded, would otherwise leave the timer on the
    pooled connection for its next, unrelated user.

    Args:
        record: The pool's entry for the connection.
    """
    _detach_statement_timer(record.info)


def install_candle_fence_timing() -> None:
    """Register the session and statement hooks once per process."""
    if not event.contains(Session, "after_transaction_end", _report_session_transaction_end):
        event.listen(Session, "after_commit", _note_session_commit)
        event.listen(Session, "after_rollback", _note_session_rollback)
        event.listen(Session, "after_transaction_end", _report_session_transaction_end)
        event.listen(Engine, "before_cursor_execute", _start_statement_timer)
        event.listen(Engine, "after_cursor_execute", _stop_statement_timer)
        event.listen(Engine, "handle_error", _forget_failed_statement)
        event.listen(Pool, "checkin", _detach_timer_on_checkin)
