"""Measure how long transactions hold locks that block the live candle writer.

The live candle writer takes ``ROW EXCLUSIVE`` on ``candles`` and waits at
most one second for it. A transaction holding a conflicting lock (``SHARE
ROW EXCLUSIVE`` for the reconciliation fence, ``ACCESS EXCLUSIVE`` for a
partition step) for longer makes that write fail with a lock timeout, and
so does one still waiting for such a lock, because PostgreSQL queues the
writer behind it.

Each lock site records when it asked for and got the lock. The hold is
reported once the transaction has really ended: after the database
acknowledged the commit or rollback, so the commit's own flush is part of
the hold. A lock request that fails is reported with its wait. A wait or
hold at or above :data:`SLOW_FENCE_SECONDS` is logged as a warning naming
the path, so the next burst of writer lock timeouts names its holder.
"""

import time
from collections.abc import MutableMapping
from dataclasses import dataclass
from typing import Final

from loguru import logger
from sqlalchemy import event
from sqlalchemy.orm import Session
from sqlalchemy.orm import SessionTransaction

SLOW_FENCE_SECONDS: Final[float] = 1.0
"""The live candle writer's lock wait; a longer wait or hold can time it out."""

_INFO_KEY: Final[str] = "snapper_candle_fence_hold"
_OUTCOME_KEY: Final[str] = "snapper_candle_fence_outcome"


@dataclass(frozen=True, slots=True)
class FenceHold:
    """One lock a transaction holds on a table the candle writer writes.

    Attributes:
        path: Name of the code path that took the lock.
        table: Locked table.
        mode: Lock mode.
        requested_at: Monotonic time just before the lock was requested.
        granted_at: Monotonic time just after the lock was granted.
    """

    path: str
    table: str
    mode: str
    requested_at: float
    granted_at: float


def record_fence_granted(info: MutableMapping[object, object], hold: FenceHold) -> None:
    """Remember a granted lock until the transaction holding it ends.

    For an ORM session ``info`` is the session's, and the end of its root
    transaction reports it. A Core connection's
    caller reports it with :func:`report_fence_released` once its
    transaction block has exited. When one transaction locks twice, the
    first hold is kept: the lock is held from its first grant.

    Args:
        info: The session's or connection's ``info`` dictionary.
        hold: The lock just granted.
    """
    install_candle_fence_timing()
    info.setdefault(_INFO_KEY, hold)


def report_fence_released(info: MutableMapping[object, object], outcome: str) -> None:
    """Report a remembered lock whose transaction has ended, then forget it.

    Args:
        info: The dictionary the hold was recorded in.
        outcome: ``commit``, ``rollback``, or ``ended`` for a session closed without either.
    """
    hold = info.pop(_INFO_KEY, None)
    if not isinstance(hold, FenceHold):
        return
    held_s = time.monotonic() - hold.granted_at
    wait_s = hold.granted_at - hold.requested_at
    if held_s >= SLOW_FENCE_SECONDS or wait_s >= SLOW_FENCE_SECONDS:
        logger.warning(
            f"slow candle fence: path={hold.path} table={hold.table} mode={hold.mode} "
            f"outcome={outcome} held_s={held_s:.3f} wait_s={wait_s:.3f}"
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


def install_candle_fence_timing() -> None:
    """Register the session hooks once per process."""
    if not event.contains(Session, "after_transaction_end", _report_session_transaction_end):
        event.listen(Session, "after_commit", _note_session_commit)
        event.listen(Session, "after_rollback", _note_session_rollback)
        event.listen(Session, "after_transaction_end", _report_session_transaction_end)
