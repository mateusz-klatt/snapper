"""Measure how long transactions hold locks that block the live candle writer.

The live candle writer takes ``ROW EXCLUSIVE`` on ``candles`` and waits at
most one second for it. Any transaction holding a conflicting lock (``SHARE
ROW EXCLUSIVE`` for the reconciliation fence, ``ACCESS EXCLUSIVE`` for a
partition cutover) for longer makes that write fail with a lock timeout.
Each such lock site records when it asked for and got the lock on the
connection, and the connection's commit or rollback reports the wait and the
hold. A wait or hold at or above :data:`SLOW_FENCE_SECONDS` is logged as a
warning naming the path, so the next burst of writer lock timeouts names
its holder.
"""

import time
from dataclasses import dataclass
from typing import Final

from loguru import logger
from sqlalchemy import event
from sqlalchemy.engine import Connection
from sqlalchemy.engine import Engine
from sqlalchemy.pool import ConnectionPoolEntry
from sqlalchemy.pool import Pool

SLOW_FENCE_SECONDS: Final[float] = 1.0
"""The live candle writer's lock wait; a longer wait or hold can time it out."""

_INFO_KEY: Final[str] = "snapper_candle_fence_hold"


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


def record_fence_granted(info: dict[object, object], hold: FenceHold) -> None:
    """Remember a granted lock on the connection until its transaction ends.

    Installs the reporting hooks first, so every recorded lock is reported.

    Args:
        info: The connection's ``info`` dictionary.
        hold: The lock just granted.
    """
    install_candle_fence_timing()
    info[_INFO_KEY] = hold


def _report_fence_hold(connection: Connection) -> None:
    """Log a slow lock wait or hold when the transaction that took it ends.

    Measurement must never stand in the way of a commit or rollback. An
    invalidated connection has no ``info`` to read, and reading it raises,
    so it is skipped; the pool check-in hook drops its hold instead.

    Args:
        connection: Connection whose transaction committed or rolled back.
    """
    if connection.invalidated:
        return
    hold = connection.info.pop(_INFO_KEY, None)
    if not isinstance(hold, FenceHold):
        return
    held_s = time.monotonic() - hold.granted_at
    wait_s = hold.granted_at - hold.requested_at
    if held_s >= SLOW_FENCE_SECONDS or wait_s >= SLOW_FENCE_SECONDS:
        logger.warning(
            f"slow candle fence: path={hold.path} table={hold.table} mode={hold.mode} "
            f"held_s={held_s:.3f} wait_s={wait_s:.3f}"
        )


def _forget_on_checkin(_dbapi_connection: object, record: ConnectionPoolEntry) -> None:
    """Drop a hold the pool resets without an explicit commit or rollback.

    Args:
        _dbapi_connection: Raw driver connection returning to the pool.
        record: Pool record whose ``info`` is the connection's ``info``.
    """
    record.info.pop(_INFO_KEY, None)


def install_candle_fence_timing() -> None:
    """Register the commit, rollback and pool check-in hooks once per process."""
    if not event.contains(Engine, "commit", _report_fence_hold):
        event.listen(Engine, "commit", _report_fence_hold)
        event.listen(Engine, "rollback", _report_fence_hold)
        event.listen(Pool, "checkin", _forget_on_checkin)
