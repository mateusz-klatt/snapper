"""Detect the single-running-backtest conflict across SQL dialects.

The runner uses :func:`is_single_running_conflict` to distinguish a
"second runner racing into running" IntegrityError (which it converts
to a clean ``failed`` transition) from any unrelated unique violation
(which it re-raises so the caller sees the underlying bug).

Detection is delegated to
:func:`snapper.data.unique_violations.is_unique_violation_of`. On
PostgreSQL that requires SQLSTATE ``23505`` and reads the constraint name
through SQLAlchemy 2.1's asyncpg adapter (``orig.orig``); reading it only
from ``orig`` missed every PostgreSQL conflict. SQLite names the violated
column, not the index, so its message must be exactly
``UNIQUE constraint failed: backtest_runs.status``.
"""

from sqlalchemy.exc import IntegrityError

from snapper.data.unique_violations import is_unique_violation_of

SINGLE_RUNNING_INDEX = "uq_bt_single_running"
_SQLITE_MESSAGE = "UNIQUE constraint failed: backtest_runs.status"


def is_single_running_conflict(exc: IntegrityError) -> bool:
    """Return True iff ``exc`` was raised by the uq_bt_single_running index.

    Args:
        exc: Integrity error raised while moving a run to ``running``.

    Returns:
        ``True`` only for a unique violation of ``uq_bt_single_running``.
    """
    return is_unique_violation_of(
        exc, index_name=SINGLE_RUNNING_INDEX, sqlite_message=_SQLITE_MESSAGE
    )
