"""Discard expired wallet observations while preserving the live readers' evidence.

On PostgreSQL every batch transaction pins ``READ COMMITTED`` first, as the other
lock-taking repository paths do, so an inherited ``REPEATABLE READ`` default cannot
pin an older snapshot under the row locks.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import Select
from sqlalchemy import delete
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy.orm import Session
from sqlalchemy.orm import aliased
from sqlalchemy.sql.dml import ReturningDelete

from snapper.data.models import LiveWalletObservation
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.repository import DatabaseRepository

WALLET_OBSERVATION_RETAIN_DAYS = 30
_BATCH_SIZE = 500
_MAX_BATCHES_PER_TICK = 30
_READ_COMMITTED = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED"


@dataclass(slots=True)
class WalletPurgeCursor:
    """Where the next tick's first batch lookup starts.

    The retention service keeps one cursor for its lifetime, so each tick resumes
    after the last batch the previous tick handled instead of spending its budget
    again on a prefix that overlapping runs keep locked. It wraps to the start of
    the table when a lookup reaches the end.

    Attributes:
        after_id: The next lookup selects IDs greater than this one.
    """

    after_id: int = 0


class WalletPurgeError(RuntimeError):
    """A cleanup failure that reports the rows earlier batches already deleted.

    Attributes:
        purged: Rows deleted by batches that committed before the failure.
    """

    def __init__(self, purged: int, cause: Exception) -> None:
        """Describe the failure together with the committed deletion count.

        Args:
            purged: Rows deleted by batches that committed before the failure.
            cause: The exception that stopped the cleanup.
        """
        super().__init__(
            f"live wallet observation purge failed after {purged} deleted rows: {cause}"
        )
        self.purged = purged


def _expired_ids(
    cutoff: datetime, *, after_id: int = 0, batch_ids: Sequence[int] | None = None
) -> Select[int]:
    """Find expired rows after a cursor, or recheck a selected batch by ID under row locks.

    The recheck applies every protection again and locks the surviving rows with
    ``SKIP LOCKED``, so a row that an overlapping run holds is left to that run.
    """
    candidate = aliased(LiveWalletObservation)
    newer = aliased(LiveWalletObservation)
    newer_attempt = select(newer.id).where(
        newer.wallet_id == candidate.wallet_id, newer.id > candidate.id
    )
    newer_identified = newer_attempt.where(newer.account_id.is_not(None)).exists()
    newer_same_account = newer_attempt.where(newer.account_id == candidate.account_id).exists()
    closed = select(LiveWalletReservationFact.client_id).where(
        LiveWalletReservationFact.wallet_id == LiveWalletReservation.wallet_id,
        LiveWalletReservationFact.client_id == LiveWalletReservation.client_id,
        LiveWalletReservationFact.fact == "closed",
    )
    open_reservation = select(LiveWalletReservation.client_id).where(
        LiveWalletReservation.wallet_id == candidate.wallet_id, ~closed.exists()
    )
    query = select(candidate.id).where(
        candidate.observed_at < cutoff,
        newer_attempt.limit(1).offset(1).exists(),
        candidate.account_id.is_(None)
        | (newer_identified & (newer_same_account | ~open_reservation.exists())),
    )
    if batch_ids is None:
        return query.where(candidate.id > after_id).order_by(candidate.id).limit(_BATCH_SIZE)
    return query.where(candidate.id.in_(batch_ids)).with_for_update(of=candidate, skip_locked=True)


def _delete_batch(cutoff: datetime, batch_ids: Sequence[int]) -> ReturningDelete[int]:
    """Delete only the IDs that the locked recheck kept, in one statement.

    PostgreSQL evaluates the ``MATERIALIZED`` CTE once: it rechecks the protections,
    locks the rows it keeps, and the deletion then joins those IDs by primary key.
    The recheck and the deletion share one statement and one snapshot, so every
    protection is read by the statement that holds the row locks and deletes. SQLite ignores the locking clause and
    runs the statement under its database write lock.
    """
    locked = (
        _expired_ids(cutoff, batch_ids=batch_ids)
        .cte("locked")
        .prefix_with("MATERIALIZED", dialect="postgresql")
    )
    return (
        delete(LiveWalletObservation)
        .where(LiveWalletObservation.id.in_(select(locked.c.id)))
        .returning(LiveWalletObservation.id)
        .execution_options(synchronize_session=False)
    )


def _begin_batch(session: Session) -> None:
    """Pin READ COMMITTED on PostgreSQL, then take relation read locks in migration 0082 order."""
    if session.get_bind().dialect.name == "postgresql":
        session.execute(text(_READ_COMMITTED))
    session.execute(select(LiveWalletReservation.wallet_id).limit(0))
    session.execute(select(LiveWalletReservationFact.wallet_id).limit(0))


def _purge_batches(
    session: Session, cutoff: datetime, cursor: WalletPurgeCursor, deleted: list[int]
) -> None:
    """Run the bounded batches of one tick, appending each committed batch's IDs.

    Each lookup starts after the last ID of the previous batch, so a batch whose rows
    are locked by an overlapping run or fail the recheck is not selected again in the
    same tick. An empty lookup or a short batch reaches the end of the table, so the
    cursor wraps to the start and the tick ends; the next tick begins there. The
    cursor moves past a batch only after its deletion commits.
    """
    for _ in range(_MAX_BATCHES_PER_TICK):
        with session.begin():
            _begin_batch(session)
            batch_ids = session.scalars(_expired_ids(cutoff, after_id=cursor.after_id)).all()
        if not batch_ids:
            cursor.after_id = 0
            return
        with session.begin():
            _begin_batch(session)
            removed = session.scalars(_delete_batch(cutoff, batch_ids)).all()
        deleted.extend(removed)
        if len(batch_ids) < _BATCH_SIZE:
            cursor.after_id = 0
            return
        cursor.after_id = batch_ids[-1]


def purge_wallet_observations(
    repo: DatabaseRepository, cutoff: datetime, cursor: WalletPurgeCursor | None = None
) -> int:
    """Delete expired observations in bounded transactions without a wallet fence.

    The newest two attempts preserve the current and previous settlement rows,
    including failed or spent attempts. The newest identified row and the newest
    row per account with a counted reservation preserve the ownership lookup.
    A new send claim uses the latest observation under the wallet writer fence,
    so it cannot make a former account eligible again without newer evidence.
    Find each batch in a read transaction so SQLite holds its writer lock only
    for the deletion and its ID-scoped recheck. Rows a tick passes over are
    reconsidered after the cursor wraps.

    Args:
        repo: The retention service's synchronous repository.
        cutoff: Keep all observations at or after this UTC timestamp.
        cursor: Where to resume, advanced in place; ``None`` starts at the beginning
            of the table and keeps no position.

    Returns:
        Number of rows deleted in this tick.

    Raises:
        WalletPurgeError: When a batch fails; it carries the committed deletion count.
    """
    deleted: list[int] = []
    try:
        with repo.get_session() as session:
            _purge_batches(session, cutoff, cursor or WalletPurgeCursor(), deleted)
    except Exception as exc:
        raise WalletPurgeError(len(deleted), exc) from exc
    return len(deleted)
