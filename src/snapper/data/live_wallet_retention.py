"""Discard expired wallet observations while preserving the live readers' evidence."""

from collections.abc import Sequence
from datetime import datetime

from sqlalchemy import Select
from sqlalchemy import delete
from sqlalchemy import select
from sqlalchemy.orm import Session
from sqlalchemy.orm import aliased

from snapper.data.models import LiveWalletObservation
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.repository import DatabaseRepository

WALLET_OBSERVATION_RETAIN_DAYS = 30
_BATCH_SIZE = 500
_MAX_BATCHES_PER_TICK = 30


def _expired_ids(cutoff: datetime, batch_ids: Sequence[int] | None = None) -> Select[tuple[int]]:
    """Find expired rows or recheck a selected batch by ID before deletion."""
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
        return query.order_by(candidate.id).limit(_BATCH_SIZE)
    return query.where(candidate.id.in_(batch_ids)).with_for_update(of=candidate, skip_locked=True)


def _read_ledger_tables_first(session: Session) -> None:
    """Take relation read locks in migration 0082 order before touching observations."""
    session.execute(select(LiveWalletReservation.wallet_id).limit(0))
    session.execute(select(LiveWalletReservationFact.wallet_id).limit(0))


def purge_wallet_observations(repo: DatabaseRepository, cutoff: datetime) -> int:
    """Delete expired observations in bounded transactions without a wallet fence.

    The newest two attempts preserve the current and previous settlement rows,
    including failed or spent attempts. The newest identified row and the newest
    row per account with a counted reservation preserve the ownership lookup.
    A new send claim uses the latest observation under the wallet writer fence,
    so it cannot make a former account eligible again without newer evidence.
    Find each batch in a read transaction so SQLite holds its writer lock only
    for the deletion and its ID-scoped recheck.

    Args:
        repo: The retention service's synchronous repository.
        cutoff: Keep all observations at or after this UTC timestamp.

    Returns:
        Number of rows deleted in this tick.
    """
    removed = 0
    with repo.get_session() as session:
        for _ in range(_MAX_BATCHES_PER_TICK):
            with session.begin():
                _read_ledger_tables_first(session)
                batch_ids = session.scalars(_expired_ids(cutoff)).all()
            if not batch_ids:
                break
            with session.begin():
                _read_ledger_tables_first(session)
                deleted = session.scalars(
                    delete(LiveWalletObservation)
                    .where(LiveWalletObservation.id.in_(_expired_ids(cutoff, batch_ids)))
                    .returning(LiveWalletObservation.id)
                    .execution_options(synchronize_session=False)
                ).all()
            removed += len(deleted)
            if len(batch_ids) < _BATCH_SIZE:
                break
    return removed
