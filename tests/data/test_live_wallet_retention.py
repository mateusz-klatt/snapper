"""Verify wallet retention against the migrated SQLite schema and production readers."""

from collections.abc import Iterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from sqlalchemy import select

from snapper.application.trade.live_wallet_reconciliation import KrakenWalletAdmission
from snapper.core.json_types import JsonObject
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.data import live_wallet_retention
from snapper.data.live_wallet_retention import purge_wallet_observations
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.live_wallet_store import WalletAccountSharedError
from snapper.data.models import LiveWalletObservation
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.repository import DatabaseRepository
from snapper.data.repository import SQLAlchemyRepository

_CUTOFF = datetime(2026, 5, 1, tzinfo=UTC)
_OLD = _CUTOFF - timedelta(days=31)
_TERMS = WalletOrderTerms("BTC-EUR", "buy", "limit", Decimal("1"), Decimal("50"), None)
_EVIDENCE = WalletEvidence({"BTC": Decimal("1")}, {}, ())


@pytest.fixture
def wallet_retention_repo(migrated_db_path: Path) -> Iterator[DatabaseRepository]:
    """Open the migrated SQLite fixture with the scheduler's synchronous repository."""
    repo = DatabaseRepository(f"sqlite:///{migrated_db_path.as_posix()}")
    try:
        yield repo
    finally:
        repo.dispose()


def _observation(
    row_id: int,
    wallet: str,
    account: str | None,
    at: datetime = _OLD,
    *,
    spent: bool = False,
) -> LiveWalletObservation:
    """Build a stored snapshot attempt, including the failed or spent forms."""
    return LiveWalletObservation(
        id=row_id,
        wallet_id=wallet,
        observed_at=at,
        account_id=account,
        evidence=_EVIDENCE.document() if account is not None else None,
        spent=spent,
    )


def _reserve(repo: DatabaseRepository, wallet: str, account: str) -> None:
    """Seed a real sent and settled reservation that still needs a confirming pair."""
    with repo.get_session() as session, session.begin():
        session.add(
            LiveWalletReservation(
                wallet_id=wallet, client_id=wallet, intent=_TERMS.document(), upper_eur="50"
            )
        )
        session.flush()
        facts: tuple[tuple[str, JsonObject], ...] = (
            ("started", {"account_id": account, "deadline": _OLD.isoformat(), "quantity": "1"}),
            ("terminal", {"filled": "1"}),
            ("settled", {}),
        )
        session.add_all(
            LiveWalletReservationFact(
                wallet_id=wallet,
                client_id=wallet,
                fact=fact,
                recorded_at=_OLD - timedelta(days=1),
                detail=detail,
            )
            for fact, detail in facts
        )


def _remaining(repo: DatabaseRepository) -> list[int]:
    """Read the observation IDs that survived the cleanup."""
    with repo.get_session() as session:
        return list(
            session.scalars(select(LiveWalletObservation.id).order_by(LiveWalletObservation.id))
        )


def test_wallet_cleanup_preserves_anchors_across_wallets(
    wallet_retention_repo: DatabaseRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Prune old rows in batches while retaining every reader's anchors.

    Given: Three wallets with failed attempts, an older account with an open order, and a
        different account whose reservation is closed.
    When: Two batches run per tick and the next tick catches up.
    Then: The newest attempts, newest identities, open-account anchors, and recent rows remain.
    """
    repo = wallet_retention_repo
    _reserve(repo, "open", "A")
    _reserve(repo, "closed", "C")
    with repo.get_session() as session, session.begin():
        session.add(
            LiveWalletReservationFact(
                wallet_id="closed", client_id="closed", fact="closed", recorded_at=_OLD
            )
        )
        session.add_all(
            (
                _observation(1, "open", "A", _OLD + timedelta(seconds=1)),
                _observation(2, "open", "A"),
                _observation(3, "open", "B"),
                _observation(4, "open", None),
                _observation(5, "open", None),
                _observation(6, "open", None),
                _observation(7, "closed", "C"),
                _observation(8, "closed", "A", _CUTOFF),
                _observation(9, "closed", "A", _CUTOFF + timedelta(seconds=1)),
                _observation(10, "closed", "A"),
                _observation(11, "other", None),
                _observation(12, "other", None),
                _observation(13, "other", "D"),
                _observation(14, "other", None),
                _observation(15, "other", None),
            )
        )
    monkeypatch.setattr(live_wallet_retention, "_BATCH_SIZE", 2)
    monkeypatch.setattr(live_wallet_retention, "_MAX_BATCHES_PER_TICK", 2)
    assert purge_wallet_observations(repo, _CUTOFF) == 4
    assert _remaining(repo) == [2, 3, 5, 6, 8, 9, 10, 12, 13, 14, 15]
    assert purge_wallet_observations(repo, _CUTOFF) == 1
    assert _remaining(repo) == [2, 3, 5, 6, 8, 9, 10, 13, 14, 15]
    with repo.get_session() as session:
        assert session.get(LiveWalletReservation, ("closed", "closed")) is not None
        assert session.get(LiveWalletReservationFact, ("closed", "closed", "closed")) is not None


def test_wallet_cleanup_on_empty_table(wallet_retention_repo: DatabaseRepository) -> None:
    """Return a zero purge count on an empty observation table.

    Given: The migrated fixture with no wallet observations.
    When: The cleanup runs.
    Then: It deletes zero rows.
    """
    assert purge_wallet_observations(wallet_retention_repo, _CUTOFF) == 0


async def test_wallet_cleanup_preserves_sole_account(
    wallet_retention_repo: DatabaseRepository,
) -> None:
    """Keep the former account's owner discoverable for as long as its order counts.

    Given: A wallet has moved to B with a reservation still counted on its former account A.
    When: Retention removes its older attempts.
    Then: A second wallet is refused on A both before and after the purge.
    """
    repo = wallet_retention_repo
    _reserve(repo, "first", "A")
    with repo.get_session() as session, session.begin():
        session.add_all(
            (
                _observation(1, "first", "A"),
                _observation(2, "first", "A"),
                _observation(3, "first", "B"),
                _observation(4, "first", "B"),
            )
        )
    reader = SQLAlchemyRepository(repo.db_url.replace("sqlite://", "sqlite+aiosqlite://", 1))
    try:
        for expected in (0, 1):
            async with reader.session() as session:
                store = LiveWalletStore(session, "second")
                with pytest.raises(WalletAccountSharedError):
                    await store.require_sole_account("A")
                await store.require_sole_account("C")
            if expected == 0:
                assert purge_wallet_observations(repo, _CUTOFF) == 1
    finally:
        await reader.engine.dispose()


@pytest.mark.parametrize("latest", ["complete", "failed", "spent"])
async def test_wallet_cleanup_preserves_settlement(
    wallet_retention_repo: DatabaseRepository, latest: str
) -> None:
    """Preserve the previous observation used to decide filled-order settlement.

    Given: A filled order and a most recent attempt that is complete, failed, or spent.
    When: The real settlement routine compares a new snapshot before and after pruning.
    Then: The previous snapshot and the decision about closing the order agree.
    """
    repo = wallet_retention_repo
    _reserve(repo, "wallet", "A")
    with repo.get_session() as session, session.begin():
        session.add_all(
            (
                _observation(1, "wallet", "A"),
                _observation(2, "wallet", "A"),
                _observation(
                    3, "wallet", None if latest == "failed" else "A", spent=latest == "spent"
                ),
            )
        )
    current = WalletSnapshot(_CUTOFF, "A", _EVIDENCE)
    reader = SQLAlchemyRepository(repo.db_url.replace("sqlite://", "sqlite+aiosqlite://", 1))
    try:
        before = await _settlement_decision(reader, current)
        assert before[1] == (latest == "complete")
        assert purge_wallet_observations(repo, _CUTOFF) == 1
        assert await _settlement_decision(reader, current) == before
    finally:
        await reader.engine.dispose()


async def _settlement_decision(
    reader: SQLAlchemyRepository, current: WalletSnapshot
) -> tuple[WalletSnapshot | None, bool]:
    """Evaluate the real settlement write and roll it back to keep the fixture comparable."""
    async with reader.session() as session:
        store = LiveWalletStore(session, "wallet")
        previous = await store.last_snapshot()
        spent = await KrakenWalletAdmission._settle(store, current)
        await session.flush()
        assert (
            await session.get(LiveWalletReservationFact, ("wallet", "wallet", "closed")) is not None
        ) == spent
        await session.rollback()
    return previous, spent
