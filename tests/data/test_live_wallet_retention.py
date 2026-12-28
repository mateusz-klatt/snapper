"""Verify wallet retention against the migrated SQLite schema and production readers."""

from collections.abc import Iterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from sqlalchemy import Connection
from sqlalchemy import Executable
from sqlalchemy import event
from sqlalchemy import select
from sqlalchemy.dialects import postgresql
from sqlalchemy.engine.interfaces import DBAPICursor
from sqlalchemy.engine.interfaces import ExecutionContext
from sqlalchemy.orm import ORMExecuteState
from sqlalchemy.orm import Session

from snapper.application.trade.live_wallet_reconciliation import KrakenWalletAdmission
from snapper.core.json_types import JsonObject
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletMarginSize
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.data import live_wallet_retention
from snapper.data.live_halt_store import SiblingScope
from snapper.data.live_halt_store import committed_same_side_quantity
from snapper.data.live_wallet_retention import WalletPurgeCursor
from snapper.data.live_wallet_retention import WalletPurgeError
from snapper.data.live_wallet_retention import purge_wallet_observations
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.live_wallet_store import WalletAccountSharedError
from snapper.data.models import LiveWalletObservation
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.repository import DatabaseRepository
from snapper.data.repository import SQLAlchemyRepository
from tests.helpers.live_halt import HALT_MARKET
from tests.helpers.live_halt import HALT_WALLET
from tests.helpers.live_halt import halt_event
from tests.helpers.live_halt import halt_order

_CUTOFF = datetime(2026, 5, 1, tzinfo=UTC)
_OLD = _CUTOFF - timedelta(days=31)
_TERMS = WalletOrderTerms("BTC-EUR", "buy", "limit", Decimal("1"), Decimal("50"), None)
_EVIDENCE = WalletEvidence({"BTC": Decimal("1")}, {}, ())
_SALE = WalletOrderTerms(HALT_MARKET, "sell", "limit", Decimal("0.6"), Decimal("100"), None)
_OPERATOR_RELEASE: JsonObject = {"basis": "operator", "venue": "absent"}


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


def _reserve(
    repo: DatabaseRepository,
    wallet: str,
    account: str,
    terms: WalletOrderTerms = _TERMS,
    closed: JsonObject | None = None,
) -> None:
    """Seed a real sent and settled reservation, open or closed on the given basis."""
    with repo.get_session() as session, session.begin():
        session.add(
            LiveWalletReservation(
                wallet_id=wallet, client_id=wallet, intent=terms.document(), upper_eur="50"
            )
        )
        session.flush()
        started: JsonObject = {
            "account_id": account,
            "deadline": _OLD.isoformat(),
            "quantity": str(terms.quantity),
        }
        facts: tuple[tuple[str, JsonObject], ...] = (
            ("started", started),
            ("terminal", {"filled": str(terms.quantity)}),
            ("settled", {}),
            *((("closed", closed),) if closed is not None else ()),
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


def test_wallet_cleanup_keeps_newest_attempts_per_wallet(
    wallet_retention_repo: DatabaseRepository,
) -> None:
    """Keep the last two attempts in the same ID order as the wallet reader.

    Given: Expired attempts share a timestamp across wallets, one with only a failed read.
    When: Cleanup runs twice.
    Then: Each wallet keeps its own latest attempts, including the sole failure.
    """
    repo = wallet_retention_repo
    with repo.get_session() as session, session.begin():
        session.add_all(
            (
                _observation(1, "quiet", None),
                _observation(2, "first", "A"),
                _observation(3, "second", "B"),
                _observation(4, "first", None),
                _observation(5, "second", "B"),
                _observation(6, "first", "A", spent=True),
                _observation(7, "second", None),
            )
        )
    assert purge_wallet_observations(repo, _CUTOFF) == 2
    assert purge_wallet_observations(repo, _CUTOFF) == 0
    assert _remaining(repo) == [1, 4, 5, 6, 7]


async def test_wallet_cleanup_preserves_loss_sampler_exposure(
    wallet_retention_repo: DatabaseRepository,
) -> None:
    """Pin the wallet evidence used by the loss sampler's exposure check.

    The sampler stores its equity anchor and sample history separately. Its wallet
    input is the fresh snapshot, including margin, or a failure to obtain one.

    Given: One wallet reports open margin and another fails after a flat read.
    When: The cutoff is advanced past even the fresh observations.
    Then: Margin remains visible and the failed read cannot fall back to flat evidence.
    """
    repo = wallet_retention_repo
    now = datetime.now(UTC)
    evidence = WalletEvidence({}, {"BTC-EUR": WalletMarginSize(long=Decimal("1"))})
    latest = _observation(3, "margin", "A", now)
    latest.evidence = evidence.document()
    with repo.get_session() as session, session.begin():
        session.add_all(
            (
                _observation(1, "margin", "A"),
                _observation(2, "margin", "A"),
                latest,
                _observation(4, "failed", "B"),
                _observation(5, "failed", "B", now),
                _observation(6, "failed", None, now),
            )
        )
    assert purge_wallet_observations(repo, now + timedelta(seconds=1)) == 2
    reader = SQLAlchemyRepository(repo.db_url.replace("sqlite://", "sqlite+aiosqlite://", 1))
    try:
        async with reader.session() as session:
            snapshot = await LiveWalletStore(session, "margin").fresh_snapshot()
            assert snapshot == WalletSnapshot(now, "A", evidence)
            with pytest.raises(ValueError, match="missing or failed"):
                await LiveWalletStore(session, "failed").fresh_snapshot()
    finally:
        await reader.engine.dispose()


def test_wallet_cleanup_rechecks_reconciliation_evidence(
    wallet_retention_repo: DatabaseRepository,
) -> None:
    """Recheck the former account's ownership evidence at deletion time.

    Given: Two old observations of A are eligible after the wallet moves to B.
    When: A reservation becomes visible between batch selection and deletion.
    Then: Only the duplicate is deleted and reconciliation can still find A.
    """
    repo = wallet_retention_repo
    with repo.get_session() as session, session.begin():
        session.add_all(
            (
                _observation(1, "wallet", "A"),
                _observation(2, "wallet", "A"),
                _observation(3, "wallet", "B"),
                _observation(4, "wallet", "B"),
            )
        )

    @event.listens_for(repo.session_factory, "after_commit", once=True)
    def reserve_after_selection(_session: Session) -> None:
        """Commit a reservation from another session after the read transaction."""
        _reserve(repo, "wallet", "A")

    assert purge_wallet_observations(repo, _CUTOFF) == 1
    assert _remaining(repo) == [2, 3, 4]


def test_wallet_cleanup_rechecks_an_operator_close_before_deletion(
    wallet_retention_repo: DatabaseRepository,
) -> None:
    """Recompute the protected interval for a close committed after selection.

    Given: The first three attempts are eligible when cleanup selects its batch.
    When: Another transaction commits a release before the deletion statement.
    Then: The recheck keeps both confirming reads and removes only the older attempt.
    """
    repo = wallet_retention_repo
    with repo.get_session() as session, session.begin():
        session.add_all(
            (
                _observation(1, "wallet", None, _OLD - timedelta(days=2)),
                _observation(2, "wallet", "A"),
                _observation(3, "wallet", "A", _OLD + timedelta(seconds=1)),
                _observation(4, "wallet", "A", _OLD + timedelta(seconds=2)),
                _observation(5, "wallet", None, _OLD + timedelta(seconds=3)),
            )
        )

    @event.listens_for(repo.session_factory, "after_commit", once=True)
    def close_after_selection(_session: Session) -> None:
        """Publish the release from a separate session before the locked recheck."""
        _reserve(repo, "wallet", "A", closed=_OPERATOR_RELEASE)

    assert purge_wallet_observations(repo, _CUTOFF) == 1
    assert _remaining(repo) == [2, 3, 4, 5]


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

    Given: A filled order whose durable fill accounts for Kraken's report, and a
        most recent attempt that is complete, failed, or spent.
    When: The real settlement routine compares a new snapshot before and after pruning.
    Then: The previous snapshot and the decision about closing the order agree.
    """
    repo = wallet_retention_repo
    _reserve(repo, "wallet", "A")
    fill = halt_event("wallet", side="buy", size=1.0, total=1.0)
    fill.wallet_public_id = "wallet"
    fill.instrument = _TERMS.instrument
    with repo.get_session() as session, session.begin():
        session.add_all(
            (
                fill,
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
        usable = await KrakenWalletAdmission._previous_unspent_snapshot(store)
        spent = await KrakenWalletAdmission._settle(store, current, usable)
        await session.flush()
        assert (
            await session.get(LiveWalletReservationFact, ("wallet", "wallet", "closed")) is not None
        ) == spent
        await session.rollback()
    return previous, spent


@pytest.mark.parametrize("later", ["A", "B", None])
async def test_wallet_cleanup_keeps_reads_that_confirm_an_operator_release(
    wallet_retention_repo: DatabaseRepository, later: str | None
) -> None:
    """Keep the reads after an operator release, since no newer pair can replace them.

    Given: An operator released a filled 0.6 sale of account A, two agreeing reads
        of A then confirmed the release, and every newer read came from A, came
        from another account B, or failed.
    When: Retention removes the expired observations.
    Then: Only the read taken before the release is deleted, and the wallet's
        sales still claim nothing.
    """
    repo = wallet_retention_repo
    _reserve(repo, HALT_WALLET, "A", _SALE, _OPERATOR_RELEASE)
    with repo.get_session() as session, session.begin():
        session.add(halt_order(HALT_WALLET, status="filled", quantity=0.6))
        session.add_all(
            (
                _observation(1, HALT_WALLET, "A", _OLD - timedelta(days=2)),
                _observation(2, HALT_WALLET, "A"),
                _observation(3, HALT_WALLET, "A", _OLD + timedelta(seconds=1)),
                _observation(4, HALT_WALLET, later, _CUTOFF + timedelta(days=1)),
                _observation(5, HALT_WALLET, later, _CUTOFF + timedelta(days=1, seconds=1)),
            )
        )
    reader = SQLAlchemyRepository(repo.db_url.replace("sqlite://", "sqlite+aiosqlite://", 1))
    try:
        assert await _sale_claim(reader) == 0
        purged = purge_wallet_observations(repo, _CUTOFF)
        assert await _sale_claim(reader) == 0
        assert (purged, _remaining(repo)) == (1, [2, 3, 4, 5])
    finally:
        await reader.engine.dispose()


async def test_wallet_cleanup_keeps_reads_that_confirm_late_operator_release(
    wallet_retention_repo: DatabaseRepository,
) -> None:
    """Keep confirming snapshots after an ``operator_release`` fact on a never-accepted order.

    Given: A reservation closed as ``never_accepted`` with a late
        ``unusable_report`` and released via ``operator_release`` at ``_OLD``.
    When: Retention purges observations older than ``_CUTOFF``.
    Then: Only the observation preceding ``operator_release`` is deleted.
    """
    repo = wallet_retention_repo
    with repo.get_session() as session, session.begin():
        session.add(
            LiveWalletReservation(
                wallet_id=HALT_WALLET,
                client_id=HALT_WALLET,
                intent=_SALE.document(),
                upper_eur="50",
            )
        )
        session.flush()
        session.add_all(
            (
                LiveWalletReservationFact(
                    wallet_id=HALT_WALLET,
                    client_id=HALT_WALLET,
                    fact="started",
                    recorded_at=_OLD - timedelta(days=2),
                    detail={"account_id": "A", "deadline": _OLD.isoformat(), "quantity": "0.6"},
                ),
                LiveWalletReservationFact(
                    wallet_id=HALT_WALLET,
                    client_id=HALT_WALLET,
                    fact="closed",
                    recorded_at=_OLD - timedelta(days=1),
                    detail={"basis": "never_accepted"},
                ),
                LiveWalletReservationFact(
                    wallet_id=HALT_WALLET,
                    client_id=HALT_WALLET,
                    fact="unusable_report",
                    recorded_at=_OLD - timedelta(hours=12),
                    detail=None,
                ),
                LiveWalletReservationFact(
                    wallet_id=HALT_WALLET,
                    client_id=HALT_WALLET,
                    fact="operator_release",
                    recorded_at=_OLD - timedelta(hours=1),
                    detail={"basis": "operator", "venue": "terminal", "filled": None},
                ),
                _observation(1, HALT_WALLET, "A", _OLD - timedelta(days=2)),
                _observation(2, HALT_WALLET, "A"),
                _observation(3, HALT_WALLET, "A", _OLD + timedelta(seconds=1)),
                _observation(4, HALT_WALLET, "A", _CUTOFF + timedelta(days=1)),
            )
        )
    purged = purge_wallet_observations(repo, _CUTOFF)
    assert (purged, _remaining(repo)) == (1, [2, 3, 4])


@pytest.mark.parametrize("release", [_OPERATOR_RELEASE, {"basis": "operator"}])
async def test_wallet_cleanup_preserves_a_failed_read_after_clock_rollback(
    wallet_retention_repo: DatabaseRepository, release: JsonObject
) -> None:
    """Keep the break between two agreeing reads in the release reader's ID order.

    Given: A failed read between two valid ones has the same timestamp as the close.
    When: Cleanup considers the expired failure after the clock has recovered.
    Then: The valid reads remain separated and the sale still claims its full quantity.
    """
    repo = wallet_retention_repo
    _reserve(repo, HALT_WALLET, "A", _SALE, release)
    closed_at = _OLD - timedelta(days=1)
    with repo.get_session() as session, session.begin():
        session.add(halt_order(HALT_WALLET, status="filled", quantity=0.6))
        session.add_all(
            (
                _observation(1, HALT_WALLET, None, closed_at),
                _observation(2, HALT_WALLET, "A"),
                _observation(3, HALT_WALLET, None, closed_at),
                _observation(4, HALT_WALLET, "A", _OLD + timedelta(seconds=1)),
                _observation(5, HALT_WALLET, None, _OLD + timedelta(seconds=2)),
            )
        )
    reader = SQLAlchemyRepository(repo.db_url.replace("sqlite://", "sqlite+aiosqlite://", 1))
    try:
        assert await _sale_claim(reader) == Decimal("0.6")
        purged = purge_wallet_observations(repo, _CUTOFF)
        assert await _sale_claim(reader) == Decimal("0.6")
        assert (purged, _remaining(repo)) == (1, [2, 3, 4, 5])
    finally:
        await reader.engine.dispose()


@pytest.mark.parametrize(
    "closed", [{"basis": "snapshot"}, {"basis": "operator", "venue": "account_unreachable"}]
)
def test_wallet_cleanup_expires_reads_after_other_closes(
    wallet_retention_repo: DatabaseRepository, closed: JsonObject
) -> None:
    """Let reads expire when only another wallet needs a confirming pair.

    Given: A settlement or unreachable-account close and another wallet's ordinary release.
    When: Retention removes the expired observations.
    Then: The expired read is deleted.
    """
    repo = wallet_retention_repo
    _reserve(repo, "wallet", "A", closed=closed)
    _reserve(repo, "other", "B", closed=_OPERATOR_RELEASE)
    with repo.get_session() as session, session.begin():
        session.add_all(
            (
                _observation(1, "wallet", "A"),
                _observation(2, "wallet", "A", _CUTOFF),
                _observation(3, "wallet", "A", _CUTOFF),
            )
        )
    assert purge_wallet_observations(repo, _CUTOFF) == 1
    assert _remaining(repo) == [2, 3]


async def _sale_claim(reader: SQLAlchemyRepository) -> Decimal:
    """Read what the wallet's earlier BTC sales still claim against a new BTC-EUR sale."""
    async with reader.session() as session:
        return await committed_same_side_quantity(
            session, SiblingScope(HALT_WALLET, ("kraken", "BTC-EUR"), "sell", None)
        )


def _seed_expired(repo: DatabaseRepository, count: int) -> None:
    """Seed one wallet whose failed attempts are all expired, leaving the newest two."""
    with repo.get_session() as session, session.begin():
        session.add_all(_observation(row_id, "wallet", None) for row_id in range(1, count + 1))


def _is_wallet_delete(statement: str) -> bool:
    """Tell whether a DBAPI statement deletes wallet observations."""
    return "DELETE FROM live_wallet_observations" in statement


def test_wallet_cleanup_advances_past_batches_it_cannot_delete(
    wallet_retention_repo: DatabaseRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Move the cursor past a batch that yields no deletion instead of selecting it again.

    A PostgreSQL batch that another run holds locked is skipped by ``SKIP LOCKED``.
    SQLite has no row locks, so the deletion statement is made to match nothing.

    Given: Six expired rows in batches of two, none of which can be deleted.
    When: The cleanup runs with a budget of ten batches.
    Then: It visits each of the three batches once and stops at the end of the table.
    """
    repo = wallet_retention_repo
    _seed_expired(repo, 8)
    monkeypatch.setattr(live_wallet_retention, "_BATCH_SIZE", 2)
    monkeypatch.setattr(live_wallet_retention, "_MAX_BATCHES_PER_TICK", 10)
    deletes: list[str] = []

    @event.listens_for(repo.engine, "before_cursor_execute", retval=True)
    def delete_nothing(
        _conn: Connection,
        _cursor: DBAPICursor,
        statement: str,
        parameters: object,
        _context: ExecutionContext | None,
        _executemany: bool,
    ) -> tuple[str, object]:
        """Simulate a fully locked batch by making each deletion match no row."""
        if not _is_wallet_delete(statement):
            return statement, parameters
        deletes.append(statement)
        return statement.replace(" RETURNING ", " AND 0 RETURNING "), parameters

    assert purge_wallet_observations(repo, _CUTOFF) == 0
    assert len(deletes) == 3
    event.remove(repo.engine, "before_cursor_execute", delete_nothing)
    assert purge_wallet_observations(repo, _CUTOFF) == 6
    assert _remaining(repo) == [7, 8]


def test_wallet_cleanup_rotates_past_a_locked_prefix_across_ticks(
    wallet_retention_repo: DatabaseRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Resume each tick where the last one stopped, so a long locked prefix cannot starve rows.

    SQLite has no row locks, so deletions of the prefix are made to match nothing.

    Given: Ten expired rows, the first six of them held, and a budget of two batches of two.
    When: Three ticks share one cursor, then the prefix is released.
    Then: The second and third ticks delete the rows after the prefix, the cursor wraps at
        the end of the table, and the next tick deletes the released prefix from the start.
    """
    repo = wallet_retention_repo
    _seed_expired(repo, 12)
    monkeypatch.setattr(live_wallet_retention, "_BATCH_SIZE", 2)
    monkeypatch.setattr(live_wallet_retention, "_MAX_BATCHES_PER_TICK", 2)

    @event.listens_for(repo.engine, "before_cursor_execute", retval=True)
    def hold_prefix(
        _conn: Connection,
        _cursor: DBAPICursor,
        statement: str,
        parameters: object,
        _context: ExecutionContext | None,
        _executemany: bool,
    ) -> tuple[str, object]:
        """Simulate an overlapping run that holds the rows up to ID 6."""
        if not _is_wallet_delete(statement):
            return statement, parameters
        held = " AND live_wallet_observations.id > 6 RETURNING "
        return statement.replace(" RETURNING ", held), parameters

    cursor = WalletPurgeCursor()
    assert purge_wallet_observations(repo, _CUTOFF, cursor) == 0
    assert cursor.after_id == 4
    assert purge_wallet_observations(repo, _CUTOFF, cursor) == 2
    assert purge_wallet_observations(repo, _CUTOFF, cursor) == 2
    assert cursor.after_id == 0
    assert _remaining(repo) == [1, 2, 3, 4, 5, 6, 11, 12]
    event.remove(repo.engine, "before_cursor_execute", hold_prefix)
    assert purge_wallet_observations(repo, _CUTOFF, cursor) == 4
    assert _remaining(repo) == [5, 6, 11, 12]


def _append(repo: DatabaseRepository, first: int, count: int) -> None:
    """Store newer failed attempts, which make the wallet's older attempts eligible."""
    with repo.get_session() as session, session.begin():
        session.add_all(
            _observation(row_id, "wallet", None) for row_id in range(first, first + count)
        )


def test_wallet_cleanup_sweep_wraps_at_its_bound_despite_new_backlog(
    wallet_retention_repo: DatabaseRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Bound each sweep at its first tick, so rows arriving above it cannot defer the wrap.

    Given: Four eligible rows, the first two held during the first tick, a budget of two
        batches of two, and four more eligible rows arriving before every later tick.
    When: Three ticks share one cursor.
    Then: The second tick stops at the first sweep's bound and wraps, so the third tick
        deletes the formerly held rows instead of chasing the new backlog.
    """
    repo = wallet_retention_repo
    _seed_expired(repo, 6)
    monkeypatch.setattr(live_wallet_retention, "_BATCH_SIZE", 2)
    monkeypatch.setattr(live_wallet_retention, "_MAX_BATCHES_PER_TICK", 2)

    @event.listens_for(repo.engine, "before_cursor_execute", retval=True)
    def hold_first_rows(
        _conn: Connection,
        _cursor: DBAPICursor,
        statement: str,
        parameters: object,
        _context: ExecutionContext | None,
        _executemany: bool,
    ) -> tuple[str, object]:
        """Simulate an overlapping run that holds the rows up to ID 2."""
        if not _is_wallet_delete(statement):
            return statement, parameters
        held = " AND live_wallet_observations.id > 2 RETURNING "
        return statement.replace(" RETURNING ", held), parameters

    cursor = WalletPurgeCursor()
    assert purge_wallet_observations(repo, _CUTOFF, cursor) == 2
    event.remove(repo.engine, "before_cursor_execute", hold_first_rows)
    _append(repo, 7, 4)
    assert purge_wallet_observations(repo, _CUTOFF, cursor) == 2
    assert cursor.after_id == 0
    _append(repo, 11, 4)
    assert purge_wallet_observations(repo, _CUTOFF, cursor) == 4
    assert _remaining(repo) == [9, 10, 11, 12, 13, 14]


def _compiled(statement: Executable) -> str:
    """Render a statement with the PostgreSQL dialect on one line."""
    return " ".join(str(statement.compile(dialect=postgresql.dialect())).split())


def test_wallet_cleanup_pg_dialect_statements(
    wallet_retention_repo: DatabaseRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Compile the statements the cleanup issues with the PostgreSQL dialect.

    Given: Expired rows in two batches.
    When: The cleanup runs and each ORM statement is rendered for PostgreSQL.
    Then: Each batch lookup starts after the previous batch, and each deletion locks the
        rechecked IDs with ``SKIP LOCKED`` in a materialized CTE and deletes only those IDs.
    """
    repo = wallet_retention_repo
    _seed_expired(repo, 5)
    monkeypatch.setattr(live_wallet_retention, "_BATCH_SIZE", 2)
    statements: list[Executable] = []

    @event.listens_for(repo.session_factory, "do_orm_execute")
    def record(state: ORMExecuteState) -> None:
        """Keep every statement the cleanup sends through its session."""
        statements.append(state.statement)

    assert purge_wallet_observations(repo, _CUTOFF) == 3
    rendered = [_compiled(statement) for statement in statements]
    lookups = [sql for sql in rendered if "ORDER BY live_wallet_observations_1.id LIMIT" in sql]
    deletions = [sql for sql in rendered if "DELETE FROM live_wallet_observations" in sql]
    assert len(lookups) == 2
    for sql in lookups:
        assert (
            "AND live_wallet_observations_1.id > %(id_1)s::BIGINT "
            "AND live_wallet_observations_1.id <= %(id_2)s::BIGINT ORDER BY"
        ) in sql
        assert "FOR UPDATE" not in sql
    assert len(deletions) == 2
    for sql in deletions:
        assert sql.startswith("WITH protected AS MATERIALIZED (SELECT ")
        assert "locked AS MATERIALIZED (SELECT " in sql
        assert "FOR UPDATE OF live_wallet_observations_1 SKIP LOCKED)" in sql
        assert sql.endswith(
            "DELETE FROM live_wallet_observations WHERE live_wallet_observations.id "
            "IN (SELECT locked.id FROM locked) RETURNING live_wallet_observations.id"
        )


def test_wallet_cleanup_reports_committed_rows_on_failure(
    wallet_retention_repo: DatabaseRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Carry the rows earlier batches committed when a later batch fails.

    Given: Four expired rows in batches of two, and a second deletion that fails.
    When: The cleanup runs.
    Then: The error reports the first batch, which stays deleted.
    """
    repo = wallet_retention_repo
    _seed_expired(repo, 6)
    monkeypatch.setattr(live_wallet_retention, "_BATCH_SIZE", 2)
    deletes: list[str] = []

    @event.listens_for(repo.engine, "before_cursor_execute")
    def fail_second_delete(
        _conn: Connection,
        _cursor: DBAPICursor,
        statement: str,
        _parameters: object,
        _context: ExecutionContext | None,
        _executemany: bool,
    ) -> None:
        """Fail the second deletion after the first one committed."""
        if _is_wallet_delete(statement):
            deletes.append(statement)
            if len(deletes) == 2:
                raise RuntimeError("database went away")

    with pytest.raises(WalletPurgeError, match="after 2 deleted rows: database went away") as err:
        purge_wallet_observations(repo, _CUTOFF)
    assert err.value.purged == 2
    assert isinstance(err.value.__cause__, RuntimeError)
    assert _remaining(repo) == [3, 4, 5, 6]


def test_wallet_cleanup_pins_read_committed_on_pg() -> None:
    """Start each PostgreSQL batch transaction with an explicit READ COMMITTED.

    Given: A PostgreSQL session whose first batch lookup finds nothing.
    When: The cleanup runs.
    Then: The isolation level is set before any other statement of the transaction.
    """
    session = MagicMock()
    session.get_bind.return_value.dialect.name = "postgresql"
    session.scalar.return_value = 9
    session.scalars.return_value.all.return_value = []
    repo = MagicMock(spec=DatabaseRepository)
    repo.get_session.return_value.__enter__.return_value = session
    assert purge_wallet_observations(repo, _CUTOFF) == 0
    first = session.execute.call_args_list[0].args[0]
    assert str(first) == "SET TRANSACTION ISOLATION LEVEL READ COMMITTED"
    assert session.execute.call_count == 3
