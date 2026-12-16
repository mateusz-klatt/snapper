"""Opt-in live-PostgreSQL witness for the wallet observation cleanup.

The SQLite tests cannot exercise row locks. This module runs the cleanup on the
production dialect against a second connection that holds a batch locked, and
on an engine whose transactions default to ``REPEATABLE READ``.

Every test SKIPS unless the session database URL (``DB_URL``, the Makefile's
``TEST_DB_URL`` pass-through) is a PostgreSQL URL. It needs a migrated scratch
database, as the other live-PostgreSQL witnesses do. It writes observations and
reservations dated in 1999 under random wallet IDs and removes them afterwards,
and its cleanup cutoff of 2000 leaves later observations alone. Never point it at
production.

The cleanup deletes every eligible row older than the cutoff, not only one test's
wallets, so random IDs alone cannot keep parallel xdist workers apart. Each test
therefore holds a session-level advisory lock for its whole run, including the
removal of its rows, and the tests of this module run one at a time.
"""

import os
from collections.abc import Iterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Final
from uuid import uuid4

import pytest
from sqlalchemy import Connection
from sqlalchemy import delete
from sqlalchemy import event
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.engine.interfaces import DBAPICursor
from sqlalchemy.engine.interfaces import ExecutionContext
from sqlalchemy.exc import ArgumentError
from sqlalchemy.orm import Session
from sqlalchemy.orm import sessionmaker

from snapper.core.json_types import JsonObject
from snapper.data import live_wallet_retention
from snapper.data.live_wallet_retention import WalletPurgeCursor
from snapper.data.live_wallet_retention import purge_wallet_observations
from snapper.data.models import LiveWalletObservation
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.repository import DatabaseRepository

_CUTOFF = datetime(2000, 1, 1, tzinfo=UTC)
_OLD = datetime(1999, 1, 1, tzinfo=UTC)
_SERIAL_LOCK: Final = "hashtext('snapper.tests.live_wallet_retention_postgres')"


def _configured_backend_name() -> str:
    """Return the backend name of the session-configured database URL.

    An unset or unparseable ``DB_URL`` maps to the empty string, so the module
    skips instead of erroring under ad-hoc invocations.
    """
    url = os.environ.get("DB_URL", "")
    if not url:
        return ""
    try:
        return make_url(url).get_backend_name()
    except ArgumentError:
        return ""


pytestmark = pytest.mark.skipif(
    _configured_backend_name() != "postgresql",
    reason=(
        "live-PostgreSQL witness module: opt in via "
        "make test TEST_DB_URL=postgresql+asyncpg://... (see module docstring)"
    ),
)


@pytest.fixture
def serialized() -> Iterator[None]:
    """Hold this module's advisory lock on a dedicated connection for one test."""
    holder = DatabaseRepository(os.environ["DB_URL"])
    try:
        with holder.engine.connect() as conn:
            conn.execute(text(f"SELECT pg_advisory_lock({_SERIAL_LOCK})"))
            try:
                yield
            finally:
                conn.execute(text(f"SELECT pg_advisory_unlock({_SERIAL_LOCK})"))
    finally:
        holder.dispose()


@pytest.fixture
def wallets(serialized: None) -> Iterator[list[str]]:
    """Yield a list that tests fill with random wallet IDs, then remove their rows.

    Depending on :func:`serialized` makes the removal finish before the lock is released.
    """
    created: list[str] = []
    try:
        yield created
    finally:
        cleanup = DatabaseRepository(os.environ["DB_URL"])
        try:
            with cleanup.get_session() as session, session.begin():
                for model in (
                    LiveWalletReservationFact,
                    LiveWalletReservation,
                    LiveWalletObservation,
                ):
                    session.execute(delete(model).where(model.wallet_id.in_(created)))
        finally:
            cleanup.dispose()


@pytest.fixture
def repo(serialized: None) -> Iterator[DatabaseRepository]:
    """Open the scheduler's synchronous repository on the live PostgreSQL database."""
    result = DatabaseRepository(os.environ["DB_URL"])
    try:
        yield result
    finally:
        result.dispose()


def _seed(repo: DatabaseRepository, wallet: str, accounts: list[str | None]) -> list[int]:
    """Store expired attempts for one wallet in order and return their IDs."""
    rows = [
        LiveWalletObservation(
            wallet_id=wallet, observed_at=_OLD, account_id=account, evidence=None, spent=False
        )
        for account in accounts
    ]
    with repo.get_session() as session, session.begin():
        session.add_all(rows)
        session.flush()
        return [row.id for row in rows]


def _remaining(repo: DatabaseRepository, wallet: str) -> list[int]:
    """Read one wallet's surviving observation IDs."""
    with repo.get_session() as session:
        return list(
            session.scalars(
                select(LiveWalletObservation.id)
                .where(LiveWalletObservation.wallet_id == wallet)
                .order_by(LiveWalletObservation.id)
            )
        )


def test_locked_batch_is_skipped_and_later_batches_are_deleted(
    repo: DatabaseRepository, wallets: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Skip the rows an overlapping run holds locked and keep deleting past them.

    Given: Two wallets with expired attempts, and another transaction holding a lock on
        the first wallet's two oldest rows, which form the first batch.
    When: The cleanup runs in batches of two.
    Then: The locked rows survive, every later eligible row is deleted, and a second run
        deletes the locked rows once they are released.
    """
    wallets.extend((str(uuid4()), str(uuid4())))
    first = _seed(repo, wallets[0], [None] * 5)
    second = _seed(repo, wallets[1], [None] * 5)
    monkeypatch.setattr(live_wallet_retention, "_BATCH_SIZE", 2)
    monkeypatch.setattr(live_wallet_retention, "_MAX_BATCHES_PER_TICK", 10)
    holder = repo.get_session()
    try:
        holder.begin()
        locked = holder.scalars(
            select(LiveWalletObservation.id)
            .where(LiveWalletObservation.id.in_(first[:2]))
            .with_for_update()
        ).all()
        assert sorted(locked) == first[:2]
        purge_wallet_observations(repo, _CUTOFF)
        assert _remaining(repo, wallets[0]) == [*first[:2], *first[3:]]
        assert _remaining(repo, wallets[1]) == second[3:]
    finally:
        holder.rollback()
        holder.close()
    purge_wallet_observations(repo, _CUTOFF)
    assert _remaining(repo, wallets[0]) == first[3:]


def test_cleanup_runs_read_committed_under_a_repeatable_read_default(
    repo: DatabaseRepository, wallets: list[str]
) -> None:
    """Pin READ COMMITTED even when the engine's sessions default to REPEATABLE READ.

    Given: An engine whose transactions inherit ``REPEATABLE READ``.
    When: The cleanup deletes expired rows.
    Then: Every deletion runs under ``READ COMMITTED``.
    """
    wallets.append(str(uuid4()))
    ids = _seed(repo, wallets[0], [None] * 4)
    repo.session_factory = sessionmaker(
        repo.engine.execution_options(isolation_level="REPEATABLE READ"),
        expire_on_commit=False,
        class_=Session,
    )
    levels: list[str] = []

    @event.listens_for(repo.engine, "after_cursor_execute")
    def record_isolation(
        conn: Connection,
        _cursor: DBAPICursor,
        statement: str,
        _parameters: object,
        _context: ExecutionContext | None,
        _executemany: bool,
    ) -> None:
        """Read the isolation level of the transaction that just deleted rows."""
        if "DELETE FROM live_wallet_observations" in statement:
            levels.append(str(conn.exec_driver_sql("SHOW transaction_isolation").scalar_one()))

    purge_wallet_observations(repo, _CUTOFF)
    assert levels
    assert set(levels) == {"read committed"}
    assert _remaining(repo, wallets[0]) == ids[2:]


def _reserve(repo: DatabaseRepository, wallet: str, account: str) -> None:
    """Seed a sent reservation on ``account`` that has no closed fact."""
    with repo.get_session() as session, session.begin():
        session.add(
            LiveWalletReservation(wallet_id=wallet, client_id=wallet, intent={}, upper_eur="50")
        )
        session.flush()
        detail: JsonObject = {"account_id": account, "deadline": _OLD.isoformat(), "quantity": "1"}
        session.add(
            LiveWalletReservationFact(
                wallet_id=wallet, client_id=wallet, fact="started", recorded_at=_OLD, detail=detail
            )
        )


def test_locked_recheck_keeps_every_reader_anchor(
    repo: DatabaseRepository, wallets: list[str]
) -> None:
    """Keep the anchors the live readers need when the PostgreSQL statement deletes.

    Given: A wallet that moved from account A, with an open reservation, to B, followed
        by failed attempts.
    When: The cleanup runs.
    Then: The newest A row, the newest identified row and the two newest attempts remain.
    """
    wallets.append(str(uuid4()))
    _reserve(repo, wallets[0], "A")
    ids = _seed(repo, wallets[0], ["A", "A", "B", "B", None, None])
    purge_wallet_observations(repo, _CUTOFF)
    assert _remaining(repo, wallets[0]) == [ids[1], ids[3], ids[4], ids[5]]


def test_cleanup_starts_at_the_earliest_ordinary_release(
    repo: DatabaseRepository, wallets: list[str]
) -> None:
    """Keep the same ID suffix through PostgreSQL's locked recheck.

    Given: An unreachable account, then two ordinary releases around a failed read.
    When: The clock regresses during a later failed attempt and cleanup runs.
    Then: Only the prefix through the first ordinary close can expire.
    """
    wallet = str(uuid4())
    wallets.append(wallet)
    with repo.get_session() as session, session.begin():
        for offset, venue in ((-1, "account_unreachable"), (0, None), (2, "absent")):
            client = str(uuid4())
            session.add(
                LiveWalletReservation(wallet_id=wallet, client_id=client, intent={}, upper_eur="50")
            )
            session.flush()
            session.add(
                LiveWalletReservationFact(
                    wallet_id=wallet,
                    client_id=client,
                    fact="closed",
                    recorded_at=_OLD + timedelta(seconds=offset),
                    detail={"basis": "operator", "venue": venue},
                )
            )
        attempts = [
            LiveWalletObservation(
                wallet_id=wallet, observed_at=_OLD + timedelta(seconds=offset), spent=False
            )
            for offset in (0, 1, -1, 3, 4)
        ]
        session.add_all(attempts)
        session.flush()
        ids = [row.id for row in attempts]
    purge_wallet_observations(repo, _CUTOFF)
    assert _remaining(repo, wallet) == ids[1:]


def test_each_test_holds_the_module_lock(repo: DatabaseRepository, wallets: list[str]) -> None:
    """Keep other workers' tests of this module out while one test runs.

    Given: A test of this module is running.
    When: Another connection tries to take the module's advisory lock.
    Then: It cannot, so no other test's cleanup can delete this test's rows.
    """
    with repo.engine.connect() as other:
        taken = other.execute(text(f"SELECT pg_try_advisory_lock({_SERIAL_LOCK})")).scalar_one()
        assert taken is False


def test_locked_prefix_longer_than_a_tick_does_not_starve_later_rows(
    repo: DatabaseRepository, wallets: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Resume the next tick after the rows the previous tick could not delete.

    Given: Seven eligible rows, the first five held by another transaction, and a budget
        of two batches of two per tick.
    When: Two ticks share one cursor.
    Then: The first tick spends its budget on the held rows and the second deletes the
        rows after them.
    """
    wallets.append(str(uuid4()))
    ids = _seed(repo, wallets[0], [None] * 9)
    monkeypatch.setattr(live_wallet_retention, "_BATCH_SIZE", 2)
    monkeypatch.setattr(live_wallet_retention, "_MAX_BATCHES_PER_TICK", 2)
    cursor = WalletPurgeCursor()
    holder = repo.get_session()
    try:
        holder.begin()
        holder.scalars(
            select(LiveWalletObservation.id)
            .where(LiveWalletObservation.id.in_(ids[:5]))
            .with_for_update()
        ).all()
        assert purge_wallet_observations(repo, _CUTOFF, cursor) == 0
        assert purge_wallet_observations(repo, _CUTOFF, cursor) == 2
        assert _remaining(repo, wallets[0]) == [*ids[:5], *ids[7:]]
    finally:
        holder.rollback()
        holder.close()
