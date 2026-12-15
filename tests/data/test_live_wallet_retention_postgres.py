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
"""

import os
from collections.abc import Iterator
from datetime import UTC
from datetime import datetime
from uuid import uuid4

import pytest
from sqlalchemy import Connection
from sqlalchemy import delete
from sqlalchemy import event
from sqlalchemy import select
from sqlalchemy.engine import make_url
from sqlalchemy.engine.interfaces import DBAPICursor
from sqlalchemy.engine.interfaces import ExecutionContext
from sqlalchemy.exc import ArgumentError
from sqlalchemy.orm import Session
from sqlalchemy.orm import sessionmaker

from snapper.core.json_types import JsonObject
from snapper.data import live_wallet_retention
from snapper.data.live_wallet_retention import purge_wallet_observations
from snapper.data.models import LiveWalletObservation
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.repository import DatabaseRepository

_CUTOFF = datetime(2000, 1, 1, tzinfo=UTC)
_OLD = datetime(1999, 1, 1, tzinfo=UTC)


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
def wallets() -> Iterator[list[str]]:
    """Yield a list that tests fill with random wallet IDs, then remove their rows."""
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
def repo() -> Iterator[DatabaseRepository]:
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
