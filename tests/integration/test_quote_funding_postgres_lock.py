"""Witness that a blocked quote snapshot never holds the regular PostgreSQL tick writer."""

import asyncio
import os
from collections import Counter
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from importlib import import_module
from typing import cast
from uuid import uuid4

import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy.engine import Connection
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.schema import CreateSchema
from sqlalchemy.schema import DropSchema

from snapper.data.market_quote_funding_samples import QuoteFundingSample
from snapper.data.market_quote_funding_samples import write_quote_funding_samples
from snapper.data.models import MarketQuoteFundingSample
from snapper.data.models import Tick
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.contracts import TickerUpdate
from snapper.messaging.publishers import quote_funding_capture
from snapper.messaging.publishers.quote_funding_capture import KrakenQuoteFundingCapture
from snapper.messaging.publishers.quote_funding_capture import _capture_repository

pytestmark = pytest.mark.integration
_ENV = "SNAPPER_QUOTE_LOCK_WITNESS_URL"
_MINUTE = datetime(2026, 12, 30, 2, 20, tzinfo=UTC)
_CUTOFF = _MINUTE + timedelta(minutes=1)
_FOLLOWING_CUTOFF = _CUTOFF + timedelta(minutes=1)
_SAMPLE_TABLE = MarketQuoteFundingSample.__tablename__
_MIGRATION = import_module("snapper.data.migrations.versions.0099_market_quote_funding_samples")


@dataclass(frozen=True, slots=True)
class _ScratchDatabase:
    """An independently named schema inside the dedicated loopback scratch database."""

    repository: SQLAlchemyRepository
    locker: SQLAlchemyRepository
    schema: str


def _create_tables(connection: Connection) -> None:
    """Install the actual recorder migration and regular tick model.

    Args:
        connection: Synchronous view of the scratch schema connection.
    """
    migrations = MigrationContext.configure(connection)
    with Operations.context(migrations):
        _MIGRATION.upgrade()
    cast(sa.Table, Tick.__table__).create(connection)


@pytest.fixture
async def scratch_database(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_ScratchDatabase]:
    """Accept only the dedicated local scratch database and isolate a fresh schema."""
    raw = os.environ.get(_ENV)
    if not raw:
        pytest.skip(f"Set {_ENV} to the dedicated loopback PostgreSQL witness database")
    url = make_url(raw)
    if (
        url.drivername != "postgresql+asyncpg"
        or url.host != "127.0.0.1"
        or url.port is None
        or url.port <= 1024
        or url.port == 5432
        or url.username != "snapper_quote_witness"
        or url.database != "snapper_quote_lock_scratch"
        or url.query
    ):
        pytest.fail(f"{_ENV} must identify the dedicated nondefault-port loopback scratch database")
    monkeypatch.setenv("DB_POOL_SIZE", "1")
    monkeypatch.setenv("DB_MAX_OVERFLOW", "0")
    db_url = url.render_as_string(hide_password=False)
    repo = SQLAlchemyRepository(db_url, caller_disposes=True)
    locker = SQLAlchemyRepository(db_url, caller_disposes=True)
    schema = f"quote_lock_{uuid4().hex}"
    repo.engine.update_execution_options(schema_translate_map={None: schema})
    try:
        async with repo.engine.begin() as conn:
            await conn.execute(CreateSchema(schema))
            await conn.run_sync(_create_tables)
        yield _ScratchDatabase(repo, locker, schema)
    finally:
        try:
            async with repo.engine.begin() as conn:
                await conn.execute(DropSchema(schema, cascade=True, if_exists=True))
        finally:
            await repo.engine.dispose()
            await locker.engine.dispose()


@pytest.fixture
async def recorder(scratch_database: _ScratchDatabase) -> AsyncIterator[KrakenQuoteFundingCapture]:
    """Use the production recorder pool and point it at the witness schema."""
    async with _capture_repository(scratch_database.repository) as repository:
        assert isinstance(repository, SQLAlchemyRepository)
        repository.engine.update_execution_options(
            schema_translate_map={None: scratch_database.schema}
        )
        yield KrakenQuoteFundingCapture(repository, is_perpetual=False)


def _btc_quote() -> TickerUpdate:
    """Return one normalized book for the existing Spot feed."""
    return TickerUpdate(
        symbol="BTC-USD",
        bid=100,
        bid_qty=0.25,
        ask=101,
        ask_qty=0.5,
        last=100,
        volume=20,
        vwap=100,
        low=90,
        high=110,
        change=1,
        change_pct=1,
    )


async def _wait_for_capture_lock(
    session: AsyncSession, relation_oid: int, pending_capture: asyncio.Task[None]
) -> None:
    """Witness the actual blocked PostgreSQL INSERT before allowing the ordinary write.

    Args:
        session: The transaction holding the exclusive table lock.
        relation_oid: PostgreSQL OID of the recorder table under test.
        pending_capture: Sampler task that should be blocked on the table.
    """
    waiting = sa.text(
        "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'relation' "
        "AND relation = :relation_oid AND NOT granted)"
    )
    while not await session.scalar(waiting, {"relation_oid": relation_oid}):
        assert not pending_capture.done(), "the timed write never queued on the recorder table"
        await asyncio.sleep(0.005)


async def _write_tick(repository: Repository) -> int:
    """Commit through the same actual repository path used by the regular tick writer.

    Args:
        repository: PostgreSQL repository also used by the sampler.

    Returns:
        The number of committed tick rows.
    """
    return await repository.upsert_ticks(
        [
            {
                "instrument_public_id": str(uuid4()),
                "session_id": str(uuid4()),
                "sequence_id": 1,
                "timestamp": _MINUTE,
                "bid": 100.0,
                "ask": 101.0,
                "last": 100.0,
                "volume": 20.0,
            }
        ]
    )


async def test_postgres_blocked_quote_write_drops_and_keeps_regular_ticks_live(
    scratch_database: _ScratchDatabase,
    recorder: KrakenQuoteFundingCapture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exercise the production write deadline with a genuine heavyweight database lock.

    Given an exclusive relation lock on the recorder table and a one-connection live pool,
    When the timed sampler and the real ordinary tick writer run concurrently,
    Then the tick commits during the lock, the old minute drops once, and the next minute persists.
    """
    repo = scratch_database.repository
    capture = recorder
    attempts: Counter[datetime] = Counter()

    async def record_attempts(repository: Repository, samples: list[QuoteFundingSample]) -> None:
        """Count attempts without replacing any database behavior."""
        attempts.update(sample.minute_at for sample in samples)
        await write_quote_funding_samples(repository, samples)

    monkeypatch.setattr(quote_funding_capture, "write_quote_funding_samples", record_attempts)
    ticker = _btc_quote()
    capture.observe(ticker, _MINUTE)
    qualified = f"{scratch_database.schema}.{_SAMPLE_TABLE}"
    async with (
        asyncio.timeout(5),
        scratch_database.locker.session() as locker,
        asyncio.TaskGroup() as tasks,
    ):
        oid = await locker.scalar(sa.text("SELECT to_regclass(:name)::oid"), {"name": qualified})
        assert isinstance(oid, int)
        await locker.execute(sa.text(f"LOCK TABLE {qualified} IN ACCESS EXCLUSIVE MODE"))
        blocked = tasks.create_task(capture._write_previous_minute(_CUTOFF))
        await _wait_for_capture_lock(locker, oid, blocked)
        regular = tasks.create_task(_write_tick(repo))
        assert await regular == 1
        assert (
            not blocked.done()
        ), "the regular write must finish while the sampler is still waiting"
        await blocked
        assert capture.dropped_writes == capture.dropped_rows == capture.write_timeouts == 1
        assert attempts == {_MINUTE: 1}
        await locker.rollback()

    capture.observe(ticker, _MINUTE)
    await capture._write_previous_minute(_CUTOFF)
    capture.observe(ticker, _CUTOFF)
    await capture._write_previous_minute(_FOLLOWING_CUTOFF)

    assert attempts == {_MINUTE: 1, _CUTOFF: 1}
    assert capture.dropped_writes == capture.dropped_rows == capture.write_timeouts == 1
    async with repo.session() as session:
        rows = (await session.scalars(sa.select(MarketQuoteFundingSample))).all()
        assert [(row.asset, row.minute_at, row.spot_bid) for row in rows] == [("BTC", _CUTOFF, 100)]
        assert await session.scalar(sa.select(sa.func.count(Tick.id))) == 1
