"""Tests for the 0081 feed-health 64-bit id migration and its upsert."""

import os
from collections.abc import Iterator
from datetime import UTC
from datetime import datetime
from importlib import import_module
from unittest.mock import MagicMock
from unittest.mock import patch
from uuid import uuid4

import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy.engine.url import make_url

from snapper.data.models import InstrumentFeedHealth
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import InstrumentFeedHealthUpsertRow

_MIGRATION = import_module("snapper.data.migrations.versions.0081_feed_health_bigint_id")
_INT32_MAX = 2_147_483_647


def _operations(dialect: str) -> MagicMock:
    """Return an Alembic operations double bound to one dialect."""
    connection = MagicMock()
    connection.dialect.name = dialect
    return MagicMock(get_bind=MagicMock(return_value=connection))


def _row(symbol: str, status: str) -> InstrumentFeedHealthUpsertRow:
    """Build one feed-health snapshot row."""
    now = datetime(2026, 12, 12, 18, tzinfo=UTC)
    return InstrumentFeedHealthUpsertRow(
        coordinator="coord-0",
        exchange="kraken",
        channel="ticker",
        symbol=symbol,
        status=status,
        requested_at=now,
        confirmed_at=now,
        last_seen_data_at=now,
        last_error=None,
        retry_count=0,
        snapshot_at=now,
    )


@pytest.mark.parametrize("direction", ["upgrade", "downgrade"])
def test_sqlite_schema_is_left_alone(direction: str) -> None:
    """SQLite integers are already 64-bit.

    Given: A SQLite connection.
    When: The migration runs in either direction.
    Then: It issues no statement.
    """
    operations = _operations("sqlite")
    with patch.object(_MIGRATION, "op", operations):
        getattr(_MIGRATION, direction)()
    operations.alter_column.assert_not_called()
    operations.execute.assert_not_called()


def test_postgresql_widens_column_and_sequence() -> None:
    """Widening only the column would leave the sequence at its 32-bit limit.

    Given: A PostgreSQL connection.
    When: The migration upgrades and then downgrades.
    Then: Both objects change type, and ids are cleared before they narrow.
    """
    operations = _operations("postgresql")
    with patch.object(_MIGRATION, "op", operations):
        _MIGRATION.upgrade()
        _MIGRATION.downgrade()
    widened, narrowed = [call.kwargs["type_"] for call in operations.alter_column.call_args_list]
    assert isinstance(widened, sa.BigInteger)
    assert not isinstance(narrowed, sa.BigInteger)
    assert [str(call.args[0]) for call in operations.execute.call_args_list] == [
        "ALTER SEQUENCE instrument_feed_health_id_seq AS BIGINT",
        "TRUNCATE TABLE instrument_feed_health RESTART IDENTITY",
        "ALTER SEQUENCE instrument_feed_health_id_seq AS INTEGER",
    ]


@pytest.fixture
def scratch_database() -> Iterator[sa.URL]:
    """Create and drop one scratch database on the opted-in PostgreSQL server."""
    raw = os.environ.get("PNL_TEST_POSTGRES_URL", "").strip()
    if not raw:
        pytest.skip("PNL_TEST_POSTGRES_URL is not set")
    base = make_url(raw).set(drivername="postgresql+psycopg2")
    name = f"feed_health_{uuid4().hex}"
    admin = sa.create_engine(base, isolation_level="AUTOCOMMIT")
    with admin.connect() as connection:
        connection.execute(sa.text(f'CREATE DATABASE "{name}"'))
    try:
        yield base.set(database=name)
    finally:
        with admin.connect() as connection:
            connection.execute(sa.text(f'DROP DATABASE "{name}" WITH (FORCE)'))
        admin.dispose()


def _migrate(engine: sa.Engine, direction: str) -> None:
    """Run one direction of the migration against a real connection."""
    with engine.begin() as connection:
        operations = Operations(MigrationContext.configure(connection))
        with patch.object(_MIGRATION, "op", operations):
            getattr(_MIGRATION, direction)()


def _legacy_table(engine: sa.Engine) -> None:
    """Create the table as migration 0002 left it: an INTEGER id with its own sequence."""
    with engine.begin() as connection:
        InstrumentFeedHealth.metadata.create_all(
            connection, tables=[InstrumentFeedHealth.metadata.tables["instrument_feed_health"]]
        )
    _migrate(engine, "downgrade")


def _stored(engine: sa.Engine) -> list[tuple[str, str, int]]:
    """Return the stored symbol, status and id of every row, ordered by symbol."""
    statement = sa.select(
        InstrumentFeedHealth.symbol, InstrumentFeedHealth.status, InstrumentFeedHealth.id
    ).order_by(InstrumentFeedHealth.symbol)
    with engine.connect() as connection:
        return [(row.symbol, row.status, row.id) for row in connection.execute(statement)]


@pytest.mark.asyncio
async def test_postgresql_upsert_survives_an_exhausted_sequence(scratch_database: sa.URL) -> None:
    """An exhausted 32-bit sequence stops updates too, until it is widened.

    Given: The pre-migration table whose sequence reached its 32-bit maximum.
    When: The same key is upserted before and after the migration.
    Then: The first attempt fails at the sequence limit, the second updates the
        row in place, a new key gets a 64-bit id, and a downgrade restarts at one.
    """
    engine = sa.create_engine(scratch_database)
    url = scratch_database.set(drivername="postgresql+asyncpg")
    repository = SQLAlchemyRepository(url.render_as_string(hide_password=False))
    try:
        _legacy_table(engine)
        await repository.upsert_instrument_feed_health([_row("BTC-USD", "pending")])
        with engine.begin() as connection:
            connection.execute(
                sa.text(f"SELECT setval('instrument_feed_health_id_seq', {_INT32_MAX})")
            )
        with pytest.raises(sa.exc.DBAPIError, match="reached maximum value of sequence"):
            await repository.upsert_instrument_feed_health([_row("BTC-USD", "confirmed")])
        _migrate(engine, "upgrade")
        await repository.upsert_instrument_feed_health([_row("BTC-USD", "confirmed")])
        await repository.upsert_instrument_feed_health([_row("ETH-USD", "confirmed")])
        assert _stored(engine) == [
            ("BTC-USD", "confirmed", 1),
            ("ETH-USD", "confirmed", _INT32_MAX + 2),
        ]
        _migrate(engine, "downgrade")
        await repository.upsert_instrument_feed_health([_row("ETH-USD", "pending")])
        assert _stored(engine) == [("ETH-USD", "pending", 1)]
    finally:
        await repository.engine.dispose()
        engine.dispose()
