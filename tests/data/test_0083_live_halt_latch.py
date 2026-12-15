"""Verify the migration and its active-latch downgrade guard."""

import asyncio
import os
from collections.abc import Iterator
from collections.abc import Sequence
from datetime import UTC
from datetime import datetime
from importlib import import_module
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import create_engine
from sqlalchemy import event
from sqlalchemy import insert
from sqlalchemy import inspect
from sqlalchemy import text
from sqlalchemy.engine import Connection
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import create_async_engine

from snapper.core.live_order_risk import LIVE_CAP_REDUCTION_EXEMPTION
from snapper.data.live_halt_store import SiblingScope
from snapper.data.live_halt_store import committed_same_side_quantity
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Control
from snapper.data.models import LiveHaltLatch
from snapper.data.models import Setting
from snapper.data.models import TradeCommand
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import where_current_revision
from tests.data.conftest import make_alembic_config
from tests.helpers.live_halt import HALT_MARKET
from tests.helpers.live_halt import HALT_WALLET

_MIGRATION = import_module("snapper.data.migrations.versions.0083_live_halt_latch")
_SIBLING_INDEX = "ix_trade_commands_wallet_market_side"
_SIBLING_TABLE = "trade_commands"
_SIBLING_COLUMNS = ("wallet_public_id", "exchange", "instrument", "side", "id")
_OPEN_INTENT = "mode = 'live' AND origin = 'live' AND command_type IN ('create', 'submit')"


def test_sqlite_migration_seeds_released_and_guards_an_active_stop() -> None:
    """Start released, allow one open row, and keep an active stop across a rollback.

    Given: Revision 0083 applied twice to a scratch database.
    When: The latch is set and a downgrade runs before and after its release.
    Then: There is exactly one seeded released row, a second open row is refused,
        and only a released history can be dropped.
    """
    engine = create_engine("sqlite://")
    table = LiveHaltLatch.__table__
    try:
        with engine.begin() as connection, Operations.context(
            MigrationContext.configure(connection)
        ):
            Setting.__table__.create(connection)
            Control.__table__.create(connection)
            TradeCommand.__table__.create(connection)
            _MIGRATION.upgrade()
            _MIGRATION.upgrade()
            policy = connection.execute(
                Setting.__table__.select().where(Setting.key == LIVE_CAP_REDUCTION_EXEMPTION)
            ).one()
            assert (policy.value, policy.category, policy.is_encrypted) == ("false", "risk", False)
            seeded = connection.execute(table.select()).one()
            assert (seeded.state, seeded.actor_kind, seeded.actor) == (
                "released",
                "system",
                "migration 0083",
            )
            assert seeded.episode_id is None and seeded.latched_at is None
            now = datetime.now(UTC)
            row = insert(LiveHaltLatch).values(
                session_id=str(uuid7()),
                sequence_id=1,
                timestamp=now,
                scope="live",
                state="latched",
                reason="test",
                actor_kind="system",
                actor="test",
                latched_at=now,
                episode_id=str(uuid7()),
                known_to=KNOWN_TO_MAX,
            )
            with pytest.raises(IntegrityError, match="UNIQUE"):
                connection.execute(row)
            connection.execute(table.update().values(known_to=now))
            with pytest.raises(IntegrityError, match="CHECK"):
                connection.execute(row.values(episode_id=None))
            connection.execute(row)
            with pytest.raises(RuntimeError, match="Cannot downgrade"):
                _MIGRATION.downgrade()
            connection.execute(table.update().values(known_to=now))
            connection.execute(row.values(state="released", latched_at=None))
            _MIGRATION.downgrade()
            assert "live_halt_latches" not in inspect(connection).get_table_names()
            indexes = {index["name"] for index in inspect(connection).get_indexes(_SIBLING_TABLE)}
            assert _SIBLING_INDEX not in indexes
    finally:
        engine.dispose()


def _postgres_migration(monkeypatch: pytest.MonkeyPatch) -> tuple[MagicMock, list[str]]:
    """Patch the migration onto a recorded PostgreSQL connection.

    Returns:
        The bind and the ordered log of autocommit, DDL and SQL steps.
    """
    steps: list[str] = []
    bind = MagicMock(dialect=SimpleNamespace(name="postgresql"))
    bind.scalars.return_value.all.return_value = ["released"]
    bind.scalar.return_value = 1
    context = MagicMock()
    context.autocommit_block.return_value.__enter__.side_effect = lambda: steps.append("commit")
    context.autocommit_block.return_value.__exit__.side_effect = lambda *_: steps.append("begin")

    def record(name: str) -> MagicMock:
        """Record a DDL call with its index name and keywords."""
        return MagicMock(
            side_effect=lambda *args, **kwargs: steps.append(f"{name}:{args[0]}:{sorted(kwargs)}")
        )

    operations = SimpleNamespace(
        get_bind=lambda: bind,
        get_context=lambda: context,
        execute=lambda sql: steps.append(str(sql)),
        create_index=record("create"),
        drop_index=record("drop"),
        drop_table=record("drop_table"),
        create_table=record("create_table"),
    )
    monkeypatch.setattr(_MIGRATION, "op", operations)
    bind.execute.side_effect = lambda sql, *_: steps.append(str(sql))
    return bind, steps


def test_postgres_builds_the_sibling_index_concurrently_after_the_latch_commits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Never hold a latch or table lock while the trade command index builds.

    Given: A PostgreSQL migration connection.
    When: The sibling index is created and dropped.
    Then: Both run concurrently in an autocommit block, with lock and statement
        timeouts that are reset afterwards, and the drop tolerates a missing index.
    """
    _, steps = _postgres_migration(monkeypatch)
    _MIGRATION._create_sibling_index()
    _MIGRATION._drop_sibling_index()
    bounds = [
        "SET lock_timeout = '5s'",
        "SET statement_timeout = '15min'",
    ]
    resets = ["RESET statement_timeout", "RESET lock_timeout"]
    create = (
        f"create:{_SIBLING_INDEX}:['if_not_exists', 'postgresql_concurrently', 'postgresql_where']"
    )
    drop = f"drop:{_SIBLING_INDEX}:['if_exists', 'postgresql_concurrently', 'table_name']"
    assert steps == [
        "commit",
        *bounds,
        create,
        *resets,
        "begin",
        "commit",
        *bounds,
        drop,
        *resets,
        "begin",
    ]


def test_postgres_downgrade_drops_the_sibling_index_after_the_latch_lock_ends(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Release the latch table lock before any trade command index DDL.

    Given: A PostgreSQL migration connection with a released latch.
    When: Downgrade runs.
    Then: The latch table is locked and dropped, and only after the
        autocommit block commits that transaction is the index dropped.
    """
    _, steps = _postgres_migration(monkeypatch)
    _MIGRATION.downgrade()
    lock = next(i for i, step in enumerate(steps) if "ACCESS EXCLUSIVE" in step)
    commit = steps.index("commit")
    sibling = next(i for i, step in enumerate(steps) if step.startswith(f"drop:{_SIBLING_INDEX}"))
    assert lock < steps.index(f"drop_table:{_MIGRATION._TABLE}:[]") < commit < sibling
    assert all(step.split(":")[2].count("if_exists") for step in steps if step.startswith("drop:"))


def test_postgres_downgrade_checks_the_open_timestamp(monkeypatch: pytest.MonkeyPatch) -> None:
    """Use the PostgreSQL temporal sentinel in the downgrade guard.

    Given: A PostgreSQL migration connection with a still-active halt.
    When: Downgrade checks the active version.
    Then: It includes the PostgreSQL sentinel and refuses to drop the table.
    """
    bind = MagicMock(dialect=SimpleNamespace(name="postgresql"))
    bind.scalars.return_value.all.return_value = ["latched"]
    monkeypatch.setattr(_MIGRATION, "op", SimpleNamespace(get_bind=lambda: bind))
    with pytest.raises(RuntimeError, match="Cannot downgrade"):
        _MIGRATION.downgrade()
    assert [call[0] for call in bind.method_calls] == ["execute", "scalars"]
    assert "ACCESS EXCLUSIVE" in str(bind.execute.call_args.args[0])
    assert "9999-12-31T23:59:59+00:00" in str(bind.scalars.call_args.args[0])


@pytest.mark.asyncio
@pytest.mark.skipif(
    not os.environ.get("PNL_TEST_POSTGRES_URL"), reason="requires scratch PostgreSQL"
)
async def test_postgres_downgrade_waits_for_uncommitted_stop() -> None:
    """A competing downgrade must see the writer's newly committed latch before dropping.

    Given: One connection holds a pending stop.
    When: Downgrade waits for its table lock and the writer commits.
    Then: The guard refuses the downgrade and preserves the stop.
    """
    engine = create_async_engine(os.environ["PNL_TEST_POSTGRES_URL"])
    schema = f"halt_{uuid7().hex}"

    def downgrade(connection: Connection) -> None:
        """Exercise the migration on a private clone of the latch table."""
        with Operations.context(MigrationContext.configure(connection)):
            _MIGRATION.downgrade()

    try:
        async with engine.begin() as setup:
            await setup.execute(text(f"CREATE SCHEMA {schema}"))
            await setup.execute(text(f"SET LOCAL search_path TO {schema}"))
            await setup.run_sync(LiveHaltLatch.__table__.create)
            initial = insert(LiveHaltLatch).values(
                public_id=str(uuid7()),
                session_id=str(uuid7()),
                sequence_id=1,
                timestamp=datetime.now(UTC),
                known_to=KNOWN_TO_MAX,
                scope="live",
                state="released",
                reason="fixture",
                actor_kind="system",
                actor="test",
            )
            await setup.execute(initial)
        async with engine.connect() as writer, engine.connect() as reader:
            await reader.execute(text(f"SET LOCAL search_path TO {schema}"))
            await writer.execute(text(f"SET LOCAL search_path TO {schema}"))
            pid = await reader.scalar(text("SELECT pg_backend_pid()"))
            now = datetime.now(UTC)
            await writer.execute(LiveHaltLatch.__table__.update().values(known_to=now))
            await writer.execute(
                initial.values(
                    state="latched",
                    timestamp=now,
                    latched_at=now,
                    episode_id=str(uuid7()),
                    sequence_id=2,
                )
            )
            task = asyncio.create_task(reader.run_sync(downgrade))
            async with asyncio.timeout(10):
                while not await writer.scalar(
                    text(
                        "SELECT EXISTS (SELECT FROM pg_locks WHERE pid=:pid AND mode='AccessExclusiveLock' AND NOT granted)"
                    ),
                    {"pid": pid},
                ):
                    await asyncio.sleep(0.01)
            await writer.commit()
            with pytest.raises(RuntimeError, match="Cannot downgrade"):
                await task
            await reader.rollback()
            assert (
                await writer.scalar(
                    text(f"SELECT count(*) FROM {schema}.live_halt_latches WHERE state='latched'")
                )
                == 1
            )
    finally:
        async with engine.begin() as cleanup:
            await cleanup.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        await engine.dispose()


@pytest.mark.parametrize("operation", ["upgrade", "downgrade"])
@pytest.mark.parametrize("empty", [False, True])
def test_migration_preserves_damaged_history(operation: str, empty: bool) -> None:
    """Never infer release from a missing current row.

    Given: A previously installed latch with no open version.
    When: An upgrade is replayed or a downgrade is attempted.
    Then: The fault cannot silently become a release or a dropped table.
    """
    engine = create_engine("sqlite://")
    table = LiveHaltLatch.__table__
    try:
        with engine.begin() as connection, Operations.context(
            MigrationContext.configure(connection)
        ):
            Setting.__table__.create(connection)
            Control.__table__.create(connection)
            TradeCommand.__table__.create(connection)
            _MIGRATION.upgrade()
            if empty:
                connection.execute(table.delete())
            else:
                now = datetime.now(UTC)
                connection.execute(
                    table.update().values(
                        state="latched", episode_id=str(uuid7()), latched_at=now, known_to=now
                    )
                )
            if operation == "upgrade":
                _MIGRATION.upgrade()
            else:
                with pytest.raises(RuntimeError, match="Cannot downgrade"):
                    _MIGRATION.downgrade()
            assert (
                connection.scalar(
                    table.select().where(where_current_revision(LiveHaltLatch.known_to))
                )
                is None
            )
            assert len(connection.execute(table.select()).all()) == int(not empty)
    finally:
        engine.dispose()


def _sibling_index_shape(engine: sa.Engine) -> tuple[tuple[str, ...], bool, str] | None:
    """Return the migrated index columns, uniqueness and DDL, or None when absent."""
    for index in sa.inspect(engine).get_indexes(_SIBLING_TABLE):
        if index["name"] == _SIBLING_INDEX:
            with engine.connect() as connection:
                ddl = connection.scalar(
                    text("SELECT sql FROM sqlite_master WHERE name = :name"),
                    {"name": _SIBLING_INDEX},
                )
            columns = tuple(str(name) for name in index["column_names"])
            return columns, bool(index["unique"]), str(ddl)
    return None


def _partial_on_open_intents(ddl: str) -> bool:
    """Tell whether index DDL keeps only current live create and submit commands."""
    return "known_to = '9999-12-31 23:59:59.000000'" in ddl and _OPEN_INTENT in ddl


@pytest.fixture
def migrated_head(migrated_db_path: Path) -> Iterator[tuple[sa.Engine, Config]]:
    """Provide a private database migrated through the current head."""
    db_url = f"sqlite:///{migrated_db_path}"
    engine = sa.create_engine(db_url, future=True)
    try:
        yield engine, make_alembic_config(db_url)
    finally:
        engine.dispose()


def test_0083_creates_the_sibling_scan_index(migrated_head: tuple[sa.Engine, Config]) -> None:
    """The head schema carries the partial wallet, market, side and id index."""
    engine, _ = migrated_head
    shape = _sibling_index_shape(engine)
    assert shape is not None
    assert shape[:2] == (_SIBLING_COLUMNS, False)
    assert _partial_on_open_intents(shape[2])


def test_0083_model_declares_the_sibling_scan_index() -> None:
    """The ORM table declares the same partial index, so both schema sources agree."""
    declared = {index.name: index for index in TradeCommand.__table__.indexes}
    index = declared[_SIBLING_INDEX]
    assert tuple(column.name for column in index.columns) == _SIBLING_COLUMNS
    assert _partial_on_open_intents(str(index.dialect_options["sqlite"]["where"]))
    postgresql = str(index.dialect_options["postgresql"]["where"])
    assert "known_to = '9999-12-31T23:59:59+00:00'" in postgresql
    assert _OPEN_INTENT in postgresql


def test_0083_downgrade_and_upgrade_round_trip_the_sibling_scan_index(
    migrated_head: tuple[sa.Engine, Config],
) -> None:
    """Downgrade removes only the new index and upgrade restores its shape."""
    engine, config = migrated_head
    command.downgrade(config, "0082")
    names = {index["name"] for index in sa.inspect(engine).get_indexes(_SIBLING_TABLE)}
    assert _SIBLING_INDEX not in names
    assert "ix_trade_commands_client_order_id" in names
    command.upgrade(config, "0083")
    shape = _sibling_index_shape(engine)
    assert shape is not None
    assert shape[:2] == (_SIBLING_COLUMNS, False)


async def test_0083_sibling_scan_reads_the_index(migrated_db_path: Path) -> None:
    """Plan the real sibling query on the migrated schema.

    Given: The head-migrated schema.
    When: The live halt sibling scan runs and SQLite explains its statement.
    Then: The trade commands are read through the partial index, which the
        planner can only choose when the query states its predicate literally.
    """
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{migrated_db_path}")
    captured: list[tuple[str, Sequence[object]]] = []

    def capture(
        _conn: sa.Connection,
        _cursor: object,
        statement: str,
        parameters: Sequence[object],
        _context: object,
        _executemany: bool,
    ) -> None:
        """Keep the sibling statement and its parameters."""
        if "trade_commands" in statement and "venue_events" in statement:
            captured.append((statement, parameters))

    event.listen(repository.engine.sync_engine, "before_cursor_execute", capture)
    try:
        async with repository.session() as session:
            scope = SiblingScope(HALT_WALLET, ("kraken", HALT_MARKET), "sell", None, 0)
            claim = await committed_same_side_quantity(session, scope, datetime.now(UTC))
            assert claim == 0
            statement, parameters = captured[-1]
            connection = await session.connection()
            plan = await connection.exec_driver_sql(
                f"EXPLAIN QUERY PLAN {statement}", tuple(parameters)
            )
            details = " ".join(str(row[-1]) for row in plan)
    finally:
        await repository.engine.dispose()
    assert _SIBLING_INDEX in details
