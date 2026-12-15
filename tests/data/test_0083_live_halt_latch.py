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
            kept = {index["name"] for index in inspect(connection).get_indexes(_SIBLING_TABLE)}
            assert _SIBLING_INDEX in kept
            connection.execute(table.update().values(known_to=now))
            connection.execute(row.values(state="released", latched_at=None))
            _MIGRATION.downgrade()
            assert "live_halt_latches" not in inspect(connection).get_table_names()
            indexes = {index["name"] for index in inspect(connection).get_indexes(_SIBLING_TABLE)}
            assert _SIBLING_INDEX not in indexes
    finally:
        engine.dispose()


def _postgres_migration(
    monkeypatch: pytest.MonkeyPatch, states: dict[str, list[str]] | None = None
) -> tuple[MagicMock, list[str]]:
    """Patch the migration onto a recorded PostgreSQL connection.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        states: Index states the validity probe answers in turn, by index
            name. An index without answers reads as missing, then valid.

    Returns:
        The bind and the ordered log of autocommit, DDL and SQL steps.
    """
    steps: list[str] = []
    answers = {} if states is None else states
    bind = MagicMock(dialect=SimpleNamespace(name="postgresql"))
    bind.scalars.return_value.all.return_value = ["released"]

    def scalar(sql: sa.TextClause, parameters: dict[str, str] | None = None) -> str | int | None:
        """Answer the validity probe from the scripted states, else a present setting."""
        if parameters is None:
            return 1
        if "name" not in parameters:
            return "public"
        name = parameters["name"]
        queue = answers.setdefault(name, ["missing", "valid"])
        state = queue.pop(0) if len(queue) > 1 else queue[0]
        steps.append(f"probe:{name}:{state}")
        return None if state == "missing" else state

    bind.scalar.side_effect = scalar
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
        drop_table=MagicMock(side_effect=lambda name: steps.append(f"drop_table:{name}")),
        create_table=record("create_table"),
    )
    monkeypatch.setattr(_MIGRATION, "op", operations)
    bind.execute.side_effect = lambda sql, *_: steps.append(str(sql))
    return bind, steps


_BOUNDS = ["SET lock_timeout = '5s'", "SET statement_timeout = '15min'"]
_RESETS = ["RESET statement_timeout", "RESET lock_timeout"]
_SCAN_INDEXES = (("ix_control_client_message", "control"), (_SIBLING_INDEX, _SIBLING_TABLE))
_CREATE = "['if_not_exists', 'postgresql_concurrently', 'postgresql_where']"
_DROP = "['if_exists', 'postgresql_concurrently', 'schema', 'table_name']"
_LATCH_LOCK = [
    "SET LOCAL lock_timeout = '5s'",
    "LOCK TABLE live_halt_latches IN ACCESS EXCLUSIVE MODE",
]


def test_postgres_rebuilds_an_index_a_failed_concurrent_build_left_invalid(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Replace an INVALID index instead of letting IF NOT EXISTS keep it.

    Given: A PostgreSQL migration whose earlier concurrent sibling build failed.
    When: The upgrade reruns.
    Then: The invalid index is dropped concurrently, built again and checked.
    """
    _, steps = _postgres_migration(monkeypatch, {_SIBLING_INDEX: ["invalid", "valid"]})
    _MIGRATION._create_scan_indexes()
    assert [step for step in steps if _SIBLING_INDEX in step] == [
        f"probe:{_SIBLING_INDEX}:invalid",
        f"drop:{_SIBLING_INDEX}:{_DROP}",
        f"create:{_SIBLING_INDEX}:{_CREATE}",
        f"probe:{_SIBLING_INDEX}:valid",
    ]


def test_postgres_upgrade_fails_unless_the_built_index_is_valid(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fail the upgrade when a concurrent build leaves its index unusable.

    Given: A PostgreSQL migration whose control index stays invalid after its build.
    When: The upgrade builds the scan indexes.
    Then: It raises after resetting its timeouts, before the next index.
    """
    _, steps = _postgres_migration(monkeypatch, {"ix_control_client_message": ["invalid"]})
    with pytest.raises(RuntimeError, match="not valid"):
        _MIGRATION._create_scan_indexes()
    assert steps[-3:] == [*_RESETS, "begin"]
    assert not any(_SIBLING_INDEX in step for step in steps)


def test_postgres_builds_the_scan_indexes_concurrently_after_the_latch_commits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Never hold a latch or table lock while the control and trade command indexes build.

    Given: A PostgreSQL migration connection.
    When: The upgrade runs.
    Then: After the latch table and seeds, both indexes are built concurrently
        in one autocommit block, with lock and statement timeouts reset afterwards.
    """
    _, steps = _postgres_migration(monkeypatch)
    inspector = SimpleNamespace(has_table=lambda _name: True)
    monkeypatch.setattr(_MIGRATION.sa, "inspect", lambda _bind: inspector)
    _MIGRATION.upgrade()
    creates = [
        step
        for name, _ in _SCAN_INDEXES
        for step in (f"probe:{name}:missing", f"create:{name}:{_CREATE}", f"probe:{name}:valid")
    ]
    assert steps[steps.index("commit") :] == ["commit", *_BOUNDS, *creates, *_RESETS, "begin"]
    assert not any(step.startswith("create:ix_control") for step in steps[: steps.index("commit")])


def test_postgres_downgrade_drops_the_scan_indexes_before_the_latch_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Check the release, drop the scan indexes, then lock and drop the latch.

    Given: A PostgreSQL migration connection with a released latch.
    When: Downgrade runs.
    Then: Both scan indexes are dropped concurrently and bounded before the
        latch table lock, whose wait is bounded too, and which then guards
        the second check and the drop.
    """
    _, steps = _postgres_migration(monkeypatch)
    _MIGRATION.downgrade()
    drops = [f"drop:{name}:{_DROP}" for name, _ in _SCAN_INDEXES]
    lock = steps.index(_LATCH_LOCK[1])
    assert steps[: lock + 1] == ["commit", *_BOUNDS, *drops, *_RESETS, "begin", *_LATCH_LOCK]
    assert steps[-1] == f"drop_table:{_MIGRATION._TABLE}"


def test_postgres_downgrade_retries_after_a_failed_concurrent_drop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Leave a retryable schema when a concurrent index drop times out.

    Given: A PostgreSQL migration connection whose sibling index drop times out once.
    When: Downgrade runs, fails, and runs again.
    Then: The failed run resets its timeouts and never touches the latch
        table, and the retry completes the downgrade.
    """
    _, steps = _postgres_migration(monkeypatch)
    drop = _MIGRATION.op.drop_index
    failures = [sa.exc.OperationalError("DROP INDEX", {}, Exception("lock timeout"))]

    def flaky(name: str, **kwargs: str | bool) -> None:
        """Fail the first sibling index drop, as a lock timeout would."""
        if name == _SIBLING_INDEX and failures:
            raise failures.pop()
        drop(name, **kwargs)

    monkeypatch.setattr(_MIGRATION.op, "drop_index", flaky)
    with pytest.raises(sa.exc.OperationalError, match="lock timeout"):
        _MIGRATION.downgrade()
    assert steps[-3:] == [*_RESETS, "begin"]
    assert not any("live_halt_latches" in step for step in steps)
    steps.clear()
    _MIGRATION.downgrade()
    assert steps[-1] == f"drop_table:{_MIGRATION._TABLE}"


def test_postgres_downgrade_checks_the_open_timestamp(monkeypatch: pytest.MonkeyPatch) -> None:
    """Use the PostgreSQL temporal sentinel in the downgrade guard.

    Given: A PostgreSQL migration connection with a still-active halt.
    When: Downgrade checks the active version.
    Then: It includes the PostgreSQL sentinel and refuses before any lock or DDL.
    """
    bind = MagicMock(dialect=SimpleNamespace(name="postgresql"))
    bind.scalars.return_value.all.return_value = ["latched"]
    monkeypatch.setattr(_MIGRATION, "op", SimpleNamespace(get_bind=lambda: bind))
    with pytest.raises(RuntimeError, match="Cannot downgrade"):
        _MIGRATION.downgrade()
    assert [call[0] for call in bind.method_calls] == ["scalars"]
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
            await reader.execute(text(f"SET search_path TO {schema}"))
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
            await reader.commit()
            task = asyncio.create_task(reader.run_sync(_downgrade_in_migration_transaction))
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


def _downgrade_in_migration_transaction(connection: Connection) -> None:
    """Run the downgrade inside a transaction that the migration context owns."""
    context = MigrationContext.configure(connection)
    with context.begin_transaction(), Operations.context(context):
        _MIGRATION.downgrade()


@pytest.mark.asyncio
@pytest.mark.skipif(
    not os.environ.get("PNL_TEST_POSTGRES_URL"), reason="requires scratch PostgreSQL"
)
async def test_postgres_downgrade_survives_a_timed_out_index_drop() -> None:
    """Leave a retryable schema when the concurrent sibling index drop times out.

    Given: A private schema with a released latch and both scan indexes, and
        an open transaction holding a SHARE lock on the trade commands.
    When: Downgrade runs until its bounded concurrent drop times out, the lock
        is released, and downgrade runs again.
    Then: The failed run keeps the latch table, its release and the sibling
        index, and the retry removes all of them.
    """
    engine = create_async_engine(os.environ["PNL_TEST_POSTGRES_URL"])
    schema = f"halt_{uuid7().hex}"
    names = ("live_halt_latches", "ix_control_client_message", _SIBLING_INDEX)

    async def present() -> tuple[bool, ...]:
        """Tell which of the latch table and scan indexes still exist."""
        async with engine.connect() as probe:
            return tuple(
                [
                    await probe.scalar(text(f"SELECT to_regclass('{schema}.{name}') IS NOT NULL"))
                    for name in names
                ]
            )

    try:
        async with engine.begin() as setup:
            await setup.execute(text(f"CREATE SCHEMA {schema}"))
            await setup.execute(text(f"SET LOCAL search_path TO {schema}"))
            await setup.run_sync(LiveHaltLatch.__table__.create)
            await setup.execute(
                insert(LiveHaltLatch).values(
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
            )
            for table, index in (("control", names[1]), ("trade_commands", names[2])):
                await setup.execute(text(f"CREATE TABLE {table} (id integer)"))
                await setup.execute(text(f"CREATE INDEX {index} ON {table} (id)"))
        async with engine.connect() as blocker:
            await blocker.execute(text(f"LOCK TABLE {schema}.trade_commands IN SHARE MODE"))
            async with engine.connect() as migrator:
                await migrator.execute(text(f"SET search_path TO {schema}"))
                await migrator.commit()
                with pytest.raises(sa.exc.DBAPIError, match="lock timeout"):
                    await migrator.run_sync(_downgrade_in_migration_transaction)
            assert await present() == (True, False, True)
            await blocker.rollback()
        async with engine.connect() as migrator:
            await migrator.execute(text(f"SET search_path TO {schema}"))
            await migrator.commit()
            await migrator.run_sync(_downgrade_in_migration_transaction)
            await migrator.commit()
        assert await present() == (False, False, False)
    finally:
        async with engine.begin() as cleanup:
            await cleanup.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        await engine.dispose()


def _create_in_migration_transaction(connection: Connection) -> None:
    """Build the scan indexes inside a transaction that the migration context owns."""
    context = MigrationContext.configure(connection)
    with context.begin_transaction(), Operations.context(context):
        _MIGRATION._create_scan_indexes()


@pytest.mark.asyncio
@pytest.mark.skipif(
    not os.environ.get("PNL_TEST_POSTGRES_URL"), reason="requires scratch PostgreSQL"
)
async def test_postgres_upgrade_replaces_an_invalid_index() -> None:
    """Rebuild a scan index that an interrupted concurrent build left INVALID.

    Given: A private schema with the control and trade command tables and an
        INVALID sibling index of the wrong shape, as a failed build leaves it.
    When: The upgrade builds the scan indexes again.
    Then: Both indexes are valid, and the sibling index is the partial one.
    """
    engine = create_async_engine(os.environ["PNL_TEST_POSTGRES_URL"])
    schema = f"halt_{uuid7().hex}"
    query = (
        "SELECT i.indisvalid, pg_get_indexdef(i.indexrelid) FROM pg_index i "
        "WHERE i.indexrelid = to_regclass(:name)"
    )
    try:
        async with engine.begin() as setup:
            await setup.execute(text(f"CREATE SCHEMA {schema}"))
            for table in ("control", _SIBLING_TABLE):
                await setup.execute(
                    text(f"CREATE TABLE {schema}.{table} (LIKE public.{table} INCLUDING DEFAULTS)")
                )
            await setup.execute(
                text(f"CREATE INDEX {_SIBLING_INDEX} ON {schema}.trade_commands (id)")
            )
            await setup.execute(
                text(
                    "UPDATE pg_index SET indisvalid = false "
                    f"WHERE indexrelid = '{schema}.{_SIBLING_INDEX}'::regclass"
                )
            )
        async with engine.connect() as migrator:
            await migrator.execute(text(f"SET search_path TO {schema}"))
            await migrator.commit()
            await migrator.run_sync(_create_in_migration_transaction)
            await migrator.commit()
            rows = [
                (await migrator.execute(text(query), {"name": name})).one()
                for name, _ in _SCAN_INDEXES
            ]
        assert [valid for valid, _ in rows] == [True, True]
        assert "WHERE" in rows[1][1] and "wallet_public_id" in rows[1][1]
    finally:
        async with engine.begin() as cleanup:
            await cleanup.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.skipif(
    not os.environ.get("PNL_TEST_POSTGRES_URL"), reason="requires scratch PostgreSQL"
)
async def test_postgres_upgrade_ignores_a_same_named_index_of_another_schema() -> None:
    """Probe and rebuild only the index that belongs to the migrated table.

    Given: A schema first on the search path whose unrelated table has an
        INVALID index named like the control scan index, and the migrated
        tables in the next schema.
    When: The upgrade builds the scan indexes.
    Then: Both scan indexes are valid on the migrated tables, and the other
        schema's index is left as it was.
    """
    engine = create_async_engine(os.environ["PNL_TEST_POSTGRES_URL"])
    app, shadow = f"halt_{uuid7().hex}", f"shadow_{uuid7().hex}"
    decoy = "ix_control_client_message"
    owner = (
        "SELECT n.nspname, i.indisvalid FROM pg_index i "
        "JOIN pg_class c ON c.oid = i.indexrelid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE c.relname = :name AND n.nspname IN (:app, :shadow)"
    )
    try:
        async with engine.begin() as setup:
            for schema in (app, shadow):
                await setup.execute(text(f"CREATE SCHEMA {schema}"))
            for table in ("control", _SIBLING_TABLE):
                await setup.execute(
                    text(f"CREATE TABLE {app}.{table} (LIKE public.{table} INCLUDING DEFAULTS)")
                )
            await setup.execute(text(f"CREATE TABLE {shadow}.decoy (id integer)"))
            await setup.execute(text(f"CREATE INDEX {decoy} ON {shadow}.decoy (id)"))
            await setup.execute(
                text(
                    "UPDATE pg_index SET indisvalid = false "
                    f"WHERE indexrelid = '{shadow}.{decoy}'::regclass"
                )
            )
        async with engine.connect() as migrator:
            await migrator.execute(text(f"SET search_path TO {shadow}, {app}"))
            await migrator.commit()
            await migrator.run_sync(_create_in_migration_transaction)
            await migrator.commit()
            found = {
                name: sorted(
                    (str(schema), bool(valid))
                    for schema, valid in await migrator.execute(
                        text(owner), {"name": name, "app": app, "shadow": shadow}
                    )
                )
                for name, _ in _SCAN_INDEXES
            }
        assert found[decoy] == sorted([(app, True), (shadow, False)])
        assert found[_SIBLING_INDEX] == [(app, True)]
    finally:
        async with engine.begin() as cleanup:
            for schema in (app, shadow):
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
