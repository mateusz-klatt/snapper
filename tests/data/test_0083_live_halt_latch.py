"""Verify the migration and its active-latch downgrade guard."""

import asyncio
import os
from datetime import UTC
from datetime import datetime
from importlib import import_module
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import create_engine
from sqlalchemy import insert
from sqlalchemy import inspect
from sqlalchemy import text
from sqlalchemy.engine import Connection
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import create_async_engine

from snapper.core.live_order_risk import LIVE_CAP_REDUCTION_EXEMPTION
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Control
from snapper.data.models import LiveHaltLatch
from snapper.data.models import Setting
from snapper.data.repository import where_current_revision

_MIGRATION = import_module("snapper.data.migrations.versions.0083_live_halt_latch")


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
    finally:
        engine.dispose()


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
