"""Verify the migration and its active-latch downgrade guard."""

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
from sqlalchemy.exc import IntegrityError

from snapper.core.live_order_risk import LIVE_CAP_REDUCTION_EXEMPTION
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import LiveHaltLatch
from snapper.data.models import Setting

_MIGRATION = import_module("snapper.data.migrations.versions.0082_live_halt_latch")


def test_sqlite_migration_seeds_released_and_guards_an_active_stop() -> None:
    """Start released, allow one open row, and keep an active stop across a rollback.

    Given: Revision 0082 applied twice to a scratch database.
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
                "migration 0082",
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
    bind.scalar.return_value = 1
    monkeypatch.setattr(_MIGRATION, "op", SimpleNamespace(get_bind=lambda: bind))
    with pytest.raises(RuntimeError, match="Cannot downgrade"):
        _MIGRATION.downgrade()
    assert "9999-12-31T23:59:59+00:00" in str(bind.scalar.call_args.args[0])
