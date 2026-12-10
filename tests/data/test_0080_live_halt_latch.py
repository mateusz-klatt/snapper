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

from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import LiveHaltLatch

_MIGRATION = import_module("snapper.data.migrations.versions.0080_live_halt_latch")


def test_sqlite_migration_refuses_downgrade_until_latch_is_released() -> None:
    """Keep the active stop across a migration rollback attempt.

    Given: Revision 0080 on a scratch database with an active latch.
    When: A downgrade is attempted before and after the latch closes.
    Then: Only the fully released history can be discarded by downgrade.
    """
    engine = create_engine("sqlite://")
    try:
        with engine.begin() as connection, Operations.context(
            MigrationContext.configure(connection)
        ):
            _MIGRATION.upgrade()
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
            )
            connection.execute(row.values(known_to=KNOWN_TO_MAX))
            with pytest.raises(IntegrityError, match="UNIQUE"):
                connection.execute(row.values(known_to=KNOWN_TO_MAX))
            with pytest.raises(RuntimeError, match="Cannot downgrade"):
                _MIGRATION.downgrade()
            table = LiveHaltLatch.__table__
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
