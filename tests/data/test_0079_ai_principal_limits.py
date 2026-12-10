"""Verify AI principal defaults and operator settings across migration 0079."""

from datetime import UTC
from datetime import datetime
from pathlib import Path
from uuid import uuid7

from alembic import command
from alembic.migration import MigrationContext
from sqlalchemy import Connection
from sqlalchemy import create_engine
from sqlalchemy import insert
from sqlalchemy import select
from sqlalchemy import update

from snapper.data.models import Setting
from tests.data.conftest import make_alembic_config

_LIMIT_DEFAULTS = [
    ("max_ai_delegates_per_owner", "10", "ai_integration"),
    ("max_ai_researchers_per_owner", "5", "ai_integration"),
]
_LIMIT_KEYS = tuple(key for key, _, _ in _LIMIT_DEFAULTS)


def _edit_limits(connection: Connection) -> None:
    """Close both default versions and create operator-edited successors."""
    old_rows = connection.execute(
        select(Setting.key, Setting.public_id).where(Setting.key.in_(_LIMIT_KEYS))
    ).all()
    now = datetime.now(UTC)
    session_id = str(uuid7())
    connection.execute(update(Setting).where(Setting.key.in_(_LIMIT_KEYS)).values(known_to=now))
    connection.execute(
        insert(Setting),
        [
            {
                "key": key,
                "public_id": public_id,
                "value": "12",
                "category": "ai_integration",
                "updated_by": "operator",
                "timestamp": now,
                "session_id": session_id,
                "sequence_id": sequence,
            }
            for sequence, (key, public_id) in enumerate(old_rows, start=1)
        ],
    )


def test_0079_downgrade_removes_only_ai_limit_history(tmp_path: Path) -> None:
    """Keep upgrade idempotent and clear both limits on a real downgrade.

    Given: A head database stepped back to 0079, where both limits have operator-edited versions
        and an unrelated setting shares their category.
    When: The upgrade is retried, then the migration is downgraded and reapplied.
    Then: The retry preserves edits, the downgrade removes all limit versions, and re-upgrade seeds defaults.
    """
    url = f"sqlite:///{tmp_path / 'ai-principal-limits.db'}"
    config = make_alembic_config(url)
    command.upgrade(config, "0079")
    engine = create_engine(url)
    select_limits = (
        select(Setting.key, Setting.value, Setting.category)
        .where(Setting.key.in_(_LIMIT_KEYS))
        .order_by(Setting.id)
    )
    select_other_settings = (
        select(Setting).where(Setting.key.not_in(_LIMIT_KEYS)).order_by(Setting.id)
    )
    try:
        command.downgrade(config, "0079")
        with engine.begin() as connection:
            assert MigrationContext.configure(connection).get_current_revision() == "0079"
            assert connection.execute(select_limits).all() == _LIMIT_DEFAULTS
            _edit_limits(connection)
            edited = connection.execute(select_limits).all()
            assert len(edited) == 4
            connection.execute(
                insert(Setting).values(
                    key="unrelated_ai_setting",
                    value="keep",
                    category="ai_integration",
                    timestamp=datetime.now(UTC),
                    session_id=str(uuid7()),
                    sequence_id=1,
                )
            )
            other_settings = connection.execute(select_other_settings).all()
        command.stamp(config, "0078")
        command.upgrade(config, "0079")
        with engine.connect() as connection:
            assert connection.execute(select_limits).all() == edited
        command.downgrade(config, "0078")
        with engine.connect() as connection:
            assert MigrationContext.configure(connection).get_current_revision() == "0078"
            assert connection.execute(select_limits).all() == []
            assert connection.execute(select_other_settings).all() == other_settings
        command.upgrade(config, "0079")
        with engine.connect() as connection:
            assert MigrationContext.configure(connection).get_current_revision() == "0079"
            assert connection.execute(select_limits).all() == _LIMIT_DEFAULTS
            assert connection.execute(select_other_settings).all() == other_settings
    finally:
        engine.dispose()
