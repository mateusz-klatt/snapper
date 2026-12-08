"""Verify AI principal defaults and operator settings across migration 0079."""

from pathlib import Path

from alembic import command
from alembic.migration import MigrationContext
from sqlalchemy import create_engine
from sqlalchemy import select
from sqlalchemy import update

from snapper.data.models import Setting
from tests.data.conftest import make_alembic_config


def test_0079_seeds_and_preserves_ai_principal_limits(migrated_db_path: Path) -> None:
    """Upgrade seeds both rows and downgrade or re-upgrade preserves owner edits.

    Given: A scratch database upgraded to Alembic head.
    When: The data migration downgrades to 0078 and upgrades after an owner edit.
    Then: Both defaults are seeded once and the configured value is retained.
    """
    url = f"sqlite:///{migrated_db_path}"
    config = make_alembic_config(url)
    engine = create_engine(url)
    select_limits = (
        select(Setting.key, Setting.value, Setting.category)
        .where(Setting.category == "ai_integration")
        .order_by(Setting.id)
    )
    try:
        with engine.begin() as connection:
            assert MigrationContext.configure(connection).get_current_revision() == "0079"
            assert connection.execute(select_limits).all() == [
                ("max_ai_delegates_per_owner", "10", "ai_integration"),
                ("max_ai_researchers_per_owner", "5", "ai_integration"),
            ]
            connection.execute(
                update(Setting)
                .where(Setting.key == "max_ai_researchers_per_owner")
                .values(value="12")
            )
        expected = [
            ("max_ai_delegates_per_owner", "10", "ai_integration"),
            ("max_ai_researchers_per_owner", "12", "ai_integration"),
        ]
        command.downgrade(config, "0078")
        with engine.connect() as connection:
            assert MigrationContext.configure(connection).get_current_revision() == "0078"
            assert connection.execute(select_limits).all() == expected
        command.upgrade(config, "0079")
        with engine.connect() as connection:
            assert MigrationContext.configure(connection).get_current_revision() == "0079"
            assert connection.execute(select_limits).all() == expected
    finally:
        engine.dispose()
