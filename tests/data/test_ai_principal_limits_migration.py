"""Tests for migration 0078 and its configuration defaults."""

import importlib

from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import create_engine
from sqlalchemy import select
from sqlalchemy import update

from snapper.data.models import Setting


def test_ai_principal_limits_migration_seeds_and_preserves_settings() -> None:
    """Upgrade seeds both rows and downgrade or re-upgrade preserves owner edits.

    Given: An existing database with the settings table.
    When: The data migration upgrades, then downgrades and upgrades after an owner edit.
    Then: Both defaults are seeded once and the configured value is retained.
    """
    migration = importlib.import_module("snapper.data.migrations.versions.0078_ai_principal_limits")
    engine = create_engine("sqlite://")
    settings = Setting.__table__
    with engine.begin() as connection:
        settings.create(connection)
        with Operations.context(MigrationContext.configure(connection)):
            migration.upgrade()
            select_limits = select(Setting.key, Setting.value, Setting.category)
            assert connection.execute(select_limits).all() == [
                ("max_ai_delegates_per_owner", "10", "ai_integration"),
                ("max_ai_researchers_per_owner", "5", "ai_integration"),
            ]
            connection.execute(
                update(Setting)
                .where(Setting.key == "max_ai_researchers_per_owner")
                .values(value="12")
            )
            migration.downgrade()
            migration.upgrade()
            assert connection.execute(select_limits).all() == [
                ("max_ai_delegates_per_owner", "10", "ai_integration"),
                ("max_ai_researchers_per_owner", "12", "ai_integration"),
            ]
    engine.dispose()
