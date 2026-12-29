"""Verify the additive storage migration on an existing SQLite binding."""

from importlib import import_module

import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations

_MIGRATION = import_module("snapper.data.migrations.versions.0095_android_push_preview_key")


def test_0095_adds_nullable_preview_storage_and_preserves_existing_binding() -> None:
    """Exercise revision 0095 without turning on previews for existing bindings.

    Given: A database with an existing Android notification binding.
    When: Revision 0095 upgrades and then downgrades the notification device table.
    Then: The binding retains its identity and the new storage initially contains no key.
    """
    engine = sa.create_engine("sqlite://")
    with engine.begin() as connection:
        connection.exec_driver_sql("CREATE TABLE notification_devices (id INTEGER PRIMARY KEY)")
        connection.exec_driver_sql("INSERT INTO notification_devices (id) VALUES (42)")
        with Operations.context(MigrationContext.configure(connection)):
            _MIGRATION.upgrade()
            assert connection.exec_driver_sql(
                "SELECT id, android_preview_key_encrypted FROM notification_devices"
            ).one() == (42, None)
            _MIGRATION.downgrade()
        columns = sa.inspect(connection).get_columns("notification_devices")
        assert [column["name"] for column in columns] == ["id"]
        assert connection.exec_driver_sql("SELECT id FROM notification_devices").scalar_one() == 42
    engine.dispose()
