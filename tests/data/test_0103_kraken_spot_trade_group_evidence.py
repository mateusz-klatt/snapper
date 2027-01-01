"""Verify that the Spot trade-group migration is additive and reversible."""

from importlib import import_module

import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations

_MIGRATION = import_module("snapper.data.migrations.versions.0103_kraken_spot_trade_group_evidence")


def test_trade_group_migration_leaves_existing_ledger_rows_intact() -> None:
    """Exercise the migration on a database with existing exchange evidence.

    Given: A stored ledger row from before the trade-group feature.
    When: The additive migration is upgraded and then explicitly downgraded.
    Then: Only the proof table changes and the existing ledger row survives.
    """
    engine = sa.create_engine("sqlite://")
    with engine.begin() as connection:
        connection.exec_driver_sql("CREATE TABLE venue_ledger_entries (id INTEGER PRIMARY KEY)")
        connection.exec_driver_sql("INSERT INTO venue_ledger_entries (id) VALUES (9)")
        with Operations.context(MigrationContext.configure(connection)):
            _MIGRATION.upgrade()
            keys = sa.inspect(connection).get_pk_constraint("kraken_spot_trade_group_evidence")
            assert keys["constrained_columns"] == [
                "wallet_public_id",
                "account_scope",
                "credential_public_id",
                "credential_timestamp",
                "aggregate_refid",
            ]
            _MIGRATION.downgrade()
        assert sa.inspect(connection).get_table_names() == ["venue_ledger_entries"]
        assert connection.exec_driver_sql("SELECT id FROM venue_ledger_entries").scalar_one() == 9
    engine.dispose()
