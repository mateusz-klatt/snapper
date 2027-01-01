"""Check the migration that adds the funding of the futures keeper's rounds (#1431)."""

from importlib import import_module

import sqlalchemy as sa
from alembic.operations import Operations
from alembic.runtime.migration import MigrationContext

from snapper.data.models import FuturesKeeperRoundFunding

_MIGRATION = import_module("snapper.data.migrations.versions.0102_futures_keeper_round_funding")
_TABLE = FuturesKeeperRoundFunding.__tablename__


def test_upgrade_builds_the_table_of_the_model_and_downgrade_removes_only_it() -> None:
    """The older image has to run on the new schema, so nothing else may change.

    Given: A database with one record in the keeper's journal.
    When: The revision is upgraded and downgraded.
    Then: The new table has the columns and rules of the model, and afterwards only the
        record is left.
    """
    engine = sa.create_engine("sqlite://")
    try:
        with engine.begin() as connection:
            connection.exec_driver_sql("CREATE TABLE futures_keeper_records (event TEXT)")
            connection.exec_driver_sql("INSERT INTO futures_keeper_records VALUES ('sent')")
            with Operations.context(MigrationContext.configure(connection)):
                _MIGRATION.upgrade()
                inspector = sa.inspect(connection)
                columns = {
                    column["name"]: column["nullable"] for column in inspector.get_columns(_TABLE)
                }
                rules = {rule["name"] for rule in inspector.get_check_constraints(_TABLE)}
                _MIGRATION.downgrade()
            left = sa.inspect(connection).get_table_names()
            events = connection.exec_driver_sql("SELECT event FROM futures_keeper_records").all()
    finally:
        engine.dispose()

    model = FuturesKeeperRoundFunding.__table__
    assert columns == {column.name: column.nullable for column in model.columns}
    assert rules == {
        "ck_futures_keeper_round_funding_amount",
        "ck_futures_keeper_round_funding_status",
    }
    assert left == ["futures_keeper_records"]
    assert [tuple(row) for row in events] == [("sent",)]
