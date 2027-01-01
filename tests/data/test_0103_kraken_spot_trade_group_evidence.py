"""Verify physical immutability and safe rollback of Spot trade-group proof."""

import sqlite3
from contextlib import closing
from importlib import import_module
from io import StringIO
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.operations import Operations

from snapper.data.kraken_spot_trade_group_triggers import install_kraken_spot_trade_group_triggers
from snapper.data.models import KrakenSpotTradeGroupEvidence
from snapper.data.repository import DatabaseRepository

_MIGRATION = import_module("snapper.data.migrations.versions.0103_kraken_spot_trade_group_evidence")
_TABLE = "kraken_spot_trade_group_evidence"
_ALEMBIC_INI = Path(__file__).resolve().parents[2] / "alembic.ini"


def _insert_proof(
    connection: sa.Connection, *, verb: str = "INSERT", account: str = "account"
) -> None:
    """Record a synthetic proof using ordinary SQLite statement bindings."""
    connection.exec_driver_sql(
        f"{verb} INTO {_TABLE} (wallet_public_id, account_scope, credential_public_id, "
        "credential_timestamp, aggregate_refid, order_id, observed_at, proof_json) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        (
            "00000000-0000-7000-8000-000000000101",
            account,
            "00000000-0000-7000-8000-000000000201",
            "2027-01-01 19:00:00",
            "aggregate",
            "order",
            "2027-01-01 20:00:00",
            "{}",
        ),
    )


def test_trade_group_migration_leaves_existing_ledger_rows_intact() -> None:
    """Exercise the migration on a database with existing exchange evidence.

    Given: A stored ledger row from before the trade-group feature.
    When: The additive migration is upgraded and then explicitly downgraded.
    Then: Only the proof table changes and the existing ledger row survives.
    """
    engine = sa.create_engine("sqlite://")
    try:
        with engine.begin() as connection:
            connection.exec_driver_sql("CREATE TABLE venue_ledger_entries (id INTEGER PRIMARY KEY)")
            connection.exec_driver_sql("INSERT INTO venue_ledger_entries (id) VALUES (9)")
            with Operations.context(MigrationContext.configure(connection)):
                _MIGRATION.upgrade()
                keys = sa.inspect(connection).get_pk_constraint(_TABLE)
                assert keys["constrained_columns"] == [
                    "wallet_public_id",
                    "account_scope",
                    "credential_public_id",
                    "credential_timestamp",
                    "aggregate_refid",
                ]
                _MIGRATION.downgrade()
            assert sa.inspect(connection).get_table_names() == ["venue_ledger_entries"]
            assert (
                connection.exec_driver_sql("SELECT id FROM venue_ledger_entries").scalar_one() == 9
            )
    finally:
        engine.dispose()


@pytest.mark.parametrize("from_model", [False, True])
def test_sqlite_proof_rejects_update_delete_and_replace(from_model: bool) -> None:
    """Protect committed evidence from SQLite mutation syntax on either schema path.

    Args:
        from_model: Create the schema using repository metadata instead of Alembic.

    Given: A recorded proof and SQLite's default nonrecursive trigger mode.
    When: An update, delete, or replacement of that identity is attempted.
    Then: Each operation fails, while inserting that reference for a different account succeeds.
    """
    repository = DatabaseRepository("sqlite://")
    engine = repository.engine
    try:
        if from_model:
            repository.create_all()
        with engine.begin() as connection:
            connection.exec_driver_sql("PRAGMA recursive_triggers = OFF")
            if not from_model:
                with Operations.context(MigrationContext.configure(connection)):
                    _MIGRATION.upgrade()
            _insert_proof(connection)
            with pytest.raises(sa.exc.IntegrityError, match="append-only"):
                connection.exec_driver_sql(f"UPDATE {_TABLE} SET proof_json = 'changed'")
            with pytest.raises(sa.exc.IntegrityError, match="append-only"):
                connection.exec_driver_sql(f"DELETE FROM {_TABLE}")
            with pytest.raises(sa.exc.IntegrityError, match="append-only"):
                _insert_proof(connection, verb="INSERT OR REPLACE")
            _insert_proof(connection, account="other-account")
            assert connection.exec_driver_sql(
                f"SELECT account_scope, proof_json FROM {_TABLE} ORDER BY account_scope"
            ).all() == [("account", "{}"), ("other-account", "{}")]
    finally:
        engine.dispose()


def test_real_alembic_refuses_populated_downgrade_and_keeps_revision(tmp_path: Path) -> None:
    """Preserve the proof and revision on a refused downgrade.

    Args:
        tmp_path: Isolated directory for the migrated SQLite database.

    Given: A SQLite database migrated all the way to 0102 with Alembic.
    When: An empty downgrade is followed by a populated downgrade.
    Then: Only the empty downgrade succeeds and the recorded proof stays at revision 0103.
    """
    url = f"sqlite:///{tmp_path / 'spot-group-proof.sqlite'}"
    config = Config(str(_ALEMBIC_INI))
    config.set_main_option("sqlalchemy.url", url)
    command.upgrade(config, "0103")
    command.downgrade(config, "0102")
    engine = sa.create_engine(url)
    try:
        with engine.connect() as connection:
            assert MigrationContext.configure(connection).get_current_revision() == "0102"
            assert not sa.inspect(connection).has_table(_TABLE)
        command.upgrade(config, "0103")
        with engine.begin() as connection:
            _insert_proof(connection)
        with pytest.raises(RuntimeError, match="recorded Kraken Spot trade group proof exists"):
            command.downgrade(config, "0102")
        with engine.connect() as connection:
            assert MigrationContext.configure(connection).get_current_revision() == "0103"
            assert connection.exec_driver_sql(
                f"SELECT aggregate_refid, proof_json FROM {_TABLE}"
            ).one() == ("aggregate", "{}")
    finally:
        engine.dispose()


def test_sqlite_downgrade_fences_competing_insert_with_existing_transaction(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Hold the SQLite write lock across the emptiness check and table removal.

    Args:
        tmp_path: Isolated directory for the SQLite database.
        monkeypatch: Test patching for the final Alembic drop operation.

    Given: An empty table and an existing deferred migration transaction.
    When: A second connection attempts to reserve a write before the table drops.
    Then: The second writer is excluded even though the migration had already issued BEGIN.
    """
    path = tmp_path / "spot-group-fence.sqlite"
    engine = sa.create_engine(f"sqlite:///{path}")
    try:
        with engine.begin() as connection, Operations.context(
            MigrationContext.configure(connection)
        ):
            _MIGRATION.upgrade()
        with closing(sqlite3.connect(path, timeout=0)) as writer, engine.begin() as connection:
            connection.exec_driver_sql("BEGIN")
            ops = MagicMock()
            ops.get_context.return_value.as_sql = False
            ops.get_bind.return_value = connection

            def drop_table(table_name: str) -> None:
                """Verify write exclusion at the precise point before the empty table drops."""
                with pytest.raises(sqlite3.OperationalError, match="database is locked"):
                    writer.execute("BEGIN IMMEDIATE")
                connection.exec_driver_sql(f"DROP TABLE {table_name}")

            ops.drop_table.side_effect = drop_table
            monkeypatch.setattr(_MIGRATION, "op", ops)
            _MIGRATION.downgrade()
        assert not sa.inspect(engine).has_table(_TABLE)
    finally:
        engine.dispose()


@pytest.mark.parametrize("dialect", ["postgresql", "sqlite"])
def test_offline_upgrade_renders_dialect_guards(dialect: str) -> None:
    """Keep offline upgrade DDL available for both supported databases.

    Args:
        dialect: Database dialect used by the Alembic SQL output compiler.

    Given: An offline upgrade context targeting SQLite or PostgreSQL.
    When: Revision 0103 renders its schema.
    Then: It includes the appropriate mutation guards and starts no live transaction.
    """
    output = StringIO()
    config = Config(str(_ALEMBIC_INI), output_buffer=output)
    config.set_main_option("sqlalchemy.url", f"{dialect}://")
    command.upgrade(config, "0102:0103", sql=True)
    sql = output.getvalue()
    assert f"CREATE TABLE {_TABLE}" in sql
    assert "BEGIN IMMEDIATE" not in sql
    if dialect == "postgresql":
        assert f"BEFORE UPDATE OR DELETE ON {_TABLE}" in sql
        assert f"BEFORE TRUNCATE ON {_TABLE}" in sql
        assert f"ENABLE ALWAYS TRIGGER {_TABLE}_reject_mutation" in sql
        assert f"ENABLE ALWAYS TRIGGER {_TABLE}_reject_truncate" in sql
        assert "EXECUTE FUNCTION margin_cash_reject_evidence_mutation()" in sql
    else:
        assert f"BEFORE UPDATE ON {_TABLE}" in sql
        assert f"BEFORE DELETE ON {_TABLE}" in sql
        assert f"BEFORE INSERT ON {_TABLE}" in sql


def test_postgresql_model_installs_shared_function_before_always_enabled_guards() -> None:
    """Verify PostgreSQL model DDL can create the evidence table independently.

    Given: A model-created table with no prior margin cash evidence tables.
    When: The PostgreSQL dialect emits its DDL.
    Then: The shared function precedes guards for updates, deletes, and truncation.
    """
    statements: list[str] = []

    def record(statement: object, *args: object, **kwargs: object) -> None:
        """Record generated statements in execution order."""
        statements.append(str(statement))

    connection = sa.create_mock_engine("postgresql://", record)
    KrakenSpotTradeGroupEvidence.__table__.create(connection)
    assert statements[1].startswith(
        "CREATE OR REPLACE FUNCTION margin_cash_reject_evidence_mutation()"
    )
    assert statements[2:] == [
        (
            f"CREATE TRIGGER {_TABLE}_reject_mutation BEFORE UPDATE OR DELETE ON {_TABLE} "
            "FOR EACH ROW EXECUTE FUNCTION margin_cash_reject_evidence_mutation()"
        ),
        f"ALTER TABLE {_TABLE} ENABLE ALWAYS TRIGGER {_TABLE}_reject_mutation",
        (
            f"CREATE TRIGGER {_TABLE}_reject_truncate BEFORE TRUNCATE ON {_TABLE} "
            "FOR EACH STATEMENT EXECUTE FUNCTION margin_cash_reject_evidence_mutation()"
        ),
        f"ALTER TABLE {_TABLE} ENABLE ALWAYS TRIGGER {_TABLE}_reject_truncate",
    ]


def test_model_rejects_dialect_without_physical_guards() -> None:
    """Reject model guard installation for an unsupported database dialect.

    Given: A model DDL connection for an unrecognized dialect.
    When: The append-only guards are requested.
    Then: Installation fails without attempting DDL.
    """
    connection = MagicMock()
    connection.dialect.name = "other"
    with pytest.raises(NotImplementedError, match="requires SQLite or PostgreSQL"):
        install_kraken_spot_trade_group_triggers(connection)
    connection.execute.assert_not_called()


def test_offline_downgrade_fails_without_reading_evidence(monkeypatch: pytest.MonkeyPatch) -> None:
    """Refuse offline rollback because only the live database can prove emptiness.

    Args:
        monkeypatch: Test patching for Alembic's offline context.

    Given: An offline migration context.
    When: Revision 0103 is downgraded.
    Then: It refuses before looking up a bind or emitting a table drop.
    """
    ops = MagicMock()
    ops.get_context.return_value.as_sql = True
    monkeypatch.setattr(_MIGRATION, "op", ops)
    with pytest.raises(RuntimeError, match="must inspect the database"):
        _MIGRATION.downgrade()
    ops.get_bind.assert_not_called()
    ops.drop_table.assert_not_called()


@pytest.mark.parametrize(
    ("isolation", "stored"),
    [("READ COMMITTED", False), ("READ COMMITTED", True), ("REPEATABLE READ", False)],
)
def test_postgresql_downgrade_checks_current_evidence_after_exclusive_lock(
    monkeypatch: pytest.MonkeyPatch, isolation: str, stored: bool
) -> None:
    """Require PostgreSQL to inspect the latest evidence after locking out writers.

    Args:
        monkeypatch: Test patching for Alembic's bound PostgreSQL connection.
        isolation: The connection's active transaction isolation.
        stored: Whether the locked query finds a committed proof row.

    Given: A PostgreSQL migration connection with a known isolation and evidence status.
    When: Revision 0103 is downgraded.
    Then: Only an empty table under a read-committed write fence is removed.
    """
    bind = MagicMock()
    bind.dialect.name = "postgresql"
    bind.get_isolation_level.return_value = isolation
    bind.scalar.return_value = 1 if stored else None
    ops = MagicMock()
    ops.get_context.return_value.as_sql = False
    ops.get_bind.return_value = bind
    monkeypatch.setattr(_MIGRATION, "op", ops)
    if isolation != "READ COMMITTED":
        with pytest.raises(RuntimeError, match="requires READ COMMITTED"):
            _MIGRATION.downgrade()
        bind.execute.assert_not_called()
        bind.scalar.assert_not_called()
        ops.drop_table.assert_not_called()
        return
    if stored:
        with pytest.raises(RuntimeError, match="recorded Kraken Spot trade group proof exists"):
            _MIGRATION.downgrade()
        ops.drop_table.assert_not_called()
    else:
        _MIGRATION.downgrade()
        ops.drop_table.assert_called_once_with(_TABLE)
    assert [method[0] for method in bind.method_calls] == [
        "get_isolation_level",
        "execute",
        "scalar",
    ]
    assert str(bind.execute.call_args.args[0]) == f"LOCK TABLE {_TABLE} IN ACCESS EXCLUSIVE MODE"


@pytest.mark.parametrize(
    ("autocommit", "message"),
    [(True, "caller-controlled transactions"), (False, "physical SQLite transaction")],
)
def test_sqlite_upgrade_rejects_missing_atomic_transaction(
    monkeypatch: pytest.MonkeyPatch, autocommit: bool, message: str
) -> None:
    """Refuse to add proof storage when the physical SQLite transaction is unavailable.

    Args:
        monkeypatch: Test patching for the migration connection.
        autocommit: Whether the SQLite driver implicitly commits each operation.
        message: Expected refusal reason.

    Given: A simulated SQLite driver that cannot retain a physical transaction.
    When: Revision 0103 attempts to create its table and triggers.
    Then: It fails before creating the table.
    """
    bind = MagicMock()
    bind.dialect.name = "sqlite"
    bind.connection.driver_connection.autocommit = autocommit
    bind.connection.driver_connection.in_transaction = False
    ops = MagicMock()
    ops.get_bind.return_value = bind
    ops.get_context.return_value.as_sql = False
    monkeypatch.setattr(_MIGRATION, "op", ops)
    with pytest.raises(RuntimeError, match=message):
        _MIGRATION.upgrade()
    ops.create_table.assert_not_called()


def test_unknown_dialect_cannot_create_an_unguarded_table(monkeypatch: pytest.MonkeyPatch) -> None:
    """Refuse a database dialect for which immutable proof guards are undefined.

    Args:
        monkeypatch: Test patching for the migration connection.

    Given: An unsupported database dialect.
    When: Revision 0103 starts an upgrade.
    Then: It never creates an unguarded proof table.
    """
    ops = MagicMock()
    ops.get_bind.return_value.dialect.name = "other"
    monkeypatch.setattr(_MIGRATION, "op", ops)
    with pytest.raises(NotImplementedError, match="requires SQLite or PostgreSQL"):
        _MIGRATION.upgrade()
    ops.create_table.assert_not_called()
