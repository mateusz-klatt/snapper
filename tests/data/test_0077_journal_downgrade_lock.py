"""Write-lock branches for the one-shot journal downgrade."""

import os
from importlib import import_module
from unittest.mock import MagicMock
from unittest.mock import patch
from uuid import uuid4

import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy.engine.url import make_url

_MIGRATION = import_module("snapper.data.migrations.versions.0077_oneshot_roundtrip_journal")


class _Driver:
    """Expose SQLite transaction flags, including a second read after BEGIN."""

    def __init__(self, first: object, retained: object, *, autocommit: bool = False) -> None:
        """Store the flags the downgrade reads."""
        self.autocommit = autocommit
        self._first = first
        self._retained = retained
        self.reads = 0

    @property
    def in_transaction(self) -> object:
        """Return the pre-lock flag once, then the flag after the lock statement."""
        self.reads += 1
        if self.reads == 1:
            return self._first
        return self._retained


def _sqlite(driver: _Driver) -> MagicMock:
    """Return a connection whose dialect is SQLite."""
    connection = MagicMock()
    connection.dialect.name = "sqlite"
    connection.connection.driver_connection = driver
    return connection


def _postgres(isolation: str) -> MagicMock:
    """Return a connection whose dialect is PostgreSQL."""
    connection = MagicMock()
    connection.dialect.name = "postgresql"
    connection.get_isolation_level.return_value = isolation
    return connection


def test_postgresql_downgrade_takes_access_exclusive() -> None:
    """PostgreSQL locks the journal before the row count.

    Given: A PostgreSQL connection in READ COMMITTED.
    When: Downgrade locks the empty journal.
    Then: It takes ACCESS EXCLUSIVE and drops the table.
    """
    connection = _postgres("READ COMMITTED")
    connection.execute.return_value.scalar.return_value = 0
    operations = MagicMock(get_bind=MagicMock(return_value=connection))
    with patch.object(_MIGRATION, "op", operations):
        _MIGRATION.downgrade()
    statement = str(connection.execute.call_args_list[0].args[0])
    assert "LOCK TABLE oneshot_roundtrip_journal IN ACCESS EXCLUSIVE MODE" in statement
    operations.drop_table.assert_called_once_with("oneshot_roundtrip_journal")


def test_postgresql_downgrade_refuses_another_isolation() -> None:
    """A PostgreSQL connection outside READ COMMITTED does not lock.

    Given: A PostgreSQL connection in REPEATABLE READ.
    When: Downgrade tries to lock the journal.
    Then: It raises before the lock statement.
    """
    connection = _postgres("REPEATABLE READ")
    operations = MagicMock(get_bind=MagicMock(return_value=connection))
    with (
        patch.object(_MIGRATION, "op", operations),
        pytest.raises(RuntimeError, match="READ COMMITTED"),
    ):
        _MIGRATION._lock_journal_downgrade()
    connection.execute.assert_not_called()


def test_other_dialects_are_refused() -> None:
    """Downgrade does not guess a lock for an unsupported database.

    Given: A connection whose dialect is neither SQLite nor PostgreSQL.
    When: Downgrade tries to lock the journal.
    Then: It raises NotImplementedError.
    """
    connection = MagicMock()
    connection.dialect.name = "mysql"
    operations = MagicMock(get_bind=MagicMock(return_value=connection))
    with patch.object(_MIGRATION, "op", operations), pytest.raises(NotImplementedError):
        _MIGRATION._lock_journal_downgrade()


def test_sqlite_autocommit_cannot_hold_the_lock() -> None:
    """SQLite autocommit cannot keep the write lock through the drop.

    Given: A SQLite driver in autocommit.
    When: Downgrade tries to lock the journal.
    Then: It raises before a statement.
    """
    connection = _sqlite(_Driver(False, False, autocommit=True))
    operations = MagicMock(get_bind=MagicMock(return_value=connection))
    with (
        patch.object(_MIGRATION, "op", operations),
        pytest.raises(RuntimeError, match="caller-controlled"),
    ):
        _MIGRATION._lock_journal_downgrade()
    connection.exec_driver_sql.assert_not_called()


@pytest.mark.parametrize("state", (None, "open"))
def test_sqlite_requires_a_boolean_transaction_flag(state: object) -> None:
    """A missing transaction flag is not treated as a held write lock.

    Given: A SQLite driver whose transaction flag is not a bool.
    When: Downgrade tries to lock the journal.
    Then: It raises before a statement.
    """
    connection = _sqlite(_Driver(state, True))
    operations = MagicMock(get_bind=MagicMock(return_value=connection))
    with (
        patch.object(_MIGRATION, "op", operations),
        pytest.raises(RuntimeError, match="transaction state"),
    ):
        _MIGRATION._lock_journal_downgrade()
    connection.exec_driver_sql.assert_not_called()


def test_sqlite_begin_immediate_must_stick() -> None:
    """An ignored BEGIN IMMEDIATE does not continue to the row count.

    Given: A SQLite driver that is idle and stays idle after BEGIN IMMEDIATE.
    When: Downgrade tries to lock the journal.
    Then: It issues BEGIN IMMEDIATE and raises.
    """
    connection = _sqlite(_Driver(False, False))
    operations = MagicMock(get_bind=MagicMock(return_value=connection))
    with (
        patch.object(_MIGRATION, "op", operations),
        pytest.raises(RuntimeError, match="write transaction"),
    ):
        _MIGRATION._lock_journal_downgrade()
    connection.exec_driver_sql.assert_called_once_with("BEGIN IMMEDIATE")


def test_idle_sqlite_begins_immediate_and_keeps_it() -> None:
    """An idle SQLite connection starts BEGIN IMMEDIATE and then counts.

    Given: A SQLite driver that enters a transaction when BEGIN IMMEDIATE runs.
    When: Downgrade locks an empty journal.
    Then: BEGIN IMMEDIATE runs and the table is dropped.
    """
    connection = _sqlite(_Driver(False, True))
    connection.execute.return_value.scalar.return_value = 0
    operations = MagicMock(get_bind=MagicMock(return_value=connection))
    with patch.object(_MIGRATION, "op", operations):
        _MIGRATION.downgrade()
    connection.exec_driver_sql.assert_called_once_with("BEGIN IMMEDIATE")
    operations.drop_table.assert_called_once_with("oneshot_roundtrip_journal")


def test_busy_sqlite_uses_a_no_op_write() -> None:
    """A SQLite transaction that is already open keeps its lock with a no-op write.

    Given: A SQLite driver that is already in a transaction.
    When: Downgrade locks an empty journal.
    Then: It updates zero rows and drops the table.
    """
    connection = _sqlite(_Driver(True, True))
    connection.execute.return_value.scalar.return_value = 0
    operations = MagicMock(get_bind=MagicMock(return_value=connection))
    with patch.object(_MIGRATION, "op", operations):
        _MIGRATION.downgrade()
    connection.exec_driver_sql.assert_called_once_with(
        "UPDATE oneshot_roundtrip_journal SET id = id WHERE 0"
    )
    operations.drop_table.assert_called_once_with("oneshot_roundtrip_journal")


def test_real_postgresql_lock_when_configured() -> None:
    """A configured PostgreSQL server can take the journal lock.

    Given: ``PNL_TEST_POSTGRES_URL`` when it is set.
    When: An isolated empty journal is downgraded in READ COMMITTED.
    Then: The table is dropped. The test is skipped when the URL is unset.
    """
    raw = os.environ.get("PNL_TEST_POSTGRES_URL", "").strip()
    if not raw:
        pytest.skip("PNL_TEST_POSTGRES_URL is not set")
    parsed = make_url(raw)
    assert parsed.get_backend_name() == "postgresql"
    admin_url = parsed.set(drivername="postgresql+psycopg2").render_as_string(hide_password=False)
    name = f"oneshot_lock_{uuid4().hex}"
    admin = sa.create_engine(admin_url, isolation_level="AUTOCOMMIT")
    target = sa.create_engine(
        parsed.set(drivername="postgresql+psycopg2", database=name).render_as_string(
            hide_password=False
        )
    )
    try:
        with admin.connect() as connection:
            connection.exec_driver_sql(f'CREATE DATABASE "{name}"')
        with target.begin() as connection:
            connection.execute(
                sa.text("CREATE TABLE oneshot_roundtrip_journal (id INTEGER PRIMARY KEY)")
            )
            connection.execute(sa.text("SET TRANSACTION ISOLATION LEVEL READ COMMITTED"))
            context = MigrationContext.configure(connection)
            with patch.object(_MIGRATION, "op", Operations(context)):
                _MIGRATION.downgrade()
        with target.connect() as connection:
            assert sa.inspect(connection).has_table("oneshot_roundtrip_journal") is False
    finally:
        target.dispose()
        with admin.connect() as connection:
            connection.exec_driver_sql(f'DROP DATABASE IF EXISTS "{name}"')
        admin.dispose()
