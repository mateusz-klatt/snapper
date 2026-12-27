"""Verify the additive storage for Kraken ledger window observations."""

import sqlite3
from contextlib import closing
from datetime import UTC
from datetime import datetime
from importlib import import_module
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config

from snapper.data.models import VenueLedgerEntry
from snapper.data.models import VenueLedgerWindowObservation
from tests.data.test_venue_ledger_repository import _entry

_ALEMBIC_INI = Path(__file__).resolve().parents[2] / "alembic.ini"
_MIGRATION = import_module("snapper.data.migrations.versions.0090_venue_ledger_window_observations")
_WALLET = "00000000-0000-7000-8000-000000000101"
_OBSERVATION = "00000000-0000-7000-8000-000000000301"
_NOW = datetime(2026, 12, 27, tzinfo=UTC)


def test_0090_upgrade_keeps_legacy_data_and_downgrade_protects_evidence(tmp_path: Path) -> None:
    """Keep the old ledger and refuse to remove populated observation storage.

    Given: A real revision 0089 database containing a legacy posting.
    When: Revision 0090 adds its table and a new observation is recorded.
    Then: The posting remains exact, the schema agrees with the model, and a
        downgrade succeeds only after the scratch observation is removed.
    """
    url = f"sqlite:///{tmp_path / 'ledger.db'}"
    config = Config(str(_ALEMBIC_INI))
    config.set_main_option("sqlalchemy.url", url)
    command.upgrade(config, "0089")
    engine = sa.create_engine(url)
    table = VenueLedgerWindowObservation.__table__
    assert isinstance(table, sa.Table)
    try:
        with engine.begin() as connection:
            connection.execute(sa.insert(VenueLedgerEntry), [_entry("L1", "1.2500")])
        command.upgrade(config, "0090")
        inspector = sa.inspect(engine)
        assert {item["name"] for item in inspector.get_columns(table.name)} == set(table.c.keys())
        assert {item["name"] for item in inspector.get_check_constraints(table.name)} == {
            item.name for item in table.constraints if isinstance(item, sa.CheckConstraint)
        }
        with engine.begin() as connection:
            assert connection.scalar(sa.select(VenueLedgerEntry.amount_text)) == "1.2500"
            assert connection.scalar(sa.select(table.c.observation_id)) is None
            connection.execute(
                table.insert().values(
                    observation_id=_OBSERVATION,
                    wallet_public_id=_WALLET,
                    exchange="kraken",
                    mode="live",
                    window_start=100,
                    window_end=200,
                    first_offset=0,
                    next_offset=0,
                    reported_count=0,
                    received_count=0,
                    started_at=_NOW,
                    completed_at=_NOW,
                    pages_json="[]",
                )
            )
        with pytest.raises(RuntimeError, match="Cannot downgrade while"):
            command.downgrade(config, "0089")
        with engine.begin() as connection:
            assert connection.scalar(sa.select(table.c.observation_id)) == _OBSERVATION
            connection.execute(table.delete())
        command.downgrade(config, "0089")
        assert not sa.inspect(engine).has_table(table.name)
        with engine.connect() as connection:
            assert connection.scalar(sa.select(VenueLedgerEntry.amount_text)) == "1.2500"
    finally:
        engine.dispose()


def test_0090_postgres_downgrade_locks_before_checking_for_observations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Block a concurrent source write while evaluating downgrade eligibility.

    Given: A PostgreSQL migration connection and no stored observations.
    When: Downgrade runs.
    Then: It locks the table before the row query and drops only after that query.
    """
    bind = MagicMock()
    bind.dialect.name = "postgresql"
    bind.get_isolation_level.return_value = "READ COMMITTED"
    bind.scalar.return_value = None
    operations = MagicMock()
    operations.get_bind.return_value = bind
    monkeypatch.setattr(_MIGRATION, "op", operations)
    _MIGRATION.downgrade()
    assert [item[0] for item in bind.method_calls] == ["get_isolation_level", "execute", "scalar"]
    lock = bind.execute.call_args.args[0]
    assert str(lock) == "LOCK TABLE venue_ledger_window_observations IN ACCESS EXCLUSIVE MODE"
    operations.drop_table.assert_called_once_with("venue_ledger_window_observations")


@pytest.mark.parametrize(
    ("dialect", "message"),
    [("postgresql", "requires READ COMMITTED"), ("sqlite", "requires a write transaction")],
)
def test_0090_downgrade_requires_transaction_lock(
    monkeypatch: pytest.MonkeyPatch, dialect: str, message: str
) -> None:
    """Refuse to check emptiness when downgrade cannot prevent a concurrent insert.

    Given: A PostgreSQL migration with a stale snapshot or SQLite with autocommit.
    When: Downgrade runs.
    Then: It refuses before reading the evidence or dropping the table.
    """
    bind = MagicMock()
    bind.dialect.name = dialect
    bind.get_isolation_level.return_value = "REPEATABLE READ"
    bind.connection.driver_connection.in_transaction = False
    operations = MagicMock()
    operations.get_bind.return_value = bind
    monkeypatch.setattr(_MIGRATION, "op", operations)
    with pytest.raises(RuntimeError, match=message):
        _MIGRATION.downgrade()
    bind.scalar.assert_not_called()
    operations.drop_table.assert_not_called()


def test_0090_sqlite_downgrade_reserves_write_before_read(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Hold a SQLite write transaction across the emptiness check and drop.

    Given: An empty observation table and another SQLite connection.
    When: That connection tries to open a write transaction before drop.
    Then: The writer is blocked and the empty table can be dropped.
    """
    db_file = tmp_path / "downgrade.db"
    with closing(sqlite3.connect(db_file, timeout=0)) as writer:
        writer.execute("CREATE TABLE venue_ledger_window_observations (observation_id TEXT)")
        engine = sa.create_engine(f"sqlite:///{db_file}")
        try:
            with engine.begin() as conn:
                operations = MagicMock()
                operations.get_bind.return_value = conn

                def try_writing(table_name: str) -> None:
                    """Try to reserve a second SQLite write lock before the table drops."""
                    with pytest.raises(sqlite3.OperationalError, match="database is locked"):
                        writer.execute("BEGIN IMMEDIATE")
                    conn.execute(sa.text(f"DROP TABLE {table_name}"))

                operations.drop_table.side_effect = try_writing
                monkeypatch.setattr(_MIGRATION, "op", operations)
                _MIGRATION.downgrade()
            assert not sa.inspect(engine).has_table("venue_ledger_window_observations")
        finally:
            engine.dispose()
