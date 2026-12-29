"""Exercise revision 0094 upgrade and downgrade guards on real SQLite and dialect probes."""

from datetime import UTC
from datetime import datetime
from importlib import import_module
from io import StringIO
from pathlib import Path
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from alembic.migration import MigrationContext

from snapper.data.margin_cash_cut_loan_store import PortfolioMarginCashCutLoanEvidence
from snapper.data.margin_cash_loan_baseline import PortfolioMarginCashLoanBaseline
from snapper.data.margin_cash_opening_store import PortfolioMarginCashOpeningTransition
from snapper.data.margin_cash_pending import PortfolioMarginCashPendingCapture
from snapper.data.margin_cash_pending import PortfolioMarginCashPendingDisposition

_MIGRATION = import_module("snapper.data.migrations.versions.0094_margin_cash_writer_evidence")
_ALEMBIC_INI = Path(__file__).resolve().parents[2] / "alembic.ini"
_NOW = datetime(2026, 12, 29, tzinfo=UTC)
_WRITER_TABLES = (
    PortfolioMarginCashPendingCapture.__tablename__,
    PortfolioMarginCashPendingDisposition.__tablename__,
    PortfolioMarginCashOpeningTransition.__tablename__,
    PortfolioMarginCashLoanBaseline.__tablename__,
    PortfolioMarginCashCutLoanEvidence.__tablename__,
)


def _alembic_config(url: str, *, output: StringIO | None = None) -> Config:
    """Create an Alembic configuration bound to an isolated database URL."""
    config = Config(str(_ALEMBIC_INI), output_buffer=output)
    config.set_main_option("sqlalchemy.url", url)
    return config


def test_0094_real_sqlite_alembic_upgrade_and_downgrade_with_and_without_evidence(
    tmp_path: Path,
) -> None:
    """Allow downgrading empty 0094 tables and refuse downgrading once writer evidence exists.

    Given: A file-backed SQLite database migrated to revision 0093 via Alembic.
    When: Revision 0094 upgrades, downgrades while empty, upgrades again, records evidence, and attempts downgrade.
    Then: The empty downgrade returns cleanly to 0093 while the evidence-bearing downgrade fails and preserves the row.

    Args:
        tmp_path: Isolated directory for the SQLite database file.
    """
    url = f"sqlite:///{tmp_path / 'writer-evidence.db'}"
    config = _alembic_config(url)
    command.upgrade(config, "0093")
    command.upgrade(config, "0094")

    engine = sa.create_engine(url)
    try:
        with engine.connect() as connection:
            assert MigrationContext.configure(connection).get_current_revision() == "0094"
            inspector = sa.inspect(connection)
            for table_name in _WRITER_TABLES:
                assert inspector.has_table(table_name)

        command.downgrade(config, "0093")
        with engine.connect() as connection:
            assert MigrationContext.configure(connection).get_current_revision() == "0093"
            inspector = sa.inspect(connection)
            for table_name in _WRITER_TABLES:
                assert not inspector.has_table(table_name)

        command.upgrade(config, "0094")
        capture_id = str(uuid7())
        with engine.begin() as connection:
            connection.execute(
                sa.insert(PortfolioMarginCashPendingCapture.__table__).values(
                    public_id=capture_id,
                    wallet_public_id=str(uuid7()),
                    exchange="kraken",
                    mode="live",
                    method_config_public_id=str(uuid7()),
                    method_config_revision_id=1,
                    account_scope="native-kraken-account",
                    credential_public_id=str(uuid7()),
                    credential_timestamp=_NOW,
                    venue_account_state_id=1,
                    venue_account_state_public_id=str(uuid7()),
                    venue_account_observation_id=1,
                    started_at=_NOW,
                    completed_at=_NOW,
                    authoritative_until=_NOW,
                    watermark_before=0,
                    watermark_after=0,
                    raw_evidence_json="{}",
                )
            )

        with pytest.raises(RuntimeError, match="recorded cash writer evidence exists"):
            command.downgrade(config, "0093")

        with engine.connect() as connection:
            assert MigrationContext.configure(connection).get_current_revision() == "0094"
            assert (
                connection.scalar(
                    sa.select(PortfolioMarginCashPendingCapture.public_id).where(
                        PortfolioMarginCashPendingCapture.public_id == capture_id
                    )
                )
                == capture_id
            )
    finally:
        engine.dispose()


def test_0094_postgres_offline_upgrade_renders_sql_without_sqlite_transaction() -> None:
    """Render revision 0094 SQL offline on PostgreSQL without calling SQLite transaction setup.

    Given: An offline Alembic configuration targeting PostgreSQL from revision 0093 to 0094.
    When: Alembic emits upgrade SQL in offline mode.
    Then: Every writer evidence table is rendered and BEGIN IMMEDIATE is omitted.
    """
    output = StringIO()
    config = _alembic_config("postgresql://", output=output)
    command.upgrade(config, "0093:0094", sql=True)
    sql = output.getvalue()
    for table_name in _WRITER_TABLES:
        assert f"CREATE TABLE {table_name}" in sql
    assert "UPDATE alembic_version SET version_num='0094'" in sql
    assert "BEGIN IMMEDIATE" not in sql


@pytest.mark.parametrize(
    ("autocommit", "error"),
    [
        (True, "caller-controlled transactions"),
        (False, "physical SQLite transaction"),
    ],
)
def test_0094_sqlite_upgrade_refuses_without_physical_transaction(
    autocommit: bool, error: str
) -> None:
    """Require caller-controlled physical transactions before mutating SQLite schema in 0094.

    Given: A SQLite driver in autocommit mode or one that stays outside a transaction after BEGIN IMMEDIATE.
    When: Revision 0094 upgrade attempts to start its SQLite transaction.
    Then: Upgrade raises RuntimeError before creating any evidence table.

    Args:
        autocommit: Simulated SQLite driver autocommit flag.
        error: Expected RuntimeError fragment.
    """
    bind = MagicMock()
    bind.dialect.name = "sqlite"
    driver = bind.connection.driver_connection
    driver.autocommit = autocommit
    driver.in_transaction = False
    operations = MagicMock()
    operations.get_bind.return_value = bind
    operations.get_context.return_value.as_sql = False
    with pytest.MonkeyPatch.context() as monkeypatch:
        monkeypatch.setattr(_MIGRATION, "op", operations)
        with pytest.raises(RuntimeError, match=error):
            _MIGRATION.upgrade()
    operations.create_table.assert_not_called()
    if autocommit:
        bind.exec_driver_sql.assert_not_called()
    else:
        bind.exec_driver_sql.assert_called_once_with("BEGIN IMMEDIATE")


@pytest.mark.parametrize("dialect_name", ["postgresql", "other"])
def test_0094_non_sqlite_downgrade_locks_postgresql_and_refuses_existing_evidence(
    dialect_name: str,
) -> None:
    """Lock all five writer tables on PostgreSQL and refuse downgrade whenever any row exists.

    Given: A non-SQLite migration bind where the first evidence table probe finds a row.
    When: Revision 0094 downgrade runs.
    Then: PostgreSQL acquires ACCESS EXCLUSIVE locks first and both dialects refuse before dropping tables.

    Args:
        dialect_name: Simulated SQLAlchemy dialect name.
    """
    bind = MagicMock()
    bind.dialect.name = dialect_name
    bind.scalar.return_value = 1
    operations = MagicMock()
    operations.get_bind.return_value = bind
    operations.get_context.return_value.as_sql = False
    with pytest.MonkeyPatch.context() as monkeypatch:
        monkeypatch.setattr(_MIGRATION, "op", operations)
        with pytest.raises(RuntimeError, match="recorded cash writer evidence exists"):
            _MIGRATION.downgrade()
    operations.drop_table.assert_not_called()
    if dialect_name == "postgresql":
        bind.execute.assert_called_once()
        lock_sql = str(bind.execute.call_args.args[0])
        assert "LOCK TABLE" in lock_sql
        assert "IN ACCESS EXCLUSIVE MODE" in lock_sql
        for table_name in _WRITER_TABLES:
            assert table_name in lock_sql
    else:
        bind.execute.assert_not_called()
