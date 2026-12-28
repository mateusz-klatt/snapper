"""Exercise the additive Kraken cash evidence migration on isolated databases."""

import sqlite3
from datetime import UTC
from datetime import datetime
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

from snapper.data.margin_cash_evidence_triggers import install_margin_cash_evidence_triggers
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import PortfolioMarginCashCertificate
from snapper.data.models import PortfolioMarginCashCut
from snapper.data.models import PortfolioReconciliationMethodConfig
from snapper.data.models import VenueLedgerWindowObservation

_MIGRATION = import_module("snapper.data.migrations.versions.0092_margin_cash_cut_evidence")
_CONFIG_MIGRATION = import_module(
    "snapper.data.migrations.versions.0026_reconciliation_method_config"
)
_CONFIG_LINEAGE_MIGRATION = import_module(
    "snapper.data.migrations.versions.0027_reconciliation_config_causal_lineage"
)
_LEDGER_MIGRATION = import_module(
    "snapper.data.migrations.versions.0090_venue_ledger_window_observations"
)
_ALEMBIC_INI = Path(__file__).resolve().parents[2] / "alembic.ini"
_NOW = datetime(2026, 12, 28, tzinfo=UTC)
_WALLET = "00000000-0000-7000-8000-000000000101"
_RECEIPT = "00000000-0000-7000-8000-000000000102"
_CONFIG = "00000000-0000-7000-8000-000000000103"
_CREDENTIAL = "00000000-0000-7000-8000-000000000104"
_STATE = "00000000-0000-7000-8000-000000000105"
_OPENING = "00000000-0000-7000-8000-000000000106"
_CLOSING = "00000000-0000-7000-8000-000000000107"
_CERTIFICATE = "00000000-0000-7000-8000-000000000108"
_OTHER = "00000000-0000-7000-8000-000000000109"
_REANCHOR = "00000000-0000-7000-8000-000000000110"
_FOREIGN_CONFIG = "00000000-0000-7000-8000-000000000111"
_FOREIGN_WALLET = "00000000-0000-7000-8000-000000000112"
_GENERATION = "00000000-0000-7000-8000-000000000113"
_NEW_GENERATION = "00000000-0000-7000-8000-000000000114"
_SESSION = "00000000-0000-7000-8000-000000000115"
_CONFIG_REVISION = 11
_FOREIGN_CONFIG_REVISION = 12
_CONFIG_SCOPE_INDEX = "uq_portfolio_recon_config_margin_scope"
_RECEIPT_SCOPE_INDEX = "uq_venue_ledger_window_receipt_scope"
_CERTIFICATE_VALUES: dict[str, object] = {
    "public_id": _CERTIFICATE,
    "opening_cut_public_id": _OPENING,
    "closing_cut_public_id": _CLOSING,
    "method_config_public_id": _CONFIG,
    "native_manifest_ref": "synthetic-terminal-chain",
    "evaluation_status": "matched",
    "authoritative_until": _NOW,
}


def _insert_preceding_sources(connection: sa.Connection) -> None:
    """Create the pre-0092 source schemas and insert synthetic evidence."""
    with Operations.context(MigrationContext.configure(connection)):
        _CONFIG_MIGRATION._create_method_config_table()
        _CONFIG_LINEAGE_MIGRATION.upgrade()
        _LEDGER_MIGRATION.upgrade()
    connection.execute(
        sa.insert(PortfolioReconciliationMethodConfig).values(
            exchange="kraken",
            mode="live",
            method="margin_ledger_replay",
            session_id=_SESSION,
            timestamp=_NOW,
            known_to=KNOWN_TO_MAX,
        ),
        [
            {
                "id": _CONFIG_REVISION,
                "public_id": _CONFIG,
                "wallet_public_id": _WALLET,
                "sequence_id": 1,
            },
            {
                "id": _FOREIGN_CONFIG_REVISION,
                "public_id": _FOREIGN_CONFIG,
                "wallet_public_id": _FOREIGN_WALLET,
                "sequence_id": 2,
            },
        ],
    )
    connection.execute(
        sa.insert(VenueLedgerWindowObservation).values(
            observation_id=_RECEIPT,
            wallet_public_id=_WALLET,
            exchange="kraken",
            mode="live",
            window_start=100,
            window_end=200,
            first_offset=0,
            next_offset=0,
            received_count=0,
            started_at=_NOW,
            completed_at=_NOW,
            pages_json="[]",
        )
    )


def _cut_values(public_id: str, *, is_opening: bool, attempt: int) -> dict[str, object]:
    """Return a synthetic cut with a zero execution watermark."""
    return {
        "public_id": public_id,
        "wallet_public_id": _WALLET,
        "exchange": "kraken",
        "mode": "live",
        "method_config_public_id": _CONFIG,
        "method_config_revision_id": _CONFIG_REVISION,
        "opening_generation_public_id": _GENERATION,
        "account_scope": "synthetic-account",
        "credential_public_id": _CREDENTIAL,
        "credential_timestamp": _NOW,
        "venue_account_state_public_id": _STATE,
        "venue_account_observation_id": attempt,
        "terminal_receipt_id": _RECEIPT,
        "cutoff_text": f"200.{attempt}",
        "source_watermark": 0,
        "source_chain_tip": "0" * 64,
        "balances_json": "[]",
        "is_opening": is_opening,
    }


def _assert_rowid_replacement_refused(
    connection: sa.Connection, table: sa.FromClause, public_id: str, rowid: int
) -> None:
    """Check that even an otherwise valid replacement cannot target a hidden SQLite rowid."""
    assert isinstance(table, sa.Table)
    column_names = table.c.keys()
    columns = ", ".join(column_names)
    selected = ", ".join("?" if column == "public_id" else column for column in column_names)
    with pytest.raises(sa.exc.OperationalError, match="has no column named rowid"):
        connection.exec_driver_sql(
            f"INSERT OR REPLACE INTO {table.name} (rowid, {columns}) "
            f"SELECT ?, {selected} FROM {table.name} WHERE public_id = ?",
            (rowid, _OTHER, public_id),
        )
    assert connection.scalar(
        sa.select(table.c.public_id).where(table.c.public_id == public_id)
    ) == (public_id)


def test_0092_upgrade_keeps_receipts_and_rejects_duplicate_opening_cut() -> None:
    """Add model-aligned evidence tables inside an active caller transaction.

    Given: A SQLite transaction with a stored native ledger receipt.
    When: Revision 0092 upgrades the schema and the test records cuts and a certificate.
    Then: An opening is unique to its generation, while the same configuration can reopen in a new generation.
    """
    engine = sa.create_engine("sqlite://")
    try:
        with engine.begin() as connection:
            connection.exec_driver_sql("PRAGMA foreign_keys = ON")
            _insert_preceding_sources(connection)
            with Operations.context(MigrationContext.configure(connection)):
                _MIGRATION.upgrade()
            inspector = sa.inspect(connection)
            for model in (PortfolioMarginCashCut, PortfolioMarginCashCertificate):
                table = model.__table__
                assert {item["name"] for item in inspector.get_columns(table.name)} == set(
                    table.c.keys()
                )
                assert {item["name"] for item in inspector.get_check_constraints(table.name)} == {
                    item.name for item in table.constraints if isinstance(item, sa.CheckConstraint)
                }
            assert connection.scalar(sa.select(VenueLedgerWindowObservation.observation_id)) == (
                _RECEIPT
            )
            insert_cut = sa.insert(PortfolioMarginCashCut)
            connection.execute(insert_cut, _cut_values(_OPENING, is_opening=True, attempt=1))
            connection.execute(insert_cut, _cut_values(_CLOSING, is_opening=False, attempt=2))
            with pytest.raises(sa.exc.IntegrityError, match="replacement forbidden"):
                connection.execute(insert_cut, _cut_values(_OTHER, is_opening=True, attempt=3))
            with pytest.raises(sa.exc.IntegrityError, match="replacement forbidden"):
                connection.execute(
                    insert_cut.prefix_with("OR REPLACE"),
                    _cut_values(_OTHER, is_opening=True, attempt=3),
                )
            connection.execute(
                insert_cut,
                {
                    **_cut_values(_REANCHOR, is_opening=True, attempt=3),
                    "opening_generation_public_id": _NEW_GENERATION,
                },
            )
            assert connection.execute(
                sa.select(
                    PortfolioMarginCashCut.public_id,
                    PortfolioMarginCashCut.opening_generation_public_id,
                )
                .where(PortfolioMarginCashCut.is_opening.is_(True))
                .order_by(PortfolioMarginCashCut.venue_account_observation_id)
            ).all() == [(_OPENING, _GENERATION), (_REANCHOR, _NEW_GENERATION)]
            connection.execute(sa.insert(PortfolioMarginCashCertificate), _CERTIFICATE_VALUES)
            for model in (PortfolioMarginCashCut, PortfolioMarginCashCertificate):
                with pytest.raises(sa.exc.IntegrityError, match="append-only"):
                    connection.execute(sa.update(model).values(public_id=_OTHER))
                with pytest.raises(sa.exc.IntegrityError, match="append-only"):
                    connection.execute(sa.delete(model))
                table = model.__table__
                with pytest.raises(sa.exc.IntegrityError, match="replacement forbidden"):
                    connection.execute(
                        table.insert()
                        .prefix_with("OR REPLACE")
                        .from_select(list(table.c.keys()), sa.select(table))
                    )
            _assert_rowid_replacement_refused(
                connection, PortfolioMarginCashCut.__table__, _CLOSING, 2
            )
            _assert_rowid_replacement_refused(
                connection, PortfolioMarginCashCertificate.__table__, _CERTIFICATE, 1
            )
            with (
                Operations.context(MigrationContext.configure(connection)),
                pytest.raises(RuntimeError, match="Cannot downgrade while"),
            ):
                _MIGRATION.downgrade()
    finally:
        engine.dispose()


def test_0092_rejects_contradictory_outcome_for_the_same_cut_pair() -> None:
    """Preserve the original certificate for a cut pair against insertion and replacement.

    Given: Opening and closing cuts with an immutable matched certificate.
    When: A different public ID tries to record a mismatched outcome for the same pair.
    Then: Both plain insert and SQLite OR REPLACE fail and retain the original outcome.
    """
    engine = sa.create_engine("sqlite://")
    try:
        with engine.begin() as connection:
            connection.exec_driver_sql("PRAGMA foreign_keys = ON")
            _insert_preceding_sources(connection)
            with Operations.context(MigrationContext.configure(connection)):
                _MIGRATION.upgrade()
            insert_cut = sa.insert(PortfolioMarginCashCut)
            connection.execute(insert_cut, _cut_values(_OPENING, is_opening=True, attempt=1))
            connection.execute(insert_cut, _cut_values(_CLOSING, is_opening=False, attempt=2))
            insert_certificate = sa.insert(PortfolioMarginCashCertificate)
            connection.execute(insert_certificate, _CERTIFICATE_VALUES)
            contradictory = {
                **_CERTIFICATE_VALUES,
                "public_id": _OTHER,
                "evaluation_status": "mismatched",
            }
            with pytest.raises(sa.exc.IntegrityError, match="replacement forbidden"):
                connection.execute(insert_certificate, contradictory)
            with pytest.raises(sa.exc.IntegrityError, match="replacement forbidden"):
                connection.execute(insert_certificate.prefix_with("OR REPLACE"), contradictory)
            assert connection.execute(
                sa.select(
                    PortfolioMarginCashCertificate.public_id,
                    PortfolioMarginCashCertificate.evaluation_status,
                )
            ).all() == [(_CERTIFICATE, "matched")]
    finally:
        engine.dispose()


def test_0092_cut_receipt_must_share_its_wallet_and_venue_scope() -> None:
    """Enforce receipt ownership through the actual SQLite foreign key.

    Given: An existing receipt and a database enforcing foreign keys.
    When: Two cuts reference that receipt, one for its wallet and one for a different wallet.
    Then: SQLite keeps the valid cut and rejects the foreign wallet's cut.
    """
    engine = sa.create_engine("sqlite://")
    try:
        with engine.begin() as connection:
            connection.exec_driver_sql("PRAGMA foreign_keys = ON")
            assert connection.scalar(sa.text("PRAGMA foreign_keys")) == 1
            _insert_preceding_sources(connection)
            with Operations.context(MigrationContext.configure(connection)):
                _MIGRATION.upgrade()
            scope_index = next(
                index
                for index in sa.inspect(connection).get_indexes(
                    PortfolioMarginCashCut.__tablename__
                )
                if index["name"] == "uq_margin_cash_opening_generation"
            )
            assert scope_index["unique"]
            assert scope_index["column_names"] == ["opening_generation_public_id"]
            insert_cut = sa.insert(PortfolioMarginCashCut)
            connection.execute(insert_cut, _cut_values(_CLOSING, is_opening=False, attempt=2))
            with pytest.raises(sa.exc.IntegrityError, match="FOREIGN KEY constraint failed"):
                connection.execute(
                    insert_cut,
                    {
                        **_cut_values(_OTHER, is_opening=False, attempt=3),
                        "wallet_public_id": _FOREIGN_WALLET,
                    },
                )
            assert connection.scalars(sa.select(PortfolioMarginCashCut.public_id)).all() == [
                _CLOSING
            ]
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    ("revision", "config"),
    [
        (99, _CONFIG),
        (_FOREIGN_CONFIG_REVISION, _CONFIG),
        (_FOREIGN_CONFIG_REVISION, _FOREIGN_CONFIG),
    ],
)
def test_0092_cut_requires_exact_method_config_revision_and_scope(
    revision: int, config: str
) -> None:
    """Enforce the physical method config key independently of receipt identity.

    Given: Two revisions for different wallets and a valid receipt for the first wallet.
    When: Cuts reference the correct revision, an absent revision, or the foreign revision.
    Then: SQLite keeps only the cut with the expected config identity and wallet scope.
    """
    engine = sa.create_engine("sqlite://")
    try:
        with engine.begin() as connection:
            connection.exec_driver_sql("PRAGMA foreign_keys = ON")
            _insert_preceding_sources(connection)
            with Operations.context(MigrationContext.configure(connection)):
                _MIGRATION.upgrade()
            insert_cut = sa.insert(PortfolioMarginCashCut)
            connection.execute(insert_cut, _cut_values(_CLOSING, is_opening=False, attempt=2))
            with pytest.raises(sa.exc.IntegrityError, match="FOREIGN KEY constraint failed"):
                connection.execute(
                    insert_cut,
                    {
                        **_cut_values(_OTHER, is_opening=False, attempt=3),
                        "method_config_revision_id": revision,
                        "method_config_public_id": config,
                    },
                )
            assert connection.scalars(sa.select(PortfolioMarginCashCut.public_id)).all() == [
                _CLOSING
            ]
    finally:
        engine.dispose()


def test_0092_empty_downgrade_keeps_receipts() -> None:
    """Preserve the previous revision's receipt during an empty downgrade.

    Given: A stored receipt and empty cash cuts and certificate tables.
    When: Revision 0092 is downgraded.
    Then: The two new tables disappear and the original receipt remains.
    """
    engine = sa.create_engine("sqlite://")
    try:
        with engine.begin() as connection:
            _insert_preceding_sources(connection)
            with Operations.context(MigrationContext.configure(connection)):
                _MIGRATION.upgrade()
                indexes = {
                    index["name"]: index
                    for index in sa.inspect(connection).get_indexes(
                        VenueLedgerWindowObservation.__tablename__
                    )
                }
                assert indexes[_RECEIPT_SCOPE_INDEX]["unique"]
                assert indexes[_RECEIPT_SCOPE_INDEX]["column_names"] == [
                    "observation_id",
                    "wallet_public_id",
                    "exchange",
                    "mode",
                ]
                config_indexes = {
                    index["name"]: index
                    for index in sa.inspect(connection).get_indexes(
                        PortfolioReconciliationMethodConfig.__tablename__
                    )
                }
                assert config_indexes[_CONFIG_SCOPE_INDEX]["unique"]
                assert config_indexes[_CONFIG_SCOPE_INDEX]["column_names"] == [
                    "id",
                    "public_id",
                    "wallet_public_id",
                    "exchange",
                    "mode",
                ]
                _MIGRATION.downgrade()
            inspector = sa.inspect(connection)
            assert not inspector.has_table(PortfolioMarginCashCut.__tablename__)
            assert not inspector.has_table(PortfolioMarginCashCertificate.__tablename__)
            assert {
                index["name"]
                for index in inspector.get_indexes(VenueLedgerWindowObservation.__tablename__)
            } == {"ix_venue_ledger_windows_account"}
            assert _CONFIG_SCOPE_INDEX not in {
                index["name"]
                for index in inspector.get_indexes(
                    PortfolioReconciliationMethodConfig.__tablename__
                )
            }
            assert connection.scalar(sa.select(VenueLedgerWindowObservation.observation_id)) == (
                _RECEIPT
            )
            assert connection.scalars(
                sa.select(PortfolioReconciliationMethodConfig.public_id).order_by(
                    PortfolioReconciliationMethodConfig.id
                )
            ).all() == [_CONFIG, _FOREIGN_CONFIG]
    finally:
        engine.dispose()


def test_0092_sqlite_upgrade_rolls_back_ddl_and_retries(tmp_path: Path) -> None:
    """Roll back an interrupted upgrade in Alembic's SQLite legacy mode.

    Given: Revision 0091 and a retained receipt in a file-backed SQLite database.
    When: Revision 0092 fails after creating the cut table and before creating certificates.
    Then: Neither table nor the version change survives, and a clean retry upgrades both.
    """
    url = f"sqlite:///{tmp_path / 'margin-cash.db'}"
    config = Config(str(_ALEMBIC_INI))
    config.set_main_option("sqlalchemy.url", url)
    command.stamp(config, "0091")
    engine = sa.create_engine(url)
    cuts_table = PortfolioMarginCashCut.__tablename__
    certificates_table = PortfolioMarginCashCertificate.__tablename__

    def interrupt_certificate_creation(
        connection: sa.Connection, clause: object, *_arguments: object
    ) -> None:
        """Inject a failure after the cut table has already been created."""
        if isinstance(clause, sa.schema.CreateTable) and clause.element.name == certificates_table:
            driver = connection.connection.driver_connection
            assert isinstance(driver, sqlite3.Connection)
            assert driver.autocommit == sqlite3.LEGACY_TRANSACTION_CONTROL
            assert sa.inspect(connection).has_table(cuts_table)
            raise RuntimeError("interrupted certificate creation")

    try:
        with engine.begin() as connection:
            _insert_preceding_sources(connection)
        sa.event.listen(sa.Engine, "before_execute", interrupt_certificate_creation)
        try:
            with pytest.raises(RuntimeError, match="interrupted certificate creation"):
                command.upgrade(config, "0092")
        finally:
            sa.event.remove(sa.Engine, "before_execute", interrupt_certificate_creation)
        with engine.connect() as connection:
            inspector = sa.inspect(connection)
            assert not inspector.has_table(cuts_table)
            assert not inspector.has_table(certificates_table)
            assert _RECEIPT_SCOPE_INDEX not in {
                index["name"]
                for index in inspector.get_indexes(VenueLedgerWindowObservation.__tablename__)
            }
            assert _CONFIG_SCOPE_INDEX not in {
                index["name"]
                for index in inspector.get_indexes(
                    PortfolioReconciliationMethodConfig.__tablename__
                )
            }
            assert MigrationContext.configure(connection).get_current_revision() == "0091"

        command.upgrade(config, "0092")
        with engine.connect() as connection:
            inspector = sa.inspect(connection)
            assert inspector.has_table(cuts_table)
            assert inspector.has_table(certificates_table)
            assert MigrationContext.configure(connection).get_current_revision() == "0092"
            assert connection.scalar(sa.select(VenueLedgerWindowObservation.observation_id)) == (
                _RECEIPT
            )
    finally:
        engine.dispose()


def test_0092_sqlite_offline_output_remains_available() -> None:
    """Keep the SQL-only rendering path independent of driver inspection.

    Given: An offline SQLite migration from revision 0091 to 0092.
    When: Alembic renders the revision to SQL.
    Then: Both tables and the version update are emitted without opening a physical transaction.
    """
    output = StringIO()
    config = Config(str(_ALEMBIC_INI), output_buffer=output)
    config.set_main_option("sqlalchemy.url", "sqlite://")
    command.upgrade(config, "0091:0092", sql=True)
    sql = output.getvalue()
    assert f"CREATE TABLE {PortfolioMarginCashCut.__tablename__}" in sql
    assert f"CREATE TABLE {PortfolioMarginCashCertificate.__tablename__}" in sql
    assert "UPDATE alembic_version SET version_num='0092'" in sql
    assert "BEGIN IMMEDIATE" not in sql


@pytest.mark.parametrize(
    ("autocommit", "error"),
    [(True, "caller-controlled transaction completion"), (False, "physical SQLite transaction")],
)
def test_0092_sqlite_upgrade_refuses_without_transaction(autocommit: bool, error: str) -> None:
    """Refuse to start schema changes without a rollback-capable connection.

    Given: A SQLite driver in autocommit or one that fails to enter a physical transaction.
    When: The upgrade tries to establish its write transaction.
    Then: It refuses before creating either evidence table.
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


def test_0092_sqlite_downgrade_refuses_without_transaction() -> None:
    """Require a SQLite writer reservation before verifying that no evidence exists.

    Given: A SQLite connection that stays outside a transaction after the write probe.
    When: Revision 0092 is downgraded.
    Then: The migration refuses before checking the tables or dropping them.
    """
    bind = MagicMock()
    bind.dialect.name = "sqlite"
    bind.connection.driver_connection.in_transaction = False
    operations = MagicMock()
    operations.get_bind.return_value = bind
    with pytest.MonkeyPatch.context() as monkeypatch:
        monkeypatch.setattr(_MIGRATION, "op", operations)
        with pytest.raises(RuntimeError, match="requires a write transaction"):
            _MIGRATION.downgrade()
    bind.scalar.assert_not_called()
    operations.drop_table.assert_not_called()


@pytest.mark.parametrize("isolation", ["READ COMMITTED", "REPEATABLE READ"])
def test_0092_postgres_downgrade_guards_before_reading(isolation: str) -> None:
    """Lock both evidence tables before checking for records.

    Given: A PostgreSQL migration connection with a fresh or stale transaction snapshot.
    When: Revision 0092 is downgraded.
    Then: It locks before reading or refuses the stale isolation level before issuing SQL.
    """
    bind = MagicMock()
    bind.dialect.name = "postgresql"
    bind.get_isolation_level.return_value = isolation
    bind.scalar.return_value = None
    operations = MagicMock()
    operations.get_bind.return_value = bind
    with pytest.MonkeyPatch.context() as monkeypatch:
        monkeypatch.setattr(_MIGRATION, "op", operations)
        if isolation != "READ COMMITTED":
            with pytest.raises(RuntimeError, match="READ COMMITTED"):
                _MIGRATION.downgrade()
            bind.scalar.assert_not_called()
            return
        _MIGRATION.downgrade()
    assert [call[0] for call in bind.method_calls] == [
        "get_isolation_level",
        "execute",
        "scalar",
        "scalar",
        "execute",
    ]
    assert str(bind.execute.call_args_list[0].args[0]) == (
        "LOCK TABLE portfolio_margin_cash_cuts, portfolio_margin_cash_certificates "
        "IN ACCESS EXCLUSIVE MODE"
    )
    assert str(bind.execute.call_args_list[1].args[0]) == (
        "DROP FUNCTION margin_cash_reject_evidence_mutation()"
    )


def test_postgres_guards_reject_row_changes_and_truncation_in_replica_mode() -> None:
    """Install append-only row and truncate triggers on PostgreSQL.

    Given: A PostgreSQL evidence table.
    When: Its mutation guards are installed.
    Then: Triggers cover row changes and truncation and are enabled in replica mode.
    """
    connection = MagicMock()
    connection.dialect.name = "postgresql"
    install_margin_cash_evidence_triggers(connection, "portfolio_margin_cash_certificates")
    statements = [str(call.args[0]) for call in connection.execute.call_args_list]
    assert any("BEFORE UPDATE OR DELETE" in statement for statement in statements)
    assert any("BEFORE TRUNCATE" in statement for statement in statements)
    assert sum("ENABLE ALWAYS TRIGGER" in statement for statement in statements) == 2


def test_evidence_trigger_installation_refuses_unknown_targets() -> None:
    """Refuse trigger installation on an unknown table or dialect.

    Given: An unrelated table or an unsupported database dialect.
    When: Trigger installation is requested.
    Then: The installer refuses before issuing DDL.
    """
    connection = MagicMock()
    connection.dialect.name = "unsupported"
    with pytest.raises(ValueError, match="Unknown margin cash evidence table"):
        install_margin_cash_evidence_triggers(connection, "unrelated")
    with pytest.raises(NotImplementedError, match="unsupported"):
        install_margin_cash_evidence_triggers(connection, "portfolio_margin_cash_cuts")
    connection.execute.assert_not_called()
