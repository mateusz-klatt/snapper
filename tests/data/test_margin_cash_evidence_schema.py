"""Physical database guards for the immutable Kraken cash evidence tables."""

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from uuid import UUID

import pytest
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql
from sqlalchemy.dialects import sqlite
from sqlalchemy.engine import Connection
from sqlalchemy.engine import Dialect
from sqlalchemy.exc import IntegrityError
from sqlalchemy.schema import CreateIndex
from sqlalchemy.schema import CreateTable

from snapper.data.margin_cash_evidence_schema import margin_cash_certificate_constraints
from snapper.data.margin_cash_evidence_schema import margin_cash_cut_constraints
from snapper.data.models import PortfolioMarginCashCertificate
from snapper.data.models import PortfolioMarginCashCut
from snapper.data.models import PortfolioReconciliationMethodConfig
from snapper.data.models import VenueLedgerWindowObservation

_OPENING_ID = str(UUID(int=1))
_CLOSING_ID = str(UUID(int=2))
_CONFIG_ID = str(UUID(int=3))
_CUT: dict[str, object] = {
    "public_id": _OPENING_ID,
    "wallet_public_id": str(UUID(int=4)),
    "exchange": "kraken",
    "mode": "live",
    "account_scope": "kraken-spot",
    "credential_public_id": str(UUID(int=5)),
    "credential_timestamp": datetime(2026, 12, 1, tzinfo=UTC),
    "venue_account_state_public_id": str(UUID(int=6)),
    "venue_account_observation_id": 1,
    "terminal_receipt_id": str(UUID(int=7)),
    "cutoff_text": "1798761000.00001",
    "source_watermark": 0,
    "source_chain_tip": "a" * 64,
    "balances_json": "{}",
    "is_opening": True,
    "method_config_public_id": _CONFIG_ID,
    "method_config_revision_id": 1,
    "opening_generation_public_id": str(UUID(int=9)),
}
_CERTIFICATE: dict[str, object] = {
    "public_id": str(UUID(int=8)),
    "opening_cut_public_id": _OPENING_ID,
    "closing_cut_public_id": _CLOSING_ID,
    "method_config_public_id": _CONFIG_ID,
    "authoritative_until": datetime(2026, 12, 31, 23, tzinfo=UTC),
    "native_manifest_ref": "terminal-window-manifest",
    "evaluation_status": "matched",
}


def _tables() -> tuple[sa.MetaData, sa.Table, sa.Table]:
    """Use the shared checks with representative SQLite and native PG column types."""
    metadata = sa.MetaData()
    cuts = sa.Table(
        "margin_cash_cuts",
        metadata,
        sa.Column("public_id", sa.Uuid(as_uuid=False), primary_key=True),
        sa.Column("wallet_public_id", sa.Uuid(as_uuid=False)),
        sa.Column("exchange", sa.String(32)),
        sa.Column("mode", sa.String(8)),
        sa.Column("account_scope", sa.Text),
        sa.Column("credential_public_id", sa.Uuid(as_uuid=False)),
        sa.Column("credential_timestamp", sa.DateTime(timezone=True)),
        sa.Column("venue_account_state_public_id", sa.Uuid(as_uuid=False)),
        sa.Column("venue_account_observation_id", sa.BigInteger),
        sa.Column("terminal_receipt_id", sa.Uuid(as_uuid=False)),
        sa.Column("cutoff_text", sa.Text),
        sa.Column("source_watermark", sa.BigInteger),
        sa.Column("source_chain_tip", sa.String(64)),
        sa.Column("balances_json", sa.Text),
        sa.Column("is_opening", sa.Boolean),
        sa.Column("method_config_public_id", sa.Uuid(as_uuid=False)),
        sa.Column("method_config_revision_id", sa.Integer),
        sa.Column("opening_generation_public_id", sa.Uuid(as_uuid=False)),
        *margin_cash_cut_constraints(),
    )
    certificates = sa.Table(
        "margin_cash_certificates",
        metadata,
        sa.Column("public_id", sa.Uuid(as_uuid=False), primary_key=True),
        sa.Column("opening_cut_public_id", sa.Uuid(as_uuid=False)),
        sa.Column("closing_cut_public_id", sa.Uuid(as_uuid=False)),
        sa.Column("method_config_public_id", sa.Uuid(as_uuid=False)),
        sa.Column("authoritative_until", sa.DateTime(timezone=True)),
        sa.Column("native_manifest_ref", sa.Text),
        sa.Column("evaluation_status", sa.String(10)),
        *margin_cash_certificate_constraints(),
    )
    return metadata, cuts, certificates


@dataclass(frozen=True, slots=True)
class EvidenceDatabase:
    """Isolated SQLite tables and their transaction for one test."""

    connection: Connection
    cuts: sa.Table
    certificates: sa.Table


@pytest.fixture
def evidence_database() -> Iterator[EvidenceDatabase]:
    """Exercise the shared CHECKs directly without a migration or any external database."""
    metadata, cuts, certificates = _tables()
    engine = sa.create_engine("sqlite://")
    try:
        with engine.begin() as connection:
            metadata.create_all(connection)
            yield EvidenceDatabase(connection, cuts, certificates)
    finally:
        engine.dispose()


@pytest.mark.parametrize("status", ["matched", "mismatched"])
def test_zero_watermark_is_valid_at_both_ends(
    evidence_database: EvidenceDatabase, status: str
) -> None:
    """Store a full outcome for an empty local prefix.

    Given: Opening and closing cuts with no executions and one full reconciliation outcome.
    When: Both cuts and the certificate are persisted.
    Then: The stored watermarks stay at zero and the certificate retains its outcome.
    """
    db = evidence_database
    db.connection.execute(
        db.cuts.insert(),
        [
            _CUT,
            {
                **_CUT,
                "public_id": _CLOSING_ID,
                "venue_account_observation_id": 2,
                "cutoff_text": "1798761010.00001",
                "is_opening": False,
            },
        ],
    )
    db.connection.execute(db.certificates.insert(), {**_CERTIFICATE, "evaluation_status": status})
    stored_cuts = db.connection.execute(
        sa.select(db.cuts.c.is_opening, db.cuts.c.source_watermark).order_by(
            db.cuts.c.is_opening.desc()
        )
    )
    assert [(is_opening, watermark) for is_opening, watermark in stored_cuts] == [
        (True, 0),
        (False, 0),
    ]
    assert db.connection.scalars(sa.select(db.certificates.c.evaluation_status)).all() == [status]


@pytest.mark.parametrize(
    ("column", "value", "check"),
    [
        ("exchange", "kraken_futures", "route"),
        ("exchange", None, "route"),
        ("mode", "paper", "route"),
        ("mode", None, "route"),
        ("wallet_public_id", None, "source"),
        ("method_config_public_id", None, "source"),
        ("method_config_revision_id", None, "source"),
        ("opening_generation_public_id", None, "source"),
        ("credential_public_id", None, "source"),
        ("credential_timestamp", None, "source"),
        ("venue_account_state_public_id", None, "source"),
        ("terminal_receipt_id", None, "source"),
        ("account_scope", "", "scope"),
        ("account_scope", " padded", "scope"),
        ("account_scope", None, "scope"),
        ("venue_account_observation_id", 0, "attempt"),
        ("venue_account_observation_id", 1.5, "attempt"),
        ("venue_account_observation_id", "not an integer", "attempt"),
        ("venue_account_observation_id", None, "attempt"),
        ("cutoff_text", " ", "cutoff"),
        ("cutoff_text", "1.5 ", "cutoff"),
        ("cutoff_text", None, "cutoff"),
        ("source_watermark", -1, "watermark"),
        ("source_watermark", 0.5, "watermark"),
        ("source_watermark", "not an integer", "watermark"),
        ("source_watermark", None, "watermark"),
        ("source_chain_tip", "a" * 63, "chain_tip"),
        ("source_chain_tip", "A" * 64, "chain_tip"),
        ("source_chain_tip", " " + "a" * 63, "chain_tip"),
        ("source_chain_tip", None, "chain_tip"),
        ("balances_json", " ", "balances"),
        ("balances_json", None, "balances"),
        ("is_opening", None, "kind"),
    ],
)
def test_cut_checks_reject_invalid_shapes(
    evidence_database: EvidenceDatabase, column: str, value: object, check: str
) -> None:
    """Enforce cut evidence shape on direct insertion.

    Given: A valid cut changed to contain one invalid field.
    When: The cut is inserted without ORM defaults.
    Then: The named database check rejects the write.
    """
    db = evidence_database
    with pytest.raises(IntegrityError, match=f"ck_margin_cash_cut_{check}"):
        db.connection.execute(db.cuts.insert(), {**_CUT, column: value})


def test_sqlite_cannot_store_a_nonboolean_cut_kind(evidence_database: EvidenceDatabase) -> None:
    """Enforce the boolean discriminator in SQLite.

    Given: A persisted cut and a raw update bypassing SQLAlchemy's Boolean binding.
    When: The update assigns a nonboolean value to the cut kind.
    Then: SQLite rejects the update.
    """
    db = evidence_database
    db.connection.execute(db.cuts.insert(), _CUT)
    with pytest.raises(IntegrityError, match="ck_margin_cash_cut_kind"):
        db.connection.exec_driver_sql("UPDATE margin_cash_cuts SET is_opening = 2")


@pytest.mark.parametrize(
    ("column", "value", "check"),
    [
        ("opening_cut_public_id", _CLOSING_ID, "cuts"),
        ("opening_cut_public_id", None, "cuts"),
        ("closing_cut_public_id", None, "cuts"),
        ("method_config_public_id", None, "authority"),
        ("authoritative_until", None, "authority"),
        ("native_manifest_ref", "", "manifest"),
        ("native_manifest_ref", " padded", "manifest"),
        ("native_manifest_ref", None, "manifest"),
        ("evaluation_status", "incomplete", "status"),
        ("evaluation_status", None, "status"),
    ],
)
def test_certificate_checks_reject_invalid_shapes(
    evidence_database: EvidenceDatabase, column: str, value: object, check: str
) -> None:
    """Enforce certificate evidence shape on direct insertion.

    Given: A valid certificate changed to contain one invalid field.
    When: The certificate is inserted without ORM defaults.
    Then: The named database check rejects the write.
    """
    db = evidence_database
    with pytest.raises(IntegrityError, match=f"ck_margin_cash_certificate_{check}"):
        db.connection.execute(db.certificates.insert(), {**_CERTIFICATE, column: value})


@pytest.mark.parametrize("dialect", [sqlite.dialect(), postgresql.dialect()], ids=["sqlite", "pg"])
def test_both_dialects_compile_the_shared_checks(dialect: Dialect) -> None:
    """Compile shared checks on both supported dialects.

    Given: The shared cash evidence checks and a SQLite or PostgreSQL dialect.
    When: SQLAlchemy compiles table DDL with native UUID columns where supported.
    Then: Cut and certificate checks use the same portable expressions.
    """
    _, cuts, certificates = _tables()
    cut_ddl = str(CreateTable(cuts).compile(dialect=dialect))
    certificate_ddl = str(CreateTable(certificates).compile(dialect=dialect))
    assert "ck_margin_cash_cut_attempt" in cut_ddl
    assert "ck_margin_cash_cut_watermark" in cut_ddl
    assert "CAST(source_watermark AS BIGINT)" in cut_ddl
    assert "opening_cut_public_id <> closing_cut_public_id" in certificate_ddl
    assert "ck_margin_cash_certificate_manifest" in certificate_ddl
    assert "evaluation_status IN ('matched', 'mismatched')" in certificate_ddl


@pytest.mark.parametrize("dialect", [sqlite.dialect(), postgresql.dialect()], ids=["sqlite", "pg"])
def test_orm_compiles_scope_and_durable_evidence_identity(dialect: Dialect) -> None:
    """Compile scope-aware keys, immutable evidence identity and SQLite storage mode.

    Given: The actual cash evidence, ledger receipt, and method configuration models.
    When: Their database DDL is compiled for SQLite or PostgreSQL.
    Then: The receipt and configuration scopes support composite foreign keys, generation and cut pair are unique, and only SQLite omits rowids.
    """
    receipts = VenueLedgerWindowObservation.__table__
    assert isinstance(receipts, sa.Table)
    scope_index = next(
        index for index in receipts.indexes if index.name == "uq_venue_ledger_window_receipt_scope"
    )
    index_ddl = str(CreateIndex(scope_index).compile(dialect=dialect))
    assert "CREATE UNIQUE INDEX" in index_ddl
    assert "(observation_id, wallet_public_id, exchange, mode)" in index_ddl

    configs = PortfolioReconciliationMethodConfig.__table__
    assert isinstance(configs, sa.Table)
    config_scope_index = next(
        index for index in configs.indexes if index.name == "uq_portfolio_recon_config_margin_scope"
    )
    config_index_ddl = str(CreateIndex(config_scope_index).compile(dialect=dialect))
    assert "CREATE UNIQUE INDEX" in config_index_ddl
    assert "(id, public_id, wallet_public_id, exchange, mode)" in config_index_ddl

    cuts = PortfolioMarginCashCut.__table__
    certificates = PortfolioMarginCashCertificate.__table__
    assert isinstance(cuts, sa.Table)
    assert isinstance(certificates, sa.Table)
    cut_ddl = str(CreateTable(cuts).compile(dialect=dialect))
    certificate_ddl = str(CreateTable(certificates).compile(dialect=dialect))
    opening_index = next(
        index for index in cuts.indexes if index.name == "uq_margin_cash_opening_generation"
    )
    opening_ddl = str(CreateIndex(opening_index).compile(dialect=dialect))
    assert "FOREIGN KEY(terminal_receipt_id, wallet_public_id, exchange, mode)" in cut_ddl
    assert (
        "REFERENCES venue_ledger_window_observations (observation_id, wallet_public_id, exchange, mode)"
        in cut_ddl
    )
    assert (
        "FOREIGN KEY(method_config_revision_id, method_config_public_id, wallet_public_id, exchange, mode)"
        in cut_ddl
    )
    assert (
        "REFERENCES portfolio_reconciliation_method_configs (id, public_id, wallet_public_id, exchange, mode)"
        in cut_ddl
    )
    assert "CREATE UNIQUE INDEX" in opening_ddl
    assert "(opening_generation_public_id) WHERE is_opening = true" in opening_ddl
    assert (
        "CONSTRAINT uq_margin_cash_certificate_cut_pair UNIQUE "
        "(opening_cut_public_id, closing_cut_public_id)" in certificate_ddl
    )
    assert ("WITHOUT ROWID" in cut_ddl) is (dialect.name == "sqlite")
    assert ("WITHOUT ROWID" in certificate_ddl) is (dialect.name == "sqlite")
