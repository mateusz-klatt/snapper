"""Store the opening and closing evidence used for Kraken cash reconciliation.

Existing reconciliation observations retain their original meaning. This
migration creates no cut or certificate and changes no reconciliation method.

Revises 0091.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from snapper.data.margin_cash_evidence_schema import margin_cash_certificate_constraints
from snapper.data.margin_cash_evidence_schema import margin_cash_cut_constraints
from snapper.data.margin_cash_evidence_triggers import MARGIN_CASH_REJECT_MUTATION_FUNCTION
from snapper.data.margin_cash_evidence_triggers import install_margin_cash_evidence_triggers
from snapper.data.models import TZDateTime
from snapper.data.models import UUIDColumn

revision: str = "0092"
down_revision: str | None = "0091"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_CUTS = "portfolio_margin_cash_cuts"
_CERTIFICATES = "portfolio_margin_cash_certificates"
_RECEIPTS = "venue_ledger_window_observations"
_RECEIPT_SCOPE = "uq_venue_ledger_window_receipt_scope"
_METHOD_CONFIGS = "portfolio_reconciliation_method_configs"
_METHOD_CONFIG_SCOPE = "uq_portfolio_recon_config_margin_scope"


def _begin_sqlite_upgrade(bind: sa.Connection) -> None:
    """Keep SQLite DDL and the Alembic version update in the caller's transaction."""
    driver = bind.connection.driver_connection
    if getattr(driver, "autocommit", None) is True:
        raise RuntimeError(
            "Cash evidence upgrade requires caller-controlled transaction completion"
        )
    if getattr(driver, "in_transaction", None) is False:
        bind.exec_driver_sql("BEGIN IMMEDIATE")
    if getattr(driver, "in_transaction", None) is not True:
        raise RuntimeError("Cash evidence upgrade requires a physical SQLite transaction")


def upgrade() -> None:
    """Create the durable cuts and their exact comparison certificates."""
    bind = op.get_bind()
    if bind.dialect.name == "sqlite" and not op.get_context().as_sql:
        _begin_sqlite_upgrade(bind)
    op.create_index(
        _RECEIPT_SCOPE,
        _RECEIPTS,
        ["observation_id", "wallet_public_id", "exchange", "mode"],
        unique=True,
    )
    op.create_index(
        _METHOD_CONFIG_SCOPE,
        _METHOD_CONFIGS,
        ["id", "public_id", "wallet_public_id", "exchange", "mode"],
        unique=True,
    )
    op.create_table(
        _CUTS,
        sa.Column("public_id", UUIDColumn(), primary_key=True),
        sa.Column("wallet_public_id", UUIDColumn(), nullable=False),
        sa.Column("exchange", sa.String(32), nullable=False),
        sa.Column("mode", sa.String(8), nullable=False),
        sa.Column("method_config_public_id", UUIDColumn(), nullable=False),
        sa.Column("method_config_revision_id", sa.Integer(), nullable=False),
        sa.Column("opening_generation_public_id", UUIDColumn(), nullable=False),
        sa.Column("account_scope", sa.String(160), nullable=False),
        sa.Column("credential_public_id", UUIDColumn(), nullable=False),
        sa.Column("credential_timestamp", TZDateTime(), nullable=False),
        sa.Column("venue_account_state_public_id", UUIDColumn(), nullable=False),
        sa.Column("venue_account_observation_id", sa.BigInteger(), nullable=False),
        sa.Column("terminal_receipt_id", UUIDColumn(), nullable=False),
        sa.Column("cutoff_text", sa.String(64), nullable=False),
        sa.Column("source_watermark", sa.BigInteger(), nullable=False),
        sa.Column("source_chain_tip", sa.String(64), nullable=False),
        sa.Column("balances_json", sa.Text(), nullable=False),
        sa.Column("is_opening", sa.Boolean(), nullable=False),
        sa.ForeignKeyConstraint(
            ["terminal_receipt_id", "wallet_public_id", "exchange", "mode"],
            [
                f"{_RECEIPTS}.observation_id",
                f"{_RECEIPTS}.wallet_public_id",
                f"{_RECEIPTS}.exchange",
                f"{_RECEIPTS}.mode",
            ],
            name="fk_margin_cash_cut_terminal_receipt",
        ),
        sa.ForeignKeyConstraint(
            [
                "method_config_revision_id",
                "method_config_public_id",
                "wallet_public_id",
                "exchange",
                "mode",
            ],
            [
                f"{_METHOD_CONFIGS}.id",
                f"{_METHOD_CONFIGS}.public_id",
                f"{_METHOD_CONFIGS}.wallet_public_id",
                f"{_METHOD_CONFIGS}.exchange",
                f"{_METHOD_CONFIGS}.mode",
            ],
            name="fk_margin_cash_cut_config_revision",
            deferrable=False,
        ),
        *margin_cash_cut_constraints(),
        sqlite_with_rowid=False,
    )
    op.create_index(
        "uq_margin_cash_opening_generation",
        _CUTS,
        ["opening_generation_public_id"],
        unique=True,
        postgresql_where=sa.text("is_opening = true"),
        sqlite_where=sa.text("is_opening = true"),
    )
    op.create_table(
        _CERTIFICATES,
        sa.Column("public_id", UUIDColumn(), primary_key=True),
        sa.Column("opening_cut_public_id", UUIDColumn(), nullable=False),
        sa.Column("closing_cut_public_id", UUIDColumn(), nullable=False),
        sa.Column("method_config_public_id", UUIDColumn(), nullable=False),
        sa.Column("native_manifest_ref", sa.String(160), nullable=False),
        sa.Column("evaluation_status", sa.String(10), nullable=False),
        sa.Column("authoritative_until", TZDateTime(), nullable=False),
        sa.ForeignKeyConstraint(
            ["opening_cut_public_id"], [f"{_CUTS}.public_id"], name="fk_margin_cash_opening_cut"
        ),
        sa.ForeignKeyConstraint(
            ["closing_cut_public_id"], [f"{_CUTS}.public_id"], name="fk_margin_cash_closing_cut"
        ),
        *margin_cash_certificate_constraints(),
        sqlite_with_rowid=False,
    )
    for table_name in (_CUTS, _CERTIFICATES):
        install_margin_cash_evidence_triggers(bind, table_name)


def downgrade() -> None:
    """Remove empty tables while preserving any recorded reconciliation history."""
    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        if bind.get_isolation_level() != "READ COMMITTED":
            raise RuntimeError("Cash evidence downgrade requires READ COMMITTED")
        bind.execute(sa.text(f"LOCK TABLE {_CUTS}, {_CERTIFICATES} IN ACCESS EXCLUSIVE MODE"))
    else:
        bind.exec_driver_sql(f"UPDATE {_CUTS} SET public_id = public_id WHERE 0")
        if getattr(bind.connection.driver_connection, "in_transaction", None) is not True:
            raise RuntimeError("Cash evidence downgrade requires a write transaction")
    for table_name in (_CUTS, _CERTIFICATES):
        evidence = sa.table(table_name, sa.column("public_id"))
        if bind.scalar(sa.select(evidence.c.public_id).limit(1)) is not None:
            raise RuntimeError(f"Cannot downgrade while {table_name} has rows")
    op.drop_table(_CERTIFICATES)
    op.drop_table(_CUTS)
    op.drop_index(_METHOD_CONFIG_SCOPE, table_name=_METHOD_CONFIGS)
    op.drop_index(_RECEIPT_SCOPE, table_name=_RECEIPTS)
    if bind.dialect.name == "postgresql":
        bind.execute(sa.text(f"DROP FUNCTION {MARGIN_CASH_REJECT_MUTATION_FUNCTION}()"))
