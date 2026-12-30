"""Persist pending account captures and certified Kraken cash opening transitions.

Revises 0093.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from snapper.data.margin_cash_cut_loan_store import PortfolioMarginCashCutLoanEvidence
from snapper.data.margin_cash_cut_loan_store import create_margin_cash_cut_loan_evidence_schema
from snapper.data.margin_cash_cut_loan_store import drop_margin_cash_cut_loan_evidence_schema
from snapper.data.margin_cash_loan_baseline import PortfolioMarginCashLoanBaseline
from snapper.data.margin_cash_loan_baseline import create_margin_cash_loan_baseline_schema
from snapper.data.margin_cash_loan_baseline import drop_margin_cash_loan_baseline_schema
from snapper.data.margin_cash_opening_store import install_margin_cash_opening_transition_guards
from snapper.data.margin_cash_pending import install_margin_cash_pending_capture_guards
from snapper.data.margin_cash_pending import install_margin_cash_pending_disposition_guards
from snapper.data.margin_cash_verdict_schema import downgrade_margin_cash_verdict_schema
from snapper.data.margin_cash_verdict_schema import upgrade_margin_cash_verdict_schema
from snapper.data.models import TZDateTime
from snapper.data.models import UUIDColumn

revision: str = "0094"
down_revision: str | None = "0093"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "portfolio_margin_cash_pending_captures"
_OPENINGS = "portfolio_margin_cash_opening_transitions"
_DISPOSITIONS = "portfolio_margin_cash_pending_dispositions"
_BASELINES = PortfolioMarginCashLoanBaseline.__tablename__
_LOAN_LINKS = PortfolioMarginCashCutLoanEvidence.__tablename__


def _begin_sqlite_evidence_transaction(bind: sa.Connection) -> None:
    """Place SQLite DDL and the Alembic revision update in the same transaction."""
    driver = bind.connection.driver_connection
    if getattr(driver, "autocommit", None) is True:
        raise RuntimeError("Cash writer migration requires caller-controlled transactions")
    if getattr(driver, "in_transaction", None) is False:
        bind.exec_driver_sql("BEGIN IMMEDIATE")
    if getattr(driver, "in_transaction", None) is not True:
        raise RuntimeError("Cash writer migration requires a physical SQLite transaction")


def upgrade() -> None:
    """Create pending capture evidence and its separate opening transition history."""
    bind = op.get_bind()
    if bind.dialect.name == "sqlite" and not op.get_context().as_sql:
        _begin_sqlite_evidence_transaction(bind)
    op.create_table(
        _TABLE,
        sa.Column("public_id", UUIDColumn(), primary_key=True),
        sa.Column("wallet_public_id", UUIDColumn(), nullable=False),
        sa.Column("exchange", sa.String(32), nullable=False),
        sa.Column("mode", sa.String(8), nullable=False),
        sa.Column("method_config_public_id", UUIDColumn(), nullable=False),
        sa.Column("method_config_revision_id", sa.Integer(), nullable=False),
        sa.Column("account_scope", sa.String(160), nullable=False),
        sa.Column("credential_public_id", UUIDColumn(), nullable=False),
        sa.Column("credential_timestamp", TZDateTime(), nullable=False),
        sa.Column("venue_account_state_id", sa.BigInteger(), nullable=False),
        sa.Column("venue_account_state_public_id", UUIDColumn(), nullable=False),
        sa.Column("venue_account_observation_id", sa.BigInteger(), nullable=False),
        sa.Column("started_at", TZDateTime(), nullable=False),
        sa.Column("completed_at", TZDateTime(), nullable=False),
        sa.Column("authoritative_until", TZDateTime(), nullable=False),
        sa.Column("watermark_before", sa.BigInteger(), nullable=False),
        sa.Column("watermark_after", sa.BigInteger(), nullable=False),
        sa.Column("raw_evidence_json", sa.Text(), nullable=False),
        sa.CheckConstraint(
            "exchange = 'kraken' AND mode = 'live'", name="ck_margin_cash_pending_route"
        ),
        sa.CheckConstraint(
            "method_config_revision_id > 0 AND venue_account_state_id > 0 "
            "AND venue_account_observation_id > 0",
            name="ck_margin_cash_pending_observation",
        ),
        sa.CheckConstraint(
            "credential_timestamp <= started_at AND started_at <= completed_at "
            "AND completed_at <= authoritative_until",
            name="ck_margin_cash_pending_clocks",
        ),
        sa.CheckConstraint(
            "watermark_before >= 0 AND watermark_after >= watermark_before",
            name="ck_margin_cash_pending_watermarks",
        ),
        sqlite_with_rowid=False,
    )
    op.create_index(
        "ix_margin_cash_pending_scope_completed",
        _TABLE,
        [
            "wallet_public_id",
            "method_config_revision_id",
            "credential_public_id",
            "completed_at",
            "public_id",
        ],
    )

    op.create_index(
        "ix_margin_cash_pending_wallet_expiry",
        _TABLE,
        ["wallet_public_id", "authoritative_until", "public_id"],
    )
    install_margin_cash_pending_capture_guards(bind)
    _create_pending_dispositions()
    _create_opening_transitions()
    create_margin_cash_loan_baseline_schema(bind)
    create_margin_cash_cut_loan_evidence_schema(bind)
    upgrade_margin_cash_verdict_schema()


def _create_pending_dispositions() -> None:
    """Retain the first terminal processing decision without deleting the pending capture."""
    op.create_table(
        _DISPOSITIONS,
        sa.Column("pending_capture_public_id", UUIDColumn(), primary_key=True),
        sa.Column("status", sa.String(8), nullable=False),
        sa.Column("reason", sa.String(128), nullable=False),
        sa.Column("processed_at", TZDateTime(), nullable=False),
        sa.ForeignKeyConstraint(
            ["pending_capture_public_id"],
            [f"{_TABLE}.public_id"],
            name="fk_margin_cash_pending_disposition_capture",
        ),
        sa.CheckConstraint(
            "status IN ('settled', 'refused', 'expired')",
            name="ck_margin_cash_pending_disposition_status",
        ),
        sa.CheckConstraint(
            "length(trim(reason)) > 0 AND reason = trim(reason)",
            name="ck_margin_cash_pending_disposition_reason",
        ),
        sqlite_with_rowid=False,
    )
    install_margin_cash_pending_disposition_guards(op.get_bind())


def _create_opening_transitions() -> None:
    """Create the immutable opening activation chain and enforce one root and successor."""
    op.create_table(
        _OPENINGS,
        sa.Column("opening_cut_public_id", UUIDColumn(), primary_key=True),
        sa.Column("wallet_public_id", UUIDColumn(), nullable=False),
        sa.Column("exchange", sa.String(32), nullable=False),
        sa.Column("mode", sa.String(8), nullable=False),
        sa.Column("method_config_public_id", UUIDColumn(), nullable=False),
        sa.Column("method_config_revision_id", sa.Integer(), nullable=False),
        sa.Column("previous_opening_cut_public_id", UUIDColumn(), nullable=True),
        sa.ForeignKeyConstraint(
            ["opening_cut_public_id"],
            ["portfolio_margin_cash_cuts.public_id"],
            name="fk_margin_cash_opening_cut",
        ),
        sa.UniqueConstraint(
            "opening_cut_public_id",
            "wallet_public_id",
            "exchange",
            "mode",
            name="uq_margin_cash_opening_transition_scope",
        ),
        sa.UniqueConstraint(
            "previous_opening_cut_public_id", name="uq_margin_cash_opening_successor"
        ),
        sa.ForeignKeyConstraint(
            ["previous_opening_cut_public_id", "wallet_public_id", "exchange", "mode"],
            [
                f"{_OPENINGS}.opening_cut_public_id",
                f"{_OPENINGS}.wallet_public_id",
                f"{_OPENINGS}.exchange",
                f"{_OPENINGS}.mode",
            ],
            name="fk_margin_cash_opening_predecessor_scope",
        ),
        sa.CheckConstraint(
            "exchange = 'kraken' AND mode = 'live'", name="ck_margin_cash_opening_transition_route"
        ),
        sa.CheckConstraint(
            "method_config_revision_id > 0", name="ck_margin_cash_opening_transition_revision"
        ),
        sa.CheckConstraint(
            "previous_opening_cut_public_id IS NULL "
            "OR previous_opening_cut_public_id <> opening_cut_public_id",
            name="ck_margin_cash_opening_distinct_predecessor",
        ),
        sqlite_with_rowid=False,
    )
    root = sa.text("previous_opening_cut_public_id IS NULL")
    op.create_index(
        "uq_margin_cash_opening_root",
        _OPENINGS,
        ["wallet_public_id", "exchange", "mode"],
        unique=True,
        sqlite_where=root,
        postgresql_where=root,
    )
    op.create_index(
        "ix_margin_cash_opening_transitions_wallet",
        _OPENINGS,
        ["wallet_public_id", "exchange", "mode"],
    )
    install_margin_cash_opening_transition_guards(op.get_bind())


def downgrade() -> None:
    """Remove only empty tables so rollback cannot erase observed writer evidence.

    Raises:
        RuntimeError: When an offline downgrade cannot inspect evidence, or when evidence exists.
    """
    if op.get_context().as_sql:
        raise RuntimeError("The cash writer downgrade must inspect the database for evidence")
    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        bind.execute(
            sa.text(
                f"LOCK TABLE {_TABLE}, {_DISPOSITIONS}, {_OPENINGS}, {_BASELINES}, {_LOAN_LINKS} "
                "IN ACCESS EXCLUSIVE MODE"
            )
        )
    elif bind.dialect.name == "sqlite":
        _begin_sqlite_evidence_transaction(bind)
    for table_name in (_TABLE, _DISPOSITIONS, _OPENINGS, _BASELINES, _LOAN_LINKS):
        if bind.scalar(sa.text(f"SELECT 1 FROM {table_name} LIMIT 1")) is not None:
            raise RuntimeError("Cannot downgrade while recorded cash writer evidence exists")
    downgrade_margin_cash_verdict_schema()
    drop_margin_cash_cut_loan_evidence_schema(bind)
    drop_margin_cash_loan_baseline_schema(bind)
    op.drop_table(_OPENINGS)
    op.drop_table(_DISPOSITIONS)
    op.drop_table(_TABLE)
