"""Persist Kraken Spot account captures awaiting terminal ledger evidence.

Revises 0095.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from snapper.data.models import TZDateTime
from snapper.data.models import UUIDColumn

revision: str = "0096"
down_revision: str | None = "0095"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "portfolio_margin_cash_pending_captures"


def upgrade() -> None:
    """Create the pending capture evidence table without granting a cash verdict."""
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


def downgrade() -> None:
    """Remove staged capture evidence written by this schema version."""
    op.drop_table(_TABLE)
