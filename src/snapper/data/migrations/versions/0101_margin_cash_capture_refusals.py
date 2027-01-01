"""Store the latest deferred Kraken margin cash capture refusal per wallet.

Revises 0100.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from snapper.data.models import TZDateTime
from snapper.data.models import UUIDColumn

revision: str = "0101"
down_revision: str | None = "0100"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "portfolio_margin_cash_capture_refusals"


def upgrade() -> None:
    """Add diagnostic storage without changing reconciliation verdict history."""
    op.create_table(
        _TABLE,
        sa.Column("wallet_public_id", UUIDColumn(), primary_key=True),
        sa.Column("verdict_observation_id", sa.Integer(), nullable=False),
        sa.Column("method_config_revision_id", sa.Integer(), nullable=False),
        sa.Column("account_state_id", sa.Integer(), nullable=False),
        sa.Column("evaluated_at", TZDateTime(), nullable=False),
        sa.Column("reason", sa.String(64), nullable=False),
        sa.CheckConstraint(
            "length(reason) BETWEEN 1 AND 64", name="ck_margin_cash_capture_refusal_reason"
        ),
    )


def downgrade() -> None:
    """Remove only the deferred capture diagnostics."""
    op.drop_table(_TABLE)
