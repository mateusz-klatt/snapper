"""Store the funding that Kraken booked for the rounds of the futures keeper.

Revises 0103.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from snapper.data.models import TZDateTime
from snapper.data.models import UUIDColumn

revision: str = "0104"
down_revision: str | None = "0103"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "futures_keeper_round_funding"


def upgrade() -> None:
    """Add one table. Nothing that exists is changed, and the keeper never reads it."""
    op.create_table(
        _TABLE,
        sa.Column("round_public_id", UUIDColumn(), primary_key=True),
        sa.Column("wallet_public_id", UUIDColumn(), nullable=False),
        sa.Column("instrument", sa.String(64), nullable=False),
        sa.Column("account_digest", sa.String(64), nullable=False),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("reason", sa.String(32), nullable=False),
        sa.Column("funding_usd", sa.Text(), nullable=True),
        sa.Column("postings", sa.JSON(none_as_null=True), nullable=True),
        sa.Column("executions", sa.JSON(none_as_null=True), nullable=True),
        sa.Column("covered_from", TZDateTime(), nullable=False),
        sa.Column("covered_until", TZDateTime(), nullable=False),
        sa.Column("observed_at", TZDateTime(), nullable=False),
        sa.CheckConstraint(
            "status IN ('complete', 'partial', 'unassigned')",
            name="ck_futures_keeper_round_funding_status",
        ),
        sa.CheckConstraint(
            "status = 'partial' OR (status = 'complete') = (funding_usd IS NOT NULL)",
            name="ck_futures_keeper_round_funding_amount",
        ),
    )


def downgrade() -> None:
    """Drop the readings. Kraken's account log still has the bookings themselves."""
    op.drop_table(_TABLE)
