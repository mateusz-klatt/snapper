"""Add optional minute observations for Kraken spot and perpetual quotes."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from snapper.data.models import TZDateTime

revision: str = "0098"
down_revision: str | None = "0097"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "market_quote_funding_samples"


def upgrade() -> None:
    """Create the empty minute sample table, keyed by time for retention."""
    op.create_table(
        _TABLE,
        sa.Column("minute_at", TZDateTime(), primary_key=True),
        sa.Column("asset", sa.String(3), primary_key=True),
        sa.Column("spot_received_at", TZDateTime(), nullable=True),
        sa.Column("spot_venue_at", TZDateTime(), nullable=True),
        sa.Column("spot_bid", sa.Float(), nullable=True),
        sa.Column("spot_bid_size", sa.Float(), nullable=True),
        sa.Column("spot_ask", sa.Float(), nullable=True),
        sa.Column("spot_ask_size", sa.Float(), nullable=True),
        sa.Column("perp_received_at", TZDateTime(), nullable=True),
        sa.Column("perp_venue_at", TZDateTime(), nullable=True),
        sa.Column("perp_bid", sa.Float(), nullable=True),
        sa.Column("perp_bid_size", sa.Float(), nullable=True),
        sa.Column("perp_ask", sa.Float(), nullable=True),
        sa.Column("perp_ask_size", sa.Float(), nullable=True),
        sa.Column("funding_received_at", TZDateTime(), nullable=True),
        sa.Column("funding_venue_at", TZDateTime(), nullable=True),
        sa.Column("predicted_relative_funding", sa.Float(), nullable=True),
        sa.Column("next_funding_at", TZDateTime(), nullable=True),
        sa.CheckConstraint("asset IN ('BTC', 'ETH')", name="ck_market_quote_funding_asset"),
        sa.CheckConstraint(
            "spot_received_at IS NOT NULL OR perp_received_at IS NOT NULL "
            "OR funding_received_at IS NOT NULL",
            name="ck_market_quote_funding_has_observation",
        ),
    )


def downgrade() -> None:
    """Remove only the independently collected minute samples."""
    op.drop_table(_TABLE)
