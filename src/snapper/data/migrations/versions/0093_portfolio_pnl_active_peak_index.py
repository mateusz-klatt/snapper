"""Index active complete portfolio P&L samples by descending equity for causal peak reads.

Causal peak reads scan only active, complete sample rows with non-null cash and
position equity for one wallet, mode, currency, epoch, and calculation version.
Ordering the partial PostgreSQL B-tree by descending total equity and descending
point time lets generic prepared plans satisfy ``ORDER BY (cash_usd +
position_value_usd) DESC NULLS LAST, point_time DESC LIMIT 1`` without a full
table scan over historical SCD2 versions and inline opening baskets. SQLite does
not support ``NULLS LAST`` in index definitions, so the index is declared for
PostgreSQL only, matching ``PortfolioPnlPoint.__table_args__``.

Revises 0092.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0093"
down_revision: str | None = "0092"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "portfolio_pnl_points"
_INDEX = "ix_portfolio_pnl_points_active_peak"
_ACTIVE_PEAK_PREDICATE_PG = (
    "known_to = '9999-12-31T23:59:59+00:00' "
    "AND point_kind = 'sample' "
    "AND valuation_status = 'complete' "
    "AND cash_usd IS NOT NULL "
    "AND position_value_usd IS NOT NULL"
)


def upgrade() -> None:
    """Create the PostgreSQL partial active-peak index inside the migration transaction."""
    if op.get_context().dialect.name != "postgresql":
        return
    op.create_index(
        _INDEX,
        _TABLE,
        [
            "wallet_public_id",
            "mode",
            "valuation_ccy",
            "epoch_public_id",
            "calc_version",
            sa.text("(cash_usd + position_value_usd) DESC NULLS LAST"),
            sa.text("point_time DESC"),
        ],
        postgresql_where=sa.text(_ACTIVE_PEAK_PREDICATE_PG),
        if_not_exists=True,
    )


def downgrade() -> None:
    """Drop the PostgreSQL partial active-peak index."""
    if op.get_context().dialect.name != "postgresql":
        return
    op.drop_index(_INDEX, table_name=_TABLE, if_exists=True)
