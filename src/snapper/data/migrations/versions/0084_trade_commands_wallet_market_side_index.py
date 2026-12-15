"""Index trade commands by wallet, market and side. Revises 0083.

Every admission under a set latch sums the other orders of one wallet on one
market and side, inside a two second bound and under the shared latch lock.
No existing index covers those columns, so the scan read the whole command
history of every wallet. This composite index turns it into a range scan of
one wallet's orders on that market and side.
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0084"
down_revision: str | None = "0083"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_INDEX = "ix_trade_commands_wallet_market_side"
_TABLE = "trade_commands"


def upgrade() -> None:
    """Create the wallet, market and side lookup index."""
    op.create_index(_INDEX, _TABLE, ["wallet_public_id", "exchange", "instrument", "side"])


def downgrade() -> None:
    """Drop the wallet, market and side lookup index."""
    op.drop_index(_INDEX, table_name=_TABLE)
