"""Let the trade integrity monitors follow ``trades.id``.

The monitors swept by bus time and read the last 6.5 hours again every 30
minutes to find late commits. Following the row id checks each row once. The
five columns hold that progress and stay empty until the first pass. They are
nullable, so revision 0096 code keeps working on the upgraded table. Revises
0096.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0097"
down_revision: str | None = "0096"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "trade_integrity_monitor_cursors"
_COLUMNS = ("scanned_id", "ceiling_id", "ceiling_xid", "recheck_id", "recheck_xid")


def upgrade() -> None:
    """Add the empty id progress columns."""
    for column in _COLUMNS:
        op.add_column(_TABLE, sa.Column(column, sa.BigInteger(), nullable=True))


def downgrade() -> None:
    """Drop the id progress and leave the time-based cursor in charge."""
    for column in reversed(_COLUMNS):
        op.drop_column(_TABLE, column)
