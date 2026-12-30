"""Let the trade integrity monitors follow ``trades.id``.

The monitors swept by bus time and read the last 6.5 hours again every 30
minutes to find late commits. PostgreSQL now stores the page key, fixed ceiling,
coverage and the start of any speculative scan. The new columns are
nullable, so revision 0096 code keeps working on the upgraded table. Revises
0096.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from snapper.data.models import TZDateTime

revision: str = "0097"
down_revision: str | None = "0096"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "trade_integrity_monitor_cursors"
_COLUMNS = (
    "scanned_id",
    "ceiling_id",
    "ceiling_xid",
    "recheck_id",
    "recheck_xid",
    "last_allocated_id",
)
_TIMES = (
    "scanned_executed_at",
    "ceiling_at",
    "id_covered_through",
    "id_start",
    "scanned_timestamp",
)


def _bound_lock_wait() -> None:
    """Keep the cursor alteration from waiting behind a monitor indefinitely."""
    if op.get_bind().dialect.name == "postgresql":
        op.execute("SET LOCAL lock_timeout = '5s'")


def upgrade() -> None:
    """Add the empty id progress columns."""
    _bound_lock_wait()
    for column in _COLUMNS:
        op.add_column(_TABLE, sa.Column(column, sa.BigInteger(), nullable=True))
    for column in _TIMES:
        op.add_column(_TABLE, sa.Column(column, TZDateTime(), nullable=True))

    op.add_column(_TABLE, sa.Column("ceiling_writers", sa.JSON(none_as_null=True), nullable=True))


def downgrade() -> None:
    """Drop the id progress and leave the time-based cursor in charge."""
    _bound_lock_wait()
    op.drop_column(_TABLE, "ceiling_writers")
    for column in reversed(_COLUMNS + _TIMES):
        op.drop_column(_TABLE, column)
