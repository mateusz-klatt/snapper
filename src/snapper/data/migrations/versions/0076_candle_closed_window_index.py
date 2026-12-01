"""Index closed candle versions for incremental audit archives.

The archive reads one instrument and timeframe at a time and uses a half-open
range on ``known_to``. The partial B-tree excludes the open-ended sentinel,
matching the archive query's inequality exactly.

PostgreSQL cannot build the partitioned parent index concurrently. A regular
``CREATE INDEX`` attaches equivalent valid leaf indexes and builds any that
are missing. Building a leaf scans it even if few rows are closed. The build
takes SHARE locks on the parent and leaves, blocking writes until commit.
On a large deployment, build the same partial index on each attached leaf
(including legacy and DEFAULT) beforehand with ``CREATE INDEX CONCURRENTLY``.
Remove any invalid indexes left by interrupted concurrent builds before
retrying them. Then run the migration in a quiet window so the parent index
can attach the existing indexes with a short metadata operation. The
downgrade takes ACCESS EXCLUSIVE locks and drops the attached leaf indexes.
Both directions use a 5-second lock timeout and 30-second statement timeout
on PostgreSQL so a contended or unexpectedly slow operation rolls back.

Revises 0075.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0076"
down_revision: str | None = "0075"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_INDEX = "ix_candle_closed_window"
_TABLE = "candles"


def _bound_postgresql_ddl() -> None:
    """Limit how long the index DDL can wait for and hold PostgreSQL locks."""
    if op.get_context().dialect.name == "postgresql":
        op.execute("SET LOCAL lock_timeout = '5s'")
        op.execute("SET LOCAL statement_timeout = '30s'")


def upgrade() -> None:
    """Create the archive lookup index on the parent and its partitions."""
    _bound_postgresql_ddl()
    op.create_index(
        _INDEX,
        _TABLE,
        ["instrument_public_id", "timeframe", "known_to"],
        sqlite_where=sa.text("known_to <> '9999-12-31 23:59:59.000000'"),
        postgresql_where=sa.text("known_to <> TIMESTAMPTZ '9999-12-31 23:59:59+00:00'"),
    )


def downgrade() -> None:
    """Drop the archive lookup index and its attached partition indexes."""
    _bound_postgresql_ddl()
    op.drop_index(_INDEX, table_name=_TABLE)
