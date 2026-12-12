"""Widen the feed-health row id and its sequence to 64 bits. Revises 0080.

The periodic feed-health flush upserts every tracked key with ``INSERT ... ON
CONFLICT DO UPDATE``. PostgreSQL draws a sequence value for each proposed row
before it detects the conflict, so a table of a few thousand rows consumes tens
of millions of values a day. The 32-bit sequence ran out on 2026-12-11 and every
flush failed from then on (#585). A 64-bit sequence cannot run out at that rate.

A sequence created for an INTEGER column keeps its own 32-bit type when only the
column is altered, so both are widened. SQLite integers are already 64-bit and
its rowid is not drawn per conflict, so nothing changes there.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0081"
down_revision: str | None = "0080"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "instrument_feed_health"
_SEQUENCE = "instrument_feed_health_id_seq"
_LOCK_TIMEOUT = "SET LOCAL lock_timeout = '5s'"
"""Fail the migration instead of queueing every publisher write behind a long transaction."""


def _is_sqlite() -> bool:
    """Return whether the migration is executing against SQLite."""
    return op.get_bind().dialect.name == "sqlite"


def upgrade() -> None:
    """Widen the id column and its sequence to BIGINT on PostgreSQL."""
    if _is_sqlite():
        return
    op.execute(sa.text(_LOCK_TIMEOUT))
    op.alter_column(
        _TABLE,
        "id",
        existing_type=sa.Integer(),
        type_=sa.BigInteger(),
        existing_nullable=False,
    )
    op.execute(sa.text(f"ALTER SEQUENCE {_SEQUENCE} AS BIGINT"))


def downgrade() -> None:
    """Narrow the id column and its sequence back to INTEGER on PostgreSQL.

    Ids above the 32-bit limit would not fit, so the table is emptied and its
    sequence restarted first. It only holds current state: running publishers
    write every live key again within one flush interval.
    """
    if _is_sqlite():
        return
    op.execute(sa.text(_LOCK_TIMEOUT))
    op.execute(sa.text(f"TRUNCATE TABLE {_TABLE} RESTART IDENTITY"))
    op.execute(sa.text(f"ALTER SEQUENCE {_SEQUENCE} AS INTEGER"))
    op.alter_column(
        _TABLE,
        "id",
        existing_type=sa.BigInteger(),
        type_=sa.Integer(),
        existing_nullable=False,
    )
