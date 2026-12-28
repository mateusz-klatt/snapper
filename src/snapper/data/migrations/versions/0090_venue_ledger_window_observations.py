"""Keep observations of Kraken ledger windows separately from the mutable cursor.

This adds an empty table. It neither backfills missing evidence nor changes
the reconciliation methods, verdicts or old ledger postings. Revises 0089.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from snapper.data.models import TZDateTime
from snapper.data.models import UUIDColumn

revision: str = "0090"
down_revision: str | None = "0089"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "venue_ledger_window_observations"


def upgrade() -> None:
    """Create the append-only per-pass observation table."""
    op.create_table(
        _TABLE,
        sa.Column("observation_id", UUIDColumn(), primary_key=True),
        sa.Column("wallet_public_id", UUIDColumn(), nullable=False),
        sa.Column("exchange", sa.String(32), nullable=False),
        sa.Column("mode", sa.String(8), nullable=False),
        sa.Column("window_start", sa.BigInteger(), nullable=False),
        sa.Column("window_end", sa.BigInteger(), nullable=False),
        sa.Column("first_offset", sa.Integer(), nullable=False),
        sa.Column("next_offset", sa.Integer(), nullable=False),
        sa.Column("previous_observation_id", UUIDColumn()),
        sa.Column("reported_count", sa.Integer()),
        sa.Column("received_count", sa.Integer(), nullable=False),
        sa.Column("evidence_status", sa.String(40)),
        sa.Column("started_at", TZDateTime(), nullable=False),
        sa.Column("completed_at", TZDateTime(), nullable=False),
        sa.Column("pages_json", sa.Text(), nullable=False),
        sa.CheckConstraint("exchange = 'kraken'", name="ck_venue_ledger_windows_exchange"),
        sa.CheckConstraint("mode = 'live'", name="ck_venue_ledger_windows_mode"),
        sa.CheckConstraint(
            "evidence_status IS NULL OR evidence_status IN ("
            "'ledger_cursor_gap', 'ledger_backlog', 'ledger_permission_missing')",
            name="ck_venue_ledger_windows_status",
        ),
        sa.CheckConstraint(
            "window_start >= 0 AND window_end >= window_start "
            "AND first_offset >= 0 AND next_offset >= 0",
            name="ck_venue_ledger_windows_bounds",
        ),
        sa.CheckConstraint(
            "received_count >= 0 AND (reported_count IS NULL OR reported_count >= 0)",
            name="ck_venue_ledger_windows_counts",
        ),
    )
    op.create_index(
        "ix_venue_ledger_windows_account",
        _TABLE,
        ["wallet_public_id", "window_start", "window_end", "completed_at"],
    )


def downgrade() -> None:
    """Drop the observation table only if no source evidence would be lost.

    Raises:
        RuntimeError: At least one observation has been recorded.
    """
    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        if bind.get_isolation_level() != "READ COMMITTED":
            raise RuntimeError("Venue ledger observation downgrade requires READ COMMITTED")
        bind.execute(sa.text(f"LOCK TABLE {_TABLE} IN ACCESS EXCLUSIVE MODE"))
    else:
        bind.exec_driver_sql(f"UPDATE {_TABLE} SET observation_id = observation_id WHERE 0")
        if getattr(bind.connection.driver_connection, "in_transaction", None) is not True:
            raise RuntimeError("Venue ledger observation downgrade requires a write transaction")
    observations = sa.table(_TABLE, sa.column("observation_id"))
    if bind.scalar(sa.select(observations.c.observation_id).limit(1)) is not None:
        raise RuntimeError(f"Cannot downgrade while {_TABLE} has rows")
    op.drop_table(_TABLE)
