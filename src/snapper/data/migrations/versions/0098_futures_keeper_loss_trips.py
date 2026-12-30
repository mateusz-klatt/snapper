"""Add durable wallet and mode loss episodes and unreadable-risk intervals."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from snapper.data.models import TZDateTime
from snapper.data.models import UUIDColumn

revision: str = "0098"
down_revision: str | None = "0097"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TRIPS = "futures_keeper_loss_trips"
_UNKNOWN = "futures_keeper_loss_unknown"
_ROUNDS = "futures_keeper_loss_rounds"
_FOREIGN = "futures_keeper_foreign_positions"


def upgrade() -> None:
    """Create the loss episode journal and current unreadable-risk intervals."""
    op.create_table(
        _TRIPS,
        sa.Column("wallet_public_id", UUIDColumn(), primary_key=True),
        sa.Column("mode", sa.String(8), primary_key=True),
        sa.Column("tripped_at", TZDateTime(), primary_key=True),
        sa.Column("account_digest", sa.String(64), nullable=False),
        sa.Column("result_usd", sa.Text(), nullable=False),
        sa.Column("limit_usd", sa.Text(), nullable=False),
        sa.Column("reset_at", TZDateTime(), nullable=True),
        sa.Column("reset_operator_public_id", UUIDColumn(), nullable=True),
        sa.Column("reset_reason", sa.Text(), nullable=True),
        sa.Column("baseline_usd", sa.Text(), nullable=True),
        sa.CheckConstraint("mode IN ('live', 'dry_run')", name="ck_futures_keeper_loss_trips_mode"),
        sa.CheckConstraint(
            "(reset_at IS NULL AND reset_operator_public_id IS NULL AND reset_reason IS NULL "
            "AND baseline_usd IS NULL) OR (reset_at IS NOT NULL AND reset_at > tripped_at "
            "AND reset_operator_public_id IS NOT NULL AND reset_reason IS NOT NULL "
            "AND baseline_usd IS NOT NULL)",
            name="ck_futures_keeper_loss_trips_reset",
        ),
    )
    op.create_index(
        "uq_futures_keeper_loss_trips_current",
        _TRIPS,
        ["wallet_public_id", "mode"],
        unique=True,
        sqlite_where=sa.text("reset_at IS NULL"),
        postgresql_where=sa.text("reset_at IS NULL"),
    )
    op.create_table(
        _UNKNOWN,
        sa.Column("wallet_public_id", UUIDColumn(), primary_key=True),
        sa.Column("mode", sa.String(8), primary_key=True),
        sa.Column("since", TZDateTime(), nullable=False),
        sa.Column("account_mismatch", sa.Boolean(), nullable=False),
        sa.CheckConstraint(
            "mode IN ('live', 'dry_run')", name="ck_futures_keeper_loss_unknown_mode"
        ),
    )

    op.create_table(
        _ROUNDS,
        sa.Column("wallet_public_id", UUIDColumn(), primary_key=True),
        sa.Column("mode", sa.String(8), primary_key=True),
        sa.Column("round_public_id", UUIDColumn(), primary_key=True),
        sa.Column("account_digest", sa.String(64), nullable=False),
        sa.Column("marked_at", TZDateTime(), nullable=True),
        sa.Column("last_loss_usd", sa.Text(), nullable=True),
        sa.Column("unknown_at", TZDateTime(), nullable=True),
        sa.Column("accepted_at", TZDateTime(), nullable=True),
        sa.Column("accepted_by", UUIDColumn(), nullable=True),
        sa.Column("acceptance_reason", sa.Text(), nullable=True),
        sa.CheckConstraint(
            "mode IN ('live', 'dry_run')", name="ck_futures_keeper_loss_rounds_mode"
        ),
    )

    op.create_table(
        _FOREIGN,
        sa.Column("wallet_public_id", UUIDColumn(), primary_key=True),
        sa.Column("since", TZDateTime(), primary_key=True),
        sa.Column("cleared_at", TZDateTime()),
    )
    op.create_index(
        "uq_futures_keeper_foreign_position_active",
        _FOREIGN,
        ["wallet_public_id"],
        unique=True,
        sqlite_where=sa.text("cleared_at IS NULL"),
        postgresql_where=sa.text("cleared_at IS NULL"),
    )


def downgrade() -> None:
    """Drop the empty structures while preserving audit and unresolved risk evidence.

    Raises:
        RuntimeError: If any loss table still holds evidence.
    """
    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        bind.execute(
            sa.text(
                f"LOCK TABLE {_TRIPS}, {_UNKNOWN}, {_ROUNDS}, {_FOREIGN} IN ACCESS EXCLUSIVE MODE"
            )
        )
    for name in (_TRIPS, _UNKNOWN, _ROUNDS, _FOREIGN):
        table = sa.table(name, sa.column("wallet_public_id"))
        if bind.scalar(sa.select(table.c.wallet_public_id).limit(1)) is not None:
            raise RuntimeError(f"Cannot downgrade while {name} has rows")
    op.drop_table(_FOREIGN)
    op.drop_table(_ROUNDS)
    op.drop_table(_UNKNOWN)
    op.drop_table(_TRIPS)
