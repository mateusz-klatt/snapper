"""Add the one-shot round-trip journal.

One row per strategy name records the buy, the exit, and the terminal
outcome. Revises 0075.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from snapper.data.models import CK_ONESHOT_ROUNDTRIP_EXIT_DEADLINE
from snapper.data.models import CK_ONESHOT_ROUNDTRIP_OUTCOME
from snapper.data.models import CK_ONESHOT_ROUNDTRIP_PHASE
from snapper.data.models import CK_ONESHOT_ROUNDTRIP_SELL_SIGNAL
from snapper.data.models import TZDateTime
from snapper.data.models import UUIDColumn

revision: str = "0076"
down_revision: str | None = "0075"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "oneshot_roundtrip_journal"


def upgrade() -> None:
    """Create the one-shot round-trip journal."""
    op.create_table(
        _TABLE,
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("strategy_name", sa.String(length=64), nullable=False),
        sa.Column("phase", sa.String(length=16), nullable=False),
        sa.Column("outcome", sa.String(length=16), nullable=True),
        sa.Column("incident_reason", sa.String(length=256), nullable=True),
        sa.Column("exchange", sa.String(length=32), nullable=False),
        sa.Column("instrument", sa.String(length=64), nullable=False),
        sa.Column("wallet_public_id", UUIDColumn(), nullable=False),
        sa.Column("operator_public_id", UUIDColumn(), nullable=False),
        sa.Column("quantity_text", sa.String(length=64), nullable=False),
        sa.Column("max_order_base_qty_text", sa.String(length=64), nullable=False),
        sa.Column("buy_signal_public_id", UUIDColumn(), nullable=False),
        sa.Column("buy_deadline", TZDateTime(), nullable=False),
        sa.Column("buy_command_public_id", UUIDColumn(), nullable=True),
        sa.Column("sell_signal_public_id", UUIDColumn(), nullable=True),
        sa.Column("exit_deadline", TZDateTime(), nullable=True),
        sa.Column("sell_command_public_id", UUIDColumn(), nullable=True),
        sa.Column("credential_public_id", UUIDColumn(), nullable=False),
        sa.Column("credential_timestamp", TZDateTime(), nullable=False),
        sa.Column("proven_long_text", sa.String(length=64), nullable=True),
        sa.Column("created_at", TZDateTime(), nullable=False),
        sa.Column("updated_at", TZDateTime(), nullable=False),
        sa.UniqueConstraint("strategy_name", name="uq_oneshot_roundtrip_strategy_name"),
        sa.CheckConstraint(CK_ONESHOT_ROUNDTRIP_PHASE, name="ck_oneshot_roundtrip_phase"),
        sa.CheckConstraint(CK_ONESHOT_ROUNDTRIP_OUTCOME, name="ck_oneshot_roundtrip_outcome"),
        sa.CheckConstraint(
            CK_ONESHOT_ROUNDTRIP_SELL_SIGNAL, name="ck_oneshot_roundtrip_sell_signal"
        ),
        sa.CheckConstraint(
            CK_ONESHOT_ROUNDTRIP_EXIT_DEADLINE, name="ck_oneshot_roundtrip_exit_deadline"
        ),
    )


def downgrade() -> None:
    """Drop the one-shot round-trip journal."""
    op.drop_table(_TABLE)
