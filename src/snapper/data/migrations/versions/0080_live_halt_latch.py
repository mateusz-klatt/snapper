"""Add the durable live halt latch. Revises 0079.

The table starts empty, which reads as never latched. A latch or an owner
reset closes the active version and inserts its successor. Downgrade refuses
while the active version is latched, because dropping the table would silently
release a stop the owner or the drawdown trigger set.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from snapper.core.live_halt_risk import CK_LIVE_HALT_ACTOR_KIND
from snapper.core.live_halt_risk import CK_LIVE_HALT_LATCHED_AT
from snapper.core.live_halt_risk import CK_LIVE_HALT_SCOPE
from snapper.core.live_halt_risk import CK_LIVE_HALT_STATE
from snapper.data.models import TZDateTime
from snapper.data.models import UUIDColumn

revision: str = "0080"
down_revision: str | None = "0079"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "live_halt_latches"
_KNOWN_TO_ACTIVE_PG = "known_to = '9999-12-31T23:59:59+00:00'"
_KNOWN_TO_ACTIVE_SQLITE = "known_to = '9999-12-31 23:59:59.000000'"


def upgrade() -> None:
    """Create the latch table and its active-row unique indexes."""
    op.create_table(
        _TABLE,
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("public_id", UUIDColumn(), nullable=False),
        sa.Column("session_id", UUIDColumn(), nullable=False),
        sa.Column("sequence_id", sa.Integer(), nullable=False),
        sa.Column("timestamp", TZDateTime(), nullable=False),
        sa.Column("known_to", TZDateTime(), nullable=False),
        sa.Column("scope", sa.String(length=16), nullable=False),
        sa.Column("state", sa.String(length=16), nullable=False),
        sa.Column("reason", sa.String(length=256), nullable=False),
        sa.Column("actor_kind", sa.String(length=16), nullable=False),
        sa.Column("actor", sa.String(length=128), nullable=False),
        sa.Column("latched_at", TZDateTime(), nullable=True),
        sa.CheckConstraint(CK_LIVE_HALT_SCOPE, name="ck_live_halt_latches_scope"),
        sa.CheckConstraint(CK_LIVE_HALT_STATE, name="ck_live_halt_latches_state"),
        sa.CheckConstraint(CK_LIVE_HALT_ACTOR_KIND, name="ck_live_halt_latches_actor_kind"),
        sa.CheckConstraint(CK_LIVE_HALT_LATCHED_AT, name="ck_live_halt_latches_latched_at"),
    )
    for name, column in (
        ("ix_live_halt_latches_public_id", "public_id"),
        ("uq_live_halt_latches_scope", "scope"),
    ):
        op.create_index(
            name,
            _TABLE,
            [column],
            unique=True,
            sqlite_where=sa.text(_KNOWN_TO_ACTIVE_SQLITE),
            postgresql_where=sa.text(_KNOWN_TO_ACTIVE_PG),
        )


def downgrade() -> None:
    """Drop the latch table unless its active version is latched.

    Raises:
        RuntimeError: When the live halt latch is currently set.
    """
    latches = sa.table(
        _TABLE,
        sa.column("state", sa.String),
        sa.column("known_to", TZDateTime()),
    )
    bind = op.get_bind()
    active = _KNOWN_TO_ACTIVE_PG if bind.dialect.name == "postgresql" else _KNOWN_TO_ACTIVE_SQLITE
    latched = bind.scalar(
        sa.select(sa.func.count())
        .select_from(latches)
        .where(latches.c.state == "latched", sa.text(active))
    )
    if latched:
        raise RuntimeError("Cannot downgrade while the live halt latch is set")
    op.drop_index("uq_live_halt_latches_scope", table_name=_TABLE)
    op.drop_index("ix_live_halt_latches_public_id", table_name=_TABLE)
    op.drop_table(_TABLE)
