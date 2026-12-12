"""Add the durable live halt latch. Revises 0082.

The upgrade seeds one explicit ``released`` row. Admission requires exactly
one open row, so an empty table means the state is unavailable and refuses
live orders. A latch or an owner reset closes the active version and inserts
its successor. Downgrade refuses while the active version is latched, because
dropping the table would silently release a stop the owner or the drawdown
trigger set.
"""

from collections.abc import Sequence
from datetime import UTC
from datetime import datetime
from uuid import uuid7

import sqlalchemy as sa
from alembic import op

from snapper.core.live_order_risk import LIVE_CAP_REDUCTION_EXEMPTION
from snapper.core.live_order_risk import LIVE_CAP_REDUCTION_EXEMPTION_DESCRIPTION
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Setting

revision: str = "0083"
down_revision: str | None = "0082"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "live_halt_latches"
_KNOWN_TO_ACTIVE_PG = "known_to = '9999-12-31T23:59:59+00:00'"
_KNOWN_TO_ACTIVE_SQLITE = "known_to = '9999-12-31 23:59:59.000000'"
_UUID = sa.String(36).with_variant(sa.Uuid(as_uuid=False), "postgresql")
_TIMESTAMP = sa.DateTime(timezone=True)


def upgrade() -> None:
    """Create the latch table and its active-row indexes, then seed ``released``."""
    op.create_table(
        _TABLE,
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("public_id", _UUID, nullable=False),
        sa.Column("session_id", _UUID, nullable=False),
        sa.Column("sequence_id", sa.Integer(), nullable=False),
        sa.Column("timestamp", _TIMESTAMP, nullable=False),
        sa.Column("known_to", _TIMESTAMP, nullable=False),
        sa.Column("scope", sa.String(length=16), nullable=False),
        sa.Column("state", sa.String(length=16), nullable=False),
        sa.Column("reason", sa.String(length=256), nullable=False),
        sa.Column("actor_kind", sa.String(length=16), nullable=False),
        sa.Column("actor", sa.String(length=128), nullable=False),
        sa.Column("episode_id", _UUID, nullable=True),
        sa.Column("latched_at", _TIMESTAMP, nullable=True),
        sa.CheckConstraint("scope = 'live'", name="ck_live_halt_latches_scope"),
        sa.CheckConstraint("state IN ('latched', 'released')", name="ck_live_halt_latches_state"),
        sa.CheckConstraint(
            "actor_kind IN ('owner', 'operator', 'system')",
            name="ck_live_halt_latches_actor_kind",
        ),
        sa.CheckConstraint(
            "(state = 'latched' AND latched_at IS NOT NULL AND episode_id IS NOT NULL) OR "
            "(state = 'released' AND latched_at IS NULL)",
            name="ck_live_halt_latches_episode",
        ),
        if_not_exists=True,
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
            if_not_exists=True,
        )
    op.create_index(
        "ix_control_client_message",
        "control",
        ["client_public_id", "message_type", "id"],
        sqlite_where=sa.text("client_public_id IS NOT NULL"),
        postgresql_where=sa.text("client_public_id IS NOT NULL"),
        if_not_exists=True,
    )
    _seed_released()
    _seed_cap_exemption()


def _latches() -> sa.TableClause:
    """Return the migration-local table shape."""
    return sa.table(
        _TABLE,
        sa.column("public_id", _UUID),
        sa.column("session_id", _UUID),
        sa.column("sequence_id", sa.Integer),
        sa.column("timestamp", _TIMESTAMP),
        sa.column("known_to", _TIMESTAMP),
        sa.column("scope", sa.String),
        sa.column("state", sa.String),
        sa.column("reason", sa.String),
        sa.column("actor_kind", sa.String),
        sa.column("actor", sa.String),
    )


def _active(bind: sa.Connection) -> sa.TextClause:
    """Return the dialect's open-version predicate."""
    postgres = bind.dialect.name == "postgresql"
    return sa.text(_KNOWN_TO_ACTIVE_PG if postgres else _KNOWN_TO_ACTIVE_SQLITE)


def _seed_released() -> None:
    """Insert the released row unless an open version already exists."""
    bind = op.get_bind()
    latches = _latches()
    if bind.scalar(sa.select(latches.c.state).where(_active(bind)).limit(1)) is not None:
        return
    bind.execute(
        sa.insert(latches).values(
            public_id=str(uuid7()),
            session_id=str(uuid7()),
            sequence_id=1,
            timestamp=datetime.now(UTC),
            known_to=datetime(9999, 12, 31, 23, 59, 59, tzinfo=UTC),
            scope="live",
            state="released",
            reason="Initial state",
            actor_kind="system",
            actor="migration 0083",
        )
    )


def downgrade() -> None:
    """Drop the latch table unless its active version is latched.

    Raises:
        RuntimeError: When the live halt latch is currently set.
    """
    latches = _latches()
    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        bind.execute(sa.text("LOCK TABLE live_halt_latches IN ACCESS EXCLUSIVE MODE"))
    latched = bind.scalar(
        sa.select(sa.func.count())
        .select_from(latches)
        .where(latches.c.state == "latched", _active(bind))
    )
    if latched:
        raise RuntimeError("Cannot downgrade while the live halt latch is set")
    op.drop_index("uq_live_halt_latches_scope", table_name=_TABLE)
    op.drop_index("ix_live_halt_latches_public_id", table_name=_TABLE)
    op.drop_table(_TABLE)
    op.drop_index("ix_control_client_message", table_name="control")


def _seed_cap_exemption() -> None:
    """Seed the fail-closed policy while retaining an existing policy and its history."""
    bind = op.get_bind()
    key = LIVE_CAP_REDUCTION_EXEMPTION
    if bind.scalar(sa.select(Setting.id).where(Setting.key == key).limit(1)) is None:
        bind.execute(
            sa.insert(Setting).values(
                key=key,
                value="false",
                category="risk",
                description=LIVE_CAP_REDUCTION_EXEMPTION_DESCRIPTION,
                session_id=str(uuid7()),
                sequence_id=1,
                timestamp=datetime.now(UTC),
                known_to=KNOWN_TO_MAX,
            )
        )
