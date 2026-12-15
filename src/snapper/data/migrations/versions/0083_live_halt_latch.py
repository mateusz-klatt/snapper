"""Add the durable live halt latch. Revises 0082.

The upgrade seeds one explicit ``released`` row. Admission requires exactly
one open row, so an empty table means the state is unavailable and refuses
live orders. A latch or an owner reset closes the active version and inserts
its successor. Downgrade refuses while the active version is latched, because
dropping the table would silently release a stop the owner or the drawdown
trigger set.

It also indexes the current live order intents by wallet, market, side and
id. Every admission under a set latch sums the other orders of one wallet on
one market and side, inside a two second bound and under the shared latch
lock. The partial index holds only current revisions of live create and
submit commands, so that scan never reads closed revisions or other wallets.
On PostgreSQL it is built and dropped ``CONCURRENTLY`` in an autocommit block
after the latch transaction commits, with lock and statement timeouts. An
interrupted concurrent build can leave an INVALID index, which must be
dropped before the upgrade is rerun.
"""

from collections.abc import Iterator
from collections.abc import Sequence
from contextlib import contextmanager
from datetime import UTC
from datetime import datetime
from uuid import uuid7

import sqlalchemy as sa
from alembic import op

revision: str = "0083"
down_revision: str | None = "0082"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "live_halt_latches"
_KNOWN_TO_ACTIVE_PG = "known_to = '9999-12-31T23:59:59+00:00'"
_KNOWN_TO_ACTIVE_SQLITE = "known_to = '9999-12-31 23:59:59.000000'"
_UUID = sa.String(36).with_variant(sa.Uuid(as_uuid=False), "postgresql")
_TIMESTAMP = sa.DateTime(timezone=True)
_SIBLING_INDEX = "ix_trade_commands_wallet_market_side"
_SIBLING_COLUMNS = ("wallet_public_id", "exchange", "instrument", "side", "id")
_OPEN_INTENT = "mode = 'live' AND origin = 'live' AND command_type IN ('create', 'submit')"


def upgrade() -> None:
    """Create the latch table and its active-row indexes, then seed ``released``."""
    installed = sa.inspect(op.get_bind()).has_table(_TABLE)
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
    if not installed:
        _seed_released()
    _seed_cap_exemption()
    _create_sibling_index()


def _create_sibling_index() -> None:
    """Build the sibling scan index, concurrently and bounded on PostgreSQL.

    The latch table and seeds commit first, so no latch lock is held during the
    build, and trade command writes continue while it runs.
    """
    if op.get_bind().dialect.name != "postgresql":
        op.create_index(
            _SIBLING_INDEX,
            "trade_commands",
            list(_SIBLING_COLUMNS),
            sqlite_where=sa.text(f"{_KNOWN_TO_ACTIVE_SQLITE} AND {_OPEN_INTENT}"),
            if_not_exists=True,
        )
        return
    with op.get_context().autocommit_block(), _bounded_ddl():
        op.create_index(
            _SIBLING_INDEX,
            "trade_commands",
            list(_SIBLING_COLUMNS),
            postgresql_where=sa.text(f"{_KNOWN_TO_ACTIVE_PG} AND {_OPEN_INTENT}"),
            postgresql_concurrently=True,
            if_not_exists=True,
        )


def _drop_sibling_index() -> None:
    """Drop the sibling scan index after the latch transaction has committed."""
    if op.get_bind().dialect.name != "postgresql":
        op.drop_index(_SIBLING_INDEX, table_name="trade_commands", if_exists=True)
        return
    with op.get_context().autocommit_block(), _bounded_ddl():
        op.drop_index(
            _SIBLING_INDEX,
            table_name="trade_commands",
            postgresql_concurrently=True,
            if_exists=True,
        )


@contextmanager
def _bounded_ddl() -> Iterator[None]:
    """Bound how long concurrent index DDL may wait for a lock and run."""
    op.execute("SET lock_timeout = '5s'")
    op.execute("SET statement_timeout = '15min'")
    try:
        yield
    finally:
        op.execute("RESET statement_timeout")
        op.execute("RESET lock_timeout")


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
    """Seed only a newly created table. A missing current row is a fault."""
    bind = op.get_bind()
    latches = _latches()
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
    """Require one explicit, current release while excluding concurrent stops.

    Raises:
        RuntimeError: When the current latch is missing, ambiguous or set.
    """
    latches = _latches()
    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        bind.execute(sa.text("LOCK TABLE live_halt_latches IN ACCESS EXCLUSIVE MODE"))
    else:
        bind.execute(sa.text("UPDATE live_halt_latches SET state = state WHERE 0 = 1"))
    states = bind.scalars(sa.select(latches.c.state).where(_active(bind))).all()
    if states != ["released"]:
        raise RuntimeError("Cannot downgrade without a single released live halt latch")
    op.drop_index("uq_live_halt_latches_scope", table_name=_TABLE, if_exists=True)
    op.drop_index("ix_live_halt_latches_public_id", table_name=_TABLE, if_exists=True)
    op.drop_table(_TABLE)
    op.drop_index("ix_control_client_message", table_name="control", if_exists=True)
    _drop_sibling_index()


def _seed_cap_exemption() -> None:
    """Seed the fail-closed policy while retaining an existing policy and its history."""
    bind = op.get_bind()
    key = "live_cap_reduction_exemption_enabled"
    settings = sa.table(
        "settings",
        sa.column("key"),
        sa.column("value"),
        sa.column("category"),
        sa.column("description"),
        sa.column("is_encrypted"),
        sa.column("public_id", _UUID),
        sa.column("session_id", _UUID),
        sa.column("sequence_id"),
        sa.column("timestamp", _TIMESTAMP),
        sa.column("known_to", _TIMESTAMP),
    )
    if bind.scalar(sa.select(settings.c.key).where(settings.c.key == key).limit(1)) is None:
        bind.execute(
            sa.insert(settings).values(
                key=key,
                value="false",
                category="risk",
                description="Allow proven position reductions to exceed live size caps.",
                is_encrypted=False,
                public_id=str(uuid7()),
                session_id=str(uuid7()),
                sequence_id=1,
                timestamp=datetime.now(UTC),
                known_to=datetime(9999, 12, 31, 23, 59, 59, tzinfo=UTC),
            )
        )
