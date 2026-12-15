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
On PostgreSQL it and the control lookup index are built ``CONCURRENTLY`` in an
autocommit block after the latch transaction commits, and dropped the same way
before the downgrade locks the latch table, with lock and statement timeouts.
An interrupted concurrent build can leave an INVALID index. A rerun of the
upgrade drops it concurrently and builds it again, and the upgrade fails unless
each index is valid afterwards. An interrupted drop is simply retried. The
downgrade waits at most 5 seconds for the latch table lock.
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
    if not installed:
        _seed_released()
    _seed_cap_exemption()
    _create_scan_indexes()


def _scan_indexes(postgres: bool) -> tuple[tuple[str, str, tuple[str, ...], str], ...]:
    """Name, table, columns and predicate of each partial index on a busy table."""
    active = _KNOWN_TO_ACTIVE_PG if postgres else _KNOWN_TO_ACTIVE_SQLITE
    return (
        (
            "ix_control_client_message",
            "control",
            ("client_public_id", "message_type", "id"),
            "client_public_id IS NOT NULL",
        ),
        (_SIBLING_INDEX, "trade_commands", _SIBLING_COLUMNS, f"{active} AND {_OPEN_INTENT}"),
    )


def _create_scan_indexes() -> None:
    """Build the control and sibling scan indexes, concurrently and bounded on PostgreSQL.

    The latch table and seeds commit first, so no latch lock is held during the
    builds, and writes to both tables continue while they run.
    """
    if op.get_bind().dialect.name != "postgresql":
        for name, table, columns, where in _scan_indexes(postgres=False):
            op.create_index(
                name, table, list(columns), sqlite_where=sa.text(where), if_not_exists=True
            )
        return
    with op.get_context().autocommit_block(), _bounded_ddl():
        for name, table, columns, where in _scan_indexes(postgres=True):
            if _index_state(name, table) == "invalid":
                op.drop_index(
                    name,
                    table_name=table,
                    schema=_table_schema(table),
                    postgresql_concurrently=True,
                    if_exists=True,
                )
            op.create_index(
                name,
                table,
                list(columns),
                postgresql_where=sa.text(where),
                postgresql_concurrently=True,
                if_not_exists=True,
            )
            if _index_state(name, table) != "valid":
                raise RuntimeError(f"Index {name} is not valid after its concurrent build")


def _index_state(name: str, table: str) -> str:
    """Tell whether a PostgreSQL index is missing, usable, or left broken by a failed build.

    The index is found through the table it belongs to, in that table's
    schema, so an index of the same name elsewhere on the search path never
    answers. It is usable only when it is valid, ready and live.
    """
    state = op.get_bind().scalar(
        sa.text(
            "SELECT CASE WHEN i.indisvalid AND i.indisready AND i.indislive "
            "THEN 'valid' ELSE 'invalid' END "
            "FROM pg_index i "
            "JOIN pg_class c ON c.oid = i.indexrelid "
            "JOIN pg_class t ON t.oid = i.indrelid "
            "WHERE i.indrelid = to_regclass(:table) "
            "AND c.relname = :name AND c.relnamespace = t.relnamespace"
        ),
        {"name": name, "table": table},
    )
    return "missing" if state is None else str(state)


def _table_schema(table: str) -> str | None:
    """Name the schema of the table the search path resolves, where its indexes live."""
    schema = op.get_bind().scalar(
        sa.text(
            "SELECT n.nspname FROM pg_class t "
            "JOIN pg_namespace n ON n.oid = t.relnamespace "
            "WHERE t.oid = to_regclass(:table)"
        ),
        {"table": table},
    )
    return None if schema is None else str(schema)


def _drop_scan_indexes() -> None:
    """Drop the control and sibling scan indexes before the latch is touched.

    On PostgreSQL the drops run concurrently and bounded in their own
    autocommit block. A timeout there leaves the latch table and the revision
    in place, and a retry skips what is already gone.
    """
    postgres = op.get_bind().dialect.name == "postgresql"
    if not postgres:
        for name, table, _, _ in _scan_indexes(postgres):
            op.drop_index(name, table_name=table, if_exists=True)
        return
    with op.get_context().autocommit_block(), _bounded_ddl():
        for name, table, _, _ in _scan_indexes(postgres):
            op.drop_index(
                name,
                table_name=table,
                schema=_table_schema(table),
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

    The release is checked first without a lock, so a refused downgrade
    changes nothing. The scan indexes are then dropped outside any latch lock.
    Finally the latch table is locked, the release is checked again, and the
    table is dropped in one transaction. If a stop wins between the two
    checks, the downgrade is refused with the latch intact and only the scan
    indexes gone.

    Raises:
        RuntimeError: When the current latch is missing, ambiguous or set.
    """
    _require_released()
    _drop_scan_indexes()
    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        bind.execute(sa.text("SET LOCAL lock_timeout = '5s'"))
        bind.execute(sa.text("LOCK TABLE live_halt_latches IN ACCESS EXCLUSIVE MODE"))
    else:
        bind.execute(sa.text("UPDATE live_halt_latches SET state = state WHERE 0 = 1"))
    _require_released()
    op.drop_index("uq_live_halt_latches_scope", table_name=_TABLE, if_exists=True)
    op.drop_index("ix_live_halt_latches_public_id", table_name=_TABLE, if_exists=True)
    op.drop_table(_TABLE)


def _require_released() -> None:
    """Refuse unless exactly one current latch row exists and it is released."""
    bind = op.get_bind()
    latches = _latches()
    states = bind.scalars(sa.select(latches.c.state).where(_active(bind))).all()
    if states != ["released"]:
        raise RuntimeError("Cannot downgrade without a single released live halt latch")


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
