"""Index native fill aliases for durable booking ownership checks.

Each index covers one native identifier within the execution shard. Keep
the predicate identical to the admission query so PostgreSQL can combine
the two indexes even in a generic prepared plan. Concurrent PostgreSQL
operations use their own transaction boundary so venue writes can continue.
"""

from collections.abc import Iterator
from collections.abc import Sequence
from contextlib import contextmanager

import sqlalchemy as sa
from alembic import op

revision: str = "0087"
down_revision: str | None = "0086"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "venue_events"
_FILL_PREDICATE = "event_type = 'fill_observed'"
_INDEXES = (
    ("ix_venue_events_fill_shard_exec", "exec_id"),
    ("ix_venue_events_fill_shard_trade", "trade_id"),
)


def upgrade() -> None:
    """Install the native alias indexes, retrying an interrupted concurrent build."""
    if op.get_bind().dialect.name != "postgresql":
        for name, alias in _INDEXES:
            op.create_index(
                name,
                _TABLE,
                ["shard_key", alias],
                sqlite_where=sa.text(_FILL_PREDICATE),
                if_not_exists=True,
            )
        return

    with op.get_context().autocommit_block(), _bounded_ddl():
        schema = _table_schema()
        for name, alias in _INDEXES:
            if _index_state(name) == "invalid":
                op.drop_index(
                    name,
                    table_name=_TABLE,
                    schema=schema,
                    postgresql_concurrently=True,
                    if_exists=True,
                )
            op.create_index(
                name,
                _TABLE,
                ["shard_key", alias],
                schema=schema,
                postgresql_where=sa.text(_FILL_PREDICATE),
                postgresql_concurrently=True,
                if_not_exists=True,
            )
            if _index_state(name) != "valid":
                raise RuntimeError(f"Index {name} is not valid after its concurrent build")


def downgrade() -> None:
    """Drop only the two alias indexes and allow a partially completed retry."""
    if op.get_bind().dialect.name != "postgresql":
        for name, _ in _INDEXES:
            op.drop_index(name, table_name=_TABLE, if_exists=True)
        return

    with op.get_context().autocommit_block(), _bounded_ddl():
        schema = _table_schema()
        for name, _ in _INDEXES:
            op.drop_index(
                name,
                table_name=_TABLE,
                schema=schema,
                postgresql_concurrently=True,
                if_exists=True,
            )


def _index_state(name: str) -> str:
    """Inspect an index of the actual venue-events table in its own schema."""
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
        {"table": _TABLE, "name": name},
    )
    return "missing" if state is None else str(state)


def _table_schema() -> str:
    """Resolve the venue-events table schema before issuing index DDL."""
    schema = op.get_bind().scalar(
        sa.text(
            "SELECT n.nspname FROM pg_class t "
            "JOIN pg_namespace n ON n.oid = t.relnamespace "
            "WHERE t.oid = to_regclass(:table)"
        ),
        {"table": _TABLE},
    )
    if schema is None:
        raise RuntimeError(f"Cannot resolve schema of {_TABLE}")
    return str(schema)


@contextmanager
def _bounded_ddl() -> Iterator[None]:
    """Bound the lock wait and runtime of concurrent index operations."""
    op.execute("SET lock_timeout = '5s'")
    op.execute("SET statement_timeout = '15min'")
    try:
        yield
    finally:
        op.execute("RESET statement_timeout")
        op.execute("RESET lock_timeout")
