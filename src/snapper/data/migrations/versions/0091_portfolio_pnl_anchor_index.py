"""Index current and historical portfolio P&L anchor lookups.

The partial index covers both sentinel-current and historical as-of anchor
reads without indexing sampled points. Keep the predicate identical to the
repository queries so PostgreSQL can pick the index in a generic prepared
plan. Concurrent PostgreSQL DDL runs outside a transaction so P&L writes can
continue, and the additive index remains compatible with revision 0090 code.
"""

from collections.abc import Iterator
from collections.abc import Sequence
from contextlib import contextmanager

import sqlalchemy as sa
from alembic import op

revision: str = "0091"
down_revision: str | None = "0090"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "portfolio_pnl_points"
_INDEX = "ix_portfolio_pnl_points_anchor"
_COLUMNS = ("wallet_public_id", "mode", "valuation_ccy")
_ANCHOR_PREDICATE = "point_kind = 'anchor'"


def upgrade() -> None:
    """Install the partial anchor index, repairing an invalid concurrent remnant."""
    if op.get_bind().dialect.name != "postgresql":
        op.create_index(
            _INDEX,
            _TABLE,
            list(_COLUMNS),
            sqlite_where=sa.text(_ANCHOR_PREDICATE),
            if_not_exists=True,
        )
        return

    with op.get_context().autocommit_block(), _bounded_ddl():
        schema = _table_schema()
        if _index_state(_INDEX) == "invalid":
            op.drop_index(
                _INDEX,
                table_name=_TABLE,
                schema=schema,
                postgresql_concurrently=True,
                if_exists=True,
            )
        op.create_index(
            _INDEX,
            _TABLE,
            list(_COLUMNS),
            schema=schema,
            postgresql_where=sa.text(_ANCHOR_PREDICATE),
            postgresql_concurrently=True,
            if_not_exists=True,
        )
        if _index_state(_INDEX) != "valid":
            raise RuntimeError(f"Index {_INDEX} is not valid after its concurrent build")


def downgrade() -> None:
    """Drop only the partial anchor index and allow a repeated downgrade."""
    if op.get_bind().dialect.name != "postgresql":
        op.drop_index(_INDEX, table_name=_TABLE, if_exists=True)
        return

    with op.get_context().autocommit_block(), _bounded_ddl():
        schema = _table_schema()
        op.drop_index(
            _INDEX,
            table_name=_TABLE,
            schema=schema,
            postgresql_concurrently=True,
            if_exists=True,
        )


def _index_state(name: str) -> str:
    """Inspect an index of the actual portfolio P&L points table in its own schema."""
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
    """Resolve the portfolio P&L points table schema before issuing index DDL."""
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
