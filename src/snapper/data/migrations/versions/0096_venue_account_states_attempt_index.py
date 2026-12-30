"""Index historical and current venue account state lookups by public_id and attempt.

Margin cash verdict verification and read-authority validation look up a
``venue_account_states`` row by ``(public_id, current_attempt_observation_id)``
without filtering on ``known_to``, because the snapshot that backed a cut may
already have been superseded by a newer SCD2 revision. The existing unique index
``ix_venue_account_states_public_id`` covers only active ``known_to`` rows, so
PostgreSQL falls back to a full parallel sequential scan across all historical
rows inside the 1.0 s margin cash write fence.

Adding a full B-tree index on ``(public_id, current_attempt_observation_id)``
satisfies those exact lookups directly without blocking live writers: PostgreSQL
runs ``CREATE INDEX CONCURRENTLY`` outside a transaction, and the additive index
stays compatible with revision 0095 code during a rollback.
"""

from collections.abc import Iterator
from collections.abc import Sequence
from contextlib import contextmanager

import sqlalchemy as sa
from alembic import op

revision: str = "0096"
down_revision: str | None = "0095"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "venue_account_states"
_INDEX = "ix_venue_account_states_public_id_attempt"
_COLUMNS = ("public_id", "current_attempt_observation_id")


def upgrade() -> None:
    """Install the attempt lookup index, repairing an invalid concurrent remnant."""
    if op.get_bind().dialect.name != "postgresql":
        op.create_index(
            _INDEX,
            _TABLE,
            list(_COLUMNS),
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
            postgresql_concurrently=True,
            if_not_exists=True,
        )
        if _index_state(_INDEX) != "valid":
            raise RuntimeError(f"Index {_INDEX} is not valid after its concurrent build")


def downgrade() -> None:
    """Drop only the attempt lookup index and allow a repeated downgrade."""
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
    """Inspect an index of the actual venue_account_states table in its own schema."""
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
    """Resolve the venue_account_states table schema before issuing index DDL."""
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
