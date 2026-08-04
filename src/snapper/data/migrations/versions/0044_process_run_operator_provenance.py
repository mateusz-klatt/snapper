"""Pin process-run desk provenance outside captured parameter JSON.

Historical and core rows remain NULL. New strategy-run writers stamp the
resolved operator alongside the existing wallet provenance so authorization
never has to reinterpret mutable configuration or arbitrary captured JSON.
Revises 0043.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0044"
down_revision: str | None = "0043"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "process_runs"
_COLUMN = "operator_public_id"
_INDEX = "ix_process_runs_operator_public_id"


def _uuid_col() -> sa.types.TypeEngine[str]:
    """Build native PostgreSQL UUID storage with SQLite text fallback."""
    return sa.String(36).with_variant(postgresql.UUID(as_uuid=False), "postgresql")


def upgrade() -> None:
    """Add nullable immutable desk provenance without rewriting history."""
    op.add_column(_TABLE, sa.Column(_COLUMN, _uuid_col(), nullable=True))
    op.create_index(_INDEX, _TABLE, [_COLUMN])


def downgrade() -> None:
    """Drop process-run desk provenance."""
    op.drop_index(_INDEX, table_name=_TABLE)
    op.drop_column(_TABLE, _COLUMN)
