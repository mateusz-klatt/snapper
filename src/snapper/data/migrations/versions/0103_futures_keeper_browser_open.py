"""Retain the origin of confirmed browser futures keeper openings.

Revises 0100.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0103"
down_revision: str | None = "0100"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "futures_keeper_requests"
_ORIGIN = "browser_open"
_CLOSE_BLOCKED = "close_blocked"


def upgrade() -> None:
    """Distinguish browser openings from CLI and historical requests."""
    op.add_column(
        _TABLE, sa.Column(_ORIGIN, sa.Boolean(), nullable=False, server_default=sa.false())
    )

    op.add_column(
        _TABLE, sa.Column(_CLOSE_BLOCKED, sa.Boolean(), nullable=False, server_default=sa.false())
    )


def downgrade() -> None:
    """Remove the origin after all browser openings have been resolved."""
    op.drop_column(_TABLE, _CLOSE_BLOCKED)
    op.drop_column(_TABLE, _ORIGIN)
