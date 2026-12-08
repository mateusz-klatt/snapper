"""Seed operator-configurable AI principal limits. Revises 0078."""

from collections.abc import Sequence
from datetime import UTC
from datetime import datetime
from uuid import uuid7

import sqlalchemy as sa
from alembic import op

from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import TZDateTime
from snapper.data.models import UUIDColumn

revision: str = "0079"
down_revision: str | None = "0078"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_DEFAULTS = (
    ("max_ai_delegates_per_owner", "10", "Maximum active AI delegates per owner (1–50)."),
    ("max_ai_researchers_per_owner", "5", "Maximum active AI researchers per owner (1–50)."),
)


def upgrade() -> None:
    """Add the Settings UI rows while preserving existing configured values."""
    settings = sa.table(
        "settings",
        sa.column("key", sa.String),
        sa.column("value", sa.Text),
        sa.column("category", sa.String),
        sa.column("description", sa.String),
        sa.column("public_id", UUIDColumn()),
        sa.column("session_id", UUIDColumn()),
        sa.column("sequence_id", sa.Integer),
        sa.column("timestamp", TZDateTime()),
        sa.column("known_to", TZDateTime()),
        sa.column("is_encrypted", sa.Boolean),
    )
    now = datetime.now(UTC)
    session_id = str(uuid7())
    for sequence, (key, value, description) in enumerate(_DEFAULTS, start=1):
        row = sa.select(
            sa.literal(key),
            sa.literal(value),
            sa.literal("ai_integration"),
            sa.literal(description),
            sa.literal(str(uuid7()), UUIDColumn()),
            sa.literal(session_id, UUIDColumn()),
            sa.literal(sequence),
            sa.literal(now, TZDateTime()),
            sa.literal(KNOWN_TO_MAX, TZDateTime()),
            sa.false(),
        ).where(~sa.exists().where(settings.c.key == key, settings.c.known_to == KNOWN_TO_MAX))
        op.execute(settings.insert().from_select(settings.c.keys(), row))


def downgrade() -> None:
    """Remove both keys and their history, including operator edits.

    Upgrading again recreates the defaults.
    """
    settings = sa.table("settings", sa.column("key", sa.String))
    keys = [key for key, _, _ in _DEFAULTS]
    op.execute(settings.delete().where(settings.c.key.in_(keys)))
