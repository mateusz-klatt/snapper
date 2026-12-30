"""Store an encrypted Android preview key with its exact notification binding.

Existing notification bindings default to generic delivery.

Revises 0099.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0100"
down_revision: str | None = "0099"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Add the nullable ciphertext to existing notification bindings."""
    op.add_column(
        "notification_devices", sa.Column("android_preview_key_encrypted", sa.Text(), nullable=True)
    )


def downgrade() -> None:
    """Return existing bindings to generic Android delivery."""
    op.drop_column("notification_devices", "android_preview_key_encrypted")
