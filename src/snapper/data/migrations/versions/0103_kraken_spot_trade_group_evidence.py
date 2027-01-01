"""Store immutable Kraken Spot consolidated trade evidence.

Revises 0102.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from snapper.data.models import TZDateTime
from snapper.data.models import UUIDColumn

revision: str = "0103"
down_revision: str | None = "0102"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "kraken_spot_trade_group_evidence"


def upgrade() -> None:
    """Add scoped evidence without changing stored executions or ledger postings."""
    op.create_table(
        _TABLE,
        sa.Column("wallet_public_id", UUIDColumn(), primary_key=True),
        sa.Column("account_scope", sa.String(160), primary_key=True),
        sa.Column("credential_public_id", UUIDColumn(), primary_key=True),
        sa.Column("credential_timestamp", TZDateTime(), primary_key=True),
        sa.Column("aggregate_refid", sa.String(64), primary_key=True),
        sa.Column("order_id", sa.String(64), nullable=False),
        sa.Column("observed_at", TZDateTime(), nullable=False),
        sa.Column("proof_json", sa.Text(), nullable=False),
        sa.CheckConstraint(
            "length(proof_json) BETWEEN 1 AND 65536",
            name="ck_kraken_spot_trade_group_proof_size",
        ),
    )


def downgrade() -> None:
    """Remove only the added proof links."""
    op.drop_table(_TABLE)
