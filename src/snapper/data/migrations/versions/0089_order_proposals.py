"""Add the orders that an assistant proposes. Revises 0088.

The table is new. Nothing reads or writes it before a tool for proposals exists. The
downgrade refuses while it has rows, because they say who asked for an order and who decided.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0089"
down_revision: str | None = "0088"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "order_proposals"
_UUID = sa.String(36).with_variant(sa.Uuid(as_uuid=False), "postgresql")
_TIMESTAMP = sa.DateTime(timezone=True)
_CHECKS = {
    "mode": "mode IN ('live', 'paper')",
    "side": "side IN ('buy', 'sell')",
    "status": "status IN ('waiting', 'confirming', 'confirmed', 'rejected', 'withdrawn', "
    "'expired', 'refused')",
    "claimed": "status <> 'confirming' OR claimed_at IS NOT NULL",
    "quantity": "quantity > 0",
    "amounts": "reference_price > 0 AND (price IS NULL OR price > 0) "
    "AND (stop_price IS NULL OR stop_price > 0) AND (leverage IS NULL OR leverage > 0)",
    "type": "order_type IN ('market', 'limit', 'stop', 'stop_limit')",
    "expiry": "expires_at > created_at",
    "decided": "(status IN ('waiting', 'confirming')) = (decided_at IS NULL)",
    "plan": "(status = 'confirmed') = (plan_public_id IS NOT NULL)",
    "refusal": "(status = 'refused') = (refusal_code IS NOT NULL)",
}
_INDEXES = {
    "proposer": ["proposed_by_user_public_id", "client_id", "status"],
    "owner": ["owner_user_public_id", "status"],
    "key": ["proposed_by_user_public_id", "client_id", "idempotency_key"],
}


def upgrade() -> None:
    """Create the empty table with its indexes."""
    op.create_table(
        _TABLE,
        sa.Column("public_id", _UUID, primary_key=True),
        sa.Column("proposed_by_user_public_id", _UUID, nullable=False),
        sa.Column("client_id", sa.String(length=255), nullable=False),
        sa.Column("idempotency_key", sa.String(length=128), nullable=False),
        sa.Column("owner_user_public_id", _UUID, nullable=False),
        sa.Column("wallet_public_id", _UUID, nullable=False),
        sa.Column("exchange", sa.String(length=32), nullable=False),
        sa.Column("instrument", sa.String(length=64), nullable=False),
        sa.Column("instrument_public_id", _UUID, nullable=False),
        sa.Column("mode", sa.String(length=8), nullable=False),
        sa.Column("side", sa.String(length=4), nullable=False),
        sa.Column("order_type", sa.String(length=16), nullable=False),
        sa.Column("quantity", sa.Double(), nullable=False),
        sa.Column("price", sa.Double(), nullable=True),
        sa.Column("stop_price", sa.Double(), nullable=True),
        sa.Column("leverage", sa.Integer(), nullable=True),
        sa.Column("reduce_only", sa.Boolean(), nullable=False),
        sa.Column("post_only", sa.Boolean(), nullable=False),
        sa.Column("reason", sa.String(length=500), nullable=False),
        sa.Column("reference_price", sa.Double(), nullable=False),
        sa.Column("reference_price_at", _TIMESTAMP, nullable=False),
        sa.Column("replaces_public_id", _UUID, nullable=True),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column("created_at", _TIMESTAMP, nullable=False),
        sa.Column("expires_at", _TIMESTAMP, nullable=False),
        sa.Column("claimed_at", _TIMESTAMP, nullable=True),
        sa.Column("decided_at", _TIMESTAMP, nullable=True),
        sa.Column("decided_by_user_public_id", _UUID, nullable=True),
        sa.Column("refusal_code", sa.String(length=64), nullable=True),
        sa.Column("plan_public_id", _UUID, nullable=True),
        *(sa.CheckConstraint(rule, name=f"ck_{_TABLE}_{name}") for name, rule in _CHECKS.items()),
        if_not_exists=True,
    )
    for name, columns in _INDEXES.items():
        op.create_index(
            f"ix_{_TABLE}_{name}", _TABLE, columns, unique=name == "key", if_not_exists=True
        )


def downgrade() -> None:
    """Drop the table, but only while it is empty.

    Raises:
        RuntimeError: Somebody has proposed an order.
    """
    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        bind.execute(sa.text(f"LOCK TABLE {_TABLE} IN ACCESS EXCLUSIVE MODE"))
    proposals = sa.table(_TABLE, sa.column("public_id"))
    if bind.scalar(sa.select(proposals.c.public_id).limit(1)) is not None:
        raise RuntimeError(f"Cannot downgrade while {_TABLE} has rows")
    op.drop_table(_TABLE)
