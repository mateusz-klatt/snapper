"""Add the records of the futures target keeper. Revises 0087.

The table is new and only grows. The downgrade refuses while it has rows, because the older
release would not know that a position may still be open.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0088"
down_revision: str | None = "0087"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "futures_keeper_records"
_UUID = sa.String(36).with_variant(sa.Uuid(as_uuid=False), "postgresql")
_TIMESTAMP = sa.DateTime(timezone=True)
_AMOUNT = sa.String(length=80)
_CHECKS = {
    "mode": "mode IN ('live', 'dry_run')",
    "purpose": "purpose IN ('open', 'close')",
    "side": "side IN ('buy', 'sell')",
    "event": "event IN ('sent', 'accepted', 'expired', 'refused', 'empty', 'finished')"
    " OR event LIKE 'fill:%'",
    "end": "(event = 'sent' AND purpose = 'open') = (ends_at IS NOT NULL)",
    "round": "round_number >= 0",
    "attempt": "attempt >= 1",
}


def upgrade() -> None:
    """Create the empty table."""
    op.create_table(
        _TABLE,
        sa.Column("client_order_id", _UUID, primary_key=True),
        sa.Column("event", sa.String(length=80), primary_key=True),
        sa.Column("wallet_public_id", _UUID, nullable=False),
        sa.Column("mode", sa.String(length=8), nullable=False),
        sa.Column("instrument", sa.String(length=64), nullable=False),
        sa.Column("trading_day", sa.Date(), nullable=False),
        sa.Column("round_number", sa.Integer(), nullable=False),
        sa.Column("purpose", sa.String(length=8), nullable=False),
        sa.Column("attempt", sa.Integer(), nullable=False),
        sa.Column("side", sa.String(length=4), nullable=False),
        sa.Column("size", _AMOUNT, nullable=False),
        sa.Column("price", _AMOUNT, nullable=True),
        sa.Column("fee", _AMOUNT, nullable=True),
        sa.Column("reason", sa.Text(), nullable=False),
        sa.Column("ends_at", _TIMESTAMP, nullable=True),
        sa.Column("happened_at", _TIMESTAMP, nullable=False),
        sa.Column("recorded_at", _TIMESTAMP, nullable=False),
        *(sa.CheckConstraint(rule, name=f"ck_{_TABLE}_{name}") for name, rule in _CHECKS.items()),
        if_not_exists=True,
    )


def downgrade() -> None:
    """Drop the table, but only while it is empty.

    Raises:
        RuntimeError: The keeper has traded.
    """
    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        bind.execute(sa.text(f"LOCK TABLE {_TABLE} IN ACCESS EXCLUSIVE MODE"))
    records = sa.table(_TABLE, sa.column("client_order_id"))
    if bind.scalar(sa.select(records.c.client_order_id).limit(1)) is not None:
        raise RuntimeError(f"Cannot downgrade while {_TABLE} has rows")
    op.drop_table(_TABLE)
