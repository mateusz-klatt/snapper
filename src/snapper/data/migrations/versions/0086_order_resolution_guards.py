"""Install durable order-resolution guards and the persisted consumer fill dedupe."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0086"
down_revision: str | None = "0085"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLES = ("order_resolution_facts", "order_resolution_guards", "order_booked_fills")


def upgrade() -> None:
    """Create the guard, fact and booked-fill tables. Every table is new and empty."""
    op.create_table(
        "order_resolution_guards",
        sa.Column("wallet_public_id", sa.String(36), primary_key=True),
        sa.Column("exchange", sa.String(32), primary_key=True),
        sa.Column("client_order_id", sa.String(64), primary_key=True),
        sa.Column("generation", sa.Integer(), primary_key=True),
        sa.Column("instrument", sa.String(64), nullable=False),
        sa.Column("side", sa.String(4), nullable=False),
        sa.Column("quantity", sa.Float(), nullable=False),
        sa.Column("opened_at", sa.DateTime(timezone=True), nullable=False),
        if_not_exists=True,
    )
    op.create_index(
        "ix_order_resolution_guards_scope",
        "order_resolution_guards",
        ["wallet_public_id", "exchange", "instrument"],
        if_not_exists=True,
    )
    op.create_table(
        "order_resolution_facts",
        sa.Column("wallet_public_id", sa.String(36), primary_key=True),
        sa.Column("exchange", sa.String(32), primary_key=True),
        sa.Column("client_order_id", sa.String(64), primary_key=True),
        sa.Column("generation", sa.Integer(), primary_key=True),
        sa.Column("fact", sa.String(16), primary_key=True),
        sa.Column("recorded_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("kind", sa.String(32), nullable=False),
        sa.Column("actor", sa.String(128), nullable=False),
        sa.Column("reason", sa.String(512), nullable=False),
        sa.Column("detail", sa.JSON(), nullable=True),
        sa.ForeignKeyConstraint(
            ["wallet_public_id", "exchange", "client_order_id", "generation"],
            [
                "order_resolution_guards.wallet_public_id",
                "order_resolution_guards.exchange",
                "order_resolution_guards.client_order_id",
                "order_resolution_guards.generation",
            ],
        ),
        if_not_exists=True,
    )
    op.create_table(
        "order_booked_fills",
        sa.Column("id", sa.BigInteger().with_variant(sa.Integer(), "sqlite"), primary_key=True),
        sa.Column("wallet_public_id", sa.String(36), nullable=False),
        sa.Column("exchange", sa.String(32), nullable=False),
        sa.Column("client_order_id", sa.String(64), nullable=False),
        sa.Column("exec_key", sa.String(192), nullable=False),
        sa.Column("quantity", sa.Float(), nullable=False),
        sa.Column("shard_key", sa.String(256), nullable=False),
        sa.Column("booked_at", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint(
            "wallet_public_id",
            "exchange",
            "client_order_id",
            "exec_key",
            name="uq_order_booked_fills_order_exec",
        ),
        if_not_exists=True,
    )


def downgrade() -> None:
    """Drop the tables only while they are empty, and refuse to discard any evidence.

    An open guard still protects a wallet, a released one carries its audit,
    and a booked fill is the only restart-proof dedupe of its execution.
    """
    bind = op.get_bind()
    for name in _TABLES:
        evidence = sa.table(name, sa.column("client_order_id"))
        if bind.scalar(sa.select(evidence.c.client_order_id).limit(1)) is not None:
            raise RuntimeError(f"Cannot downgrade while {name} has rows")
    op.drop_table("order_booked_fills")
    op.drop_table("order_resolution_facts")
    op.drop_index("ix_order_resolution_guards_scope", table_name="order_resolution_guards")
    op.drop_table("order_resolution_guards")
