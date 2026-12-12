"""Install the durable Kraken wallet admission ledger and its default policy."""

from collections.abc import Sequence
from datetime import UTC
from datetime import datetime
from uuid import uuid7

import sqlalchemy as sa
from alembic import op

revision: str = "0081"
down_revision: str | None = "0080"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_POLICY = {
    "live_wallet_max_exposure_eur": ("100", "Maximum gross EUR exposure per live Kraken wallet."),
    "live_wallet_settlement_delay_seconds": (
        "60",
        "Seconds after a Kraken order report before an account snapshot can confirm it.",
    ),
}
_LOCK_ORDER = (
    "live_wallet_reservations",
    "live_wallet_reservation_facts",
    "live_wallet_observations",
)


def upgrade() -> None:
    """Create the ledger and seed each policy setting the operator has not set."""
    op.create_table(
        "live_wallet_reservations",
        sa.Column("wallet_id", sa.String(36), primary_key=True),
        sa.Column("client_id", sa.String(64), primary_key=True),
        sa.Column("intent", sa.JSON(), nullable=False),
        sa.Column("upper_eur", sa.String(128), nullable=False),
        if_not_exists=True,
    )
    op.create_table(
        "live_wallet_reservation_facts",
        sa.Column("wallet_id", sa.String(36), primary_key=True),
        sa.Column("client_id", sa.String(64), primary_key=True),
        sa.Column("fact", sa.String(16), primary_key=True),
        sa.Column("recorded_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("detail", sa.JSON(), nullable=True),
        sa.ForeignKeyConstraint(
            ["wallet_id", "client_id"],
            ["live_wallet_reservations.wallet_id", "live_wallet_reservations.client_id"],
        ),
        if_not_exists=True,
    )
    op.create_table(
        "live_wallet_observations",
        sa.Column("id", sa.BigInteger().with_variant(sa.Integer(), "sqlite"), primary_key=True),
        sa.Column("wallet_id", sa.String(36), nullable=False),
        sa.Column("observed_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("account_id", sa.String(32), nullable=True),
        sa.Column("evidence", sa.JSON(), nullable=True),
        sa.Column("spent", sa.Boolean(), nullable=False),
        if_not_exists=True,
    )
    op.create_index(
        "ix_live_wallet_observations_wallet_id",
        "live_wallet_observations",
        ["wallet_id", "id"],
        if_not_exists=True,
    )
    op.create_index(
        "ix_live_wallet_observations_account_id",
        "live_wallet_observations",
        ["account_id", "wallet_id"],
        if_not_exists=True,
    )
    _seed_policy()


def _seed_policy() -> None:
    """Use a migration-local settings table shape and retain existing values."""
    uuid_type = sa.String(36).with_variant(sa.Uuid(as_uuid=False), "postgresql")
    settings = sa.table(
        "settings",
        sa.column("key"),
        sa.column("value"),
        sa.column("category"),
        sa.column("description"),
        sa.column("is_encrypted"),
        sa.column("public_id", uuid_type),
        sa.column("session_id", uuid_type),
        sa.column("sequence_id"),
        sa.column("timestamp", sa.DateTime(timezone=True)),
        sa.column("known_to", sa.DateTime(timezone=True)),
    )
    bind = op.get_bind()
    present = set(bind.scalars(sa.select(settings.c.key).where(settings.c.key.in_(_POLICY))))
    session_id, now = str(uuid7()), datetime.now(UTC)
    rows = [
        {
            "key": key,
            "value": value,
            "category": "risk",
            "description": description,
            "is_encrypted": False,
            "public_id": str(uuid7()),
            "session_id": session_id,
            "sequence_id": sequence_id,
            "timestamp": now,
            "known_to": datetime(9999, 12, 31, 23, 59, 59, tzinfo=UTC),
        }
        for sequence_id, (key, (value, description)) in enumerate(_POLICY.items(), start=1)
        if key not in present
    ]
    if rows:
        bind.execute(sa.insert(settings), rows)


def downgrade() -> None:
    """Remove empty admission storage and refuse to discard any evidence.

    A wallet that only observed its account still proves which wallet owns it,
    so a row in any of the three tables refuses the downgrade.


    On PostgreSQL the reservation table is locked first, on its own. Every
    submit reads that table before the other two, so a submit either finished
    with all three or waits without holding the ones this migration needs next.
    """
    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        for table in _LOCK_ORDER:
            bind.execute(sa.text(f"LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"))
    else:
        bind.execute(
            sa.text("UPDATE live_wallet_reservations SET wallet_id = wallet_id WHERE 0 = 1")
        )
    for name in _LOCK_ORDER:
        evidence = sa.table(name, sa.column("wallet_id"))
        if bind.scalar(sa.select(evidence.c.wallet_id).limit(1)) is not None:
            raise RuntimeError(f"Cannot downgrade while {name} has rows")
    op.drop_index("ix_live_wallet_observations_account_id", table_name="live_wallet_observations")
    op.drop_index("ix_live_wallet_observations_wallet_id", table_name="live_wallet_observations")
    op.drop_table("live_wallet_observations")
    op.drop_table("live_wallet_reservation_facts")
    op.drop_table("live_wallet_reservations")
