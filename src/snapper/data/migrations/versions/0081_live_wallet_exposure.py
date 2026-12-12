"""Install the durable Kraken wallet admission ledger and its default cap."""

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


def upgrade() -> None:
    """Create the ledger and seed the cap when the operator has no policy."""
    op.create_table(
        "live_wallet_reservations",
        sa.Column("wallet_id", sa.String(36), primary_key=True),
        sa.Column("client_id", sa.String(64), primary_key=True),
        sa.Column("credential_id", sa.String(36), nullable=False),
        sa.Column("credential_at", sa.DateTime(timezone=True), nullable=False),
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
        sa.Column("credential_id", sa.String(36), nullable=False),
        sa.Column("credential_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("evidence", sa.JSON(), nullable=True),
        if_not_exists=True,
    )
    op.create_index(
        "ix_live_wallet_observations_wallet_id",
        "live_wallet_observations",
        ["wallet_id", "id"],
        if_not_exists=True,
    )
    _seed_cap()


def _seed_cap() -> None:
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
    key = "live_wallet_max_exposure_eur"
    if bind.scalar(sa.select(settings.c.key).where(settings.c.key == key).limit(1)) is None:
        _insert_cap(bind, settings, key)


def _insert_cap(bind: sa.Connection, settings: sa.TableClause, key: str) -> None:
    """Insert the default with the same timestamp and UUID representation as settings."""
    bind.execute(
        sa.insert(settings).values(
            key=key,
            value="100",
            category="risk",
            description="Maximum gross EUR exposure per live Kraken wallet.",
            is_encrypted=False,
            public_id=str(uuid7()),
            session_id=str(uuid7()),
            sequence_id=1,
            timestamp=datetime.now(UTC),
            known_to=datetime(9999, 12, 31, 23, 59, 59, tzinfo=UTC),
        )
    )


def downgrade() -> None:
    """Remove empty admission storage and refuse to discard any reservation evidence."""
    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        bind.execute(sa.text("LOCK TABLE live_wallet_reservations IN ACCESS EXCLUSIVE MODE"))
    else:
        bind.execute(
            sa.text("UPDATE live_wallet_reservations SET wallet_id = wallet_id WHERE 0 = 1")
        )
    reservations = sa.table("live_wallet_reservations", sa.column("wallet_id"))
    if bind.scalar(sa.select(reservations.c.wallet_id).limit(1)) is not None:
        raise RuntimeError("Cannot downgrade with durable live wallet reservations")
    op.drop_index("ix_live_wallet_observations_wallet_id", table_name="live_wallet_observations")
    op.drop_table("live_wallet_observations")
    op.drop_table("live_wallet_reservation_facts")
    op.drop_table("live_wallet_reservations")
