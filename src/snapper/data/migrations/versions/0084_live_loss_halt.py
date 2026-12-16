"""Add the live loss halt: anchors, equity samples, funding and outages. Revises 0083.

The upgrade seeds the loss limit and no anchor. Until an admin seals one,
admission refuses every live Kraken order that adds exposure. The downgrade
refuses while any anchor exists, because the older release would trade without
the loss halt and the anchor could not be rebuilt.
"""

from collections.abc import Sequence
from datetime import UTC
from datetime import datetime
from uuid import uuid7

import sqlalchemy as sa
from alembic import op

revision: str = "0084"
down_revision: str | None = "0083"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_ANCHORS = "live_loss_anchors"
_SAMPLES = "live_loss_samples"
_FUNDING = "live_loss_funding"
_OUTAGES = "live_loss_outages"
_TABLES = (_ANCHORS, _SAMPLES, _FUNDING, _OUTAGES)
_KNOWN_TO_ACTIVE_PG = "known_to = '9999-12-31T23:59:59+00:00'"
_KNOWN_TO_ACTIVE_SQLITE = "known_to = '9999-12-31 23:59:59.000000'"
_UUID = sa.String(36).with_variant(sa.Uuid(as_uuid=False), "postgresql")
_TIMESTAMP = sa.DateTime(timezone=True)
_AMOUNT = sa.String(length=80)
_LIMIT_KEY = "live_wallet_loss_limit_eur"
_LIMIT_DESCRIPTION = (
    "EUR loss since the sealed anchor that latches the live halt, above 0 and at most 50."
)


def upgrade() -> None:
    """Create the four tables and seed the limit, keeping an existing setting."""
    _create_anchors()
    _create_samples()
    _create_funding()
    op.create_table(
        _OUTAGES,
        sa.Column("sample_id", _UUID, primary_key=True),
        sa.Column("step", sa.String(length=16), primary_key=True),
        sa.Column("wallet_id", sa.String(length=36), nullable=False),
        sa.Column("recorded_at", _TIMESTAMP, nullable=False),
        sa.CheckConstraint("step IN ('blind', 'latched')", name="ck_live_loss_outages_step"),
        if_not_exists=True,
    )
    _seed_limit()


def _temporal_columns() -> list[sa.Column[object]]:
    """Return the standard identity and provenance columns."""
    return [
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("public_id", _UUID, nullable=False),
        sa.Column("session_id", _UUID, nullable=False),
        sa.Column("sequence_id", sa.Integer(), nullable=False),
        sa.Column("timestamp", _TIMESTAMP, nullable=False),
        sa.Column("known_to", _TIMESTAMP, nullable=False),
        sa.Column("wallet_id", sa.String(length=36), nullable=False),
    ]


def _create_anchors() -> None:
    """Create the versioned anchors with one open version per wallet and account."""
    op.create_table(
        _ANCHORS,
        *_temporal_columns(),
        sa.Column("anchor_id", _UUID, nullable=False, unique=True),
        sa.Column("account_id", sa.String(length=32), nullable=False),
        sa.Column("kind", sa.String(length=16), nullable=False),
        sa.Column("equity_eur", _AMOUNT, nullable=False),
        sa.Column("sample_id", _UUID, nullable=False),
        sa.Column("budget_started_at", _TIMESTAMP, nullable=False),
        sa.Column("ledger_through", _TIMESTAMP, nullable=False),
        sa.Column("holdings", sa.JSON(), nullable=False),
        sa.Column("reason", sa.String(length=256), nullable=False),
        sa.Column("actor_kind", sa.String(length=16), nullable=False),
        sa.Column("actor", sa.String(length=128), nullable=False),
        sa.CheckConstraint(
            "kind IN ('seal', 'funding', 're_anchor')", name="ck_live_loss_anchors_kind"
        ),
        if_not_exists=True,
    )
    _active_index("uq_live_loss_anchors_account", _ANCHORS, ["wallet_id", "account_id"])


def _create_samples() -> None:
    """Create the append-only equity samples."""
    op.create_table(
        _SAMPLES,
        *_temporal_columns(),
        sa.Column("account_id", sa.String(length=32), nullable=True),
        sa.Column("requested_at", _TIMESTAMP, nullable=False),
        sa.Column("valid", sa.Boolean(), nullable=False),
        sa.Column("invalid_reason", sa.String(length=64), nullable=True),
        sa.Column("kraken_eur", _AMOUNT, nullable=True),
        sa.Column("own_eur", _AMOUNT, nullable=True),
        sa.Column("equity_eur", _AMOUNT, nullable=True),
        sa.Column("loss_eur", _AMOUNT, nullable=True),
        sa.Column("breach", sa.Boolean(), nullable=False),
        sa.Column("exposure", sa.Boolean(), nullable=False),
        sa.Column("anchor_id", _UUID, nullable=True),
        sa.Column("ledger_through", _TIMESTAMP, nullable=True),
        sa.Column("evidence", sa.JSON(), nullable=True),
        if_not_exists=True,
    )
    for name, columns, unique in (
        ("ix_live_loss_samples_wallet_id", ["wallet_id", "id"], False),
        ("ix_live_loss_samples_valid", ["wallet_id", "account_id", "valid", "id"], False),
        ("ix_live_loss_samples_public_id", ["public_id"], True),
        ("ix_live_loss_samples_timestamp", ["timestamp"], False),
    ):
        op.create_index(name, _SAMPLES, columns, unique=unique, if_not_exists=True)


def _create_funding() -> None:
    """Create the versioned funding entries with one open version per ledger entry."""
    op.create_table(
        _FUNDING,
        *_temporal_columns(),
        sa.Column("account_id", sa.String(length=32), nullable=False),
        sa.Column("ledger_id", sa.String(length=64), nullable=False),
        sa.Column("entry_type", sa.String(length=64), nullable=False),
        sa.Column("subtype", sa.String(length=64), nullable=False),
        sa.Column("asset", sa.String(length=32), nullable=False),
        sa.Column("amount", _AMOUNT, nullable=False),
        sa.Column("fee", _AMOUNT, nullable=False),
        sa.Column("ledger_time", _TIMESTAMP, nullable=False),
        sa.Column("detected_at", _TIMESTAMP, nullable=False),
        sa.Column("detected_eur", _AMOUNT, nullable=True),
        sa.Column("state", sa.String(length=16), nullable=False),
        sa.Column("confirmed_eur", _AMOUNT, nullable=True),
        sa.Column("actor", sa.String(length=128), nullable=True),
        sa.CheckConstraint(
            "state IN ('baseline', 'pending', 'confirmed')", name="ck_live_loss_funding_state"
        ),
        if_not_exists=True,
    )
    _active_index("uq_live_loss_funding_entry", _FUNDING, ["account_id", "ledger_id"])


def _active_index(name: str, table: str, columns: list[str]) -> None:
    """Create a unique index over the open versions of a table."""
    op.create_index(
        name,
        table,
        columns,
        unique=True,
        sqlite_where=sa.text(_KNOWN_TO_ACTIVE_SQLITE),
        postgresql_where=sa.text(_KNOWN_TO_ACTIVE_PG),
        if_not_exists=True,
    )


def _seed_limit() -> None:
    """Seed the 50 EUR limit unless the setting already has a history."""
    settings = sa.table(
        "settings",
        sa.column("key", sa.String),
        sa.column("value", sa.String),
        sa.column("category", sa.String),
        sa.column("description", sa.String),
        sa.column("public_id", _UUID),
        sa.column("is_encrypted", sa.Boolean),
        sa.column("session_id", _UUID),
        sa.column("sequence_id", sa.Integer),
        sa.column("timestamp", _TIMESTAMP),
        sa.column("known_to", _TIMESTAMP),
    )
    bind = op.get_bind()
    known = sa.select(settings.c.key).where(settings.c.key == _LIMIT_KEY).limit(1)
    if bind.scalar(known) is not None:
        return
    bind.execute(
        sa.insert(settings).values(
            key=_LIMIT_KEY,
            value="50",
            category="risk",
            description=_LIMIT_DESCRIPTION,
            public_id=str(uuid7()),
            is_encrypted=False,
            session_id=str(uuid7()),
            sequence_id=1,
            timestamp=datetime.now(UTC),
            known_to=datetime(9999, 12, 31, 23, 59, 59, tzinfo=UTC),
        )
    )


def downgrade() -> None:
    """Drop the tables unless an anchor exists, with writers locked out before the check.

    Raises:
        RuntimeError: When any anchor version exists.
    """
    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        for table in _TABLES:
            bind.execute(sa.text(f"LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"))
    else:
        bind.execute(sa.text(f"UPDATE {_ANCHORS} SET wallet_id = wallet_id WHERE 0 = 1"))
    if bind.scalar(sa.text(f"SELECT id FROM {_ANCHORS} LIMIT 1")) is not None:
        raise RuntimeError("Cannot downgrade while live_loss_anchors holds an anchor")
    for table in reversed(_TABLES):
        op.drop_table(table)
