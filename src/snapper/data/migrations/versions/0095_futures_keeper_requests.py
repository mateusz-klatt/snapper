"""Add durable manual request queue for the futures target keeper. Revises 0093.

The table is new and unused by existing code paths. Downgrade refuses while any
row exists, because stored requests record who asked for a live or rehearsal
manual futures action and whether an in-flight or unknown attempt still owns
the account slot.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from snapper.core.futures_keeper_requests import MAX_REFUSAL_CODE_LENGTH
from snapper.core.futures_keeper_requests import MAX_REQUEST_KEY_LENGTH
from snapper.data.futures_keeper_request_schema import ACTIVE_CLOSE_WHERE_SQL
from snapper.data.futures_keeper_request_schema import ACTIVE_OPEN_WHERE_SQL
from snapper.data.futures_keeper_request_schema import FUTURES_KEEPER_REQUESTS_TABLE
from snapper.data.futures_keeper_request_schema import OPEN_FIRST_SENT_WHERE_SQL
from snapper.data.futures_keeper_request_schema import futures_keeper_request_checks

revision: str = "0095"
down_revision: str | None = "0093"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = FUTURES_KEEPER_REQUESTS_TABLE
_UUID = sa.String(36).with_variant(sa.Uuid(as_uuid=False), "postgresql")
_TIMESTAMP = sa.DateTime(timezone=True)
_AMOUNT = sa.String(length=80)


def upgrade() -> None:
    """Create the empty durable manual futures keeper request table and indexes."""
    op.create_table(
        _TABLE,
        sa.Column("public_id", _UUID, primary_key=True),
        sa.Column(
            "parent_open_public_id",
            _UUID,
            sa.ForeignKey(
                f"{_TABLE}.public_id",
                name=f"fk_{_TABLE}_parent_open",
            ),
            nullable=True,
        ),
        sa.Column("wallet_public_id", _UUID, nullable=False),
        sa.Column("native_account_id", _UUID, nullable=False),
        sa.Column("environment", sa.String(length=16), nullable=False),
        sa.Column("credential_public_id", _UUID, nullable=False),
        sa.Column("credential_timestamp", _TIMESTAMP, nullable=False),
        sa.Column("identity_proof_public_id", _UUID, nullable=False),
        sa.Column("identity_proof_digest", sa.String(length=64), nullable=False),
        sa.Column("requested_by_user_public_id", _UUID, nullable=False),
        sa.Column("mode", sa.String(length=8), nullable=False),
        sa.Column("instrument", sa.String(length=64), nullable=False),
        sa.Column("action", sa.String(length=8), nullable=False),
        sa.Column("idempotency_key", sa.String(length=MAX_REQUEST_KEY_LENGTH), nullable=False),
        sa.Column("side", sa.String(length=4), nullable=True),
        sa.Column("size", _AMOUNT, nullable=True),
        sa.Column("reference_price", _AMOUNT, nullable=True),
        sa.Column("reference_price_at", _TIMESTAMP, nullable=True),
        sa.Column("trading_day", sa.Date(), nullable=True),
        sa.Column("round_number", sa.Integer(), nullable=True),
        sa.Column("first_sent_client_order_id", _UUID, nullable=True),
        sa.Column("status", sa.String(length=24), nullable=False),
        sa.Column("refusal_code", sa.String(length=MAX_REFUSAL_CODE_LENGTH), nullable=True),
        sa.Column("created_at", _TIMESTAMP, nullable=False),
        sa.Column("expires_at", _TIMESTAMP, nullable=True),
        sa.Column("claimed_at", _TIMESTAMP, nullable=True),
        sa.Column("opened_at", _TIMESTAMP, nullable=True),
        sa.Column("resolved_at", _TIMESTAMP, nullable=True),
        *futures_keeper_request_checks(),
        if_not_exists=True,
    )
    op.create_index(
        f"uq_{_TABLE}_idempotency",
        _TABLE,
        ["requested_by_user_public_id", "idempotency_key"],
        unique=True,
        if_not_exists=True,
    )
    op.create_index(
        f"uq_{_TABLE}_active_open",
        _TABLE,
        ["native_account_id", "environment", "mode"],
        unique=True,
        postgresql_where=sa.text(ACTIVE_OPEN_WHERE_SQL),
        sqlite_where=sa.text(ACTIVE_OPEN_WHERE_SQL),
        if_not_exists=True,
    )
    op.create_index(
        f"uq_{_TABLE}_active_close",
        _TABLE,
        ["parent_open_public_id"],
        unique=True,
        postgresql_where=sa.text(ACTIVE_CLOSE_WHERE_SQL),
        sqlite_where=sa.text(ACTIVE_CLOSE_WHERE_SQL),
        if_not_exists=True,
    )
    op.create_index(
        f"uq_{_TABLE}_open_first_sent",
        _TABLE,
        ["first_sent_client_order_id"],
        unique=True,
        postgresql_where=sa.text(OPEN_FIRST_SENT_WHERE_SQL),
        sqlite_where=sa.text(OPEN_FIRST_SENT_WHERE_SQL),
        if_not_exists=True,
    )
    op.create_index(
        f"ix_{_TABLE}_account_status",
        _TABLE,
        ["native_account_id", "environment", "mode", "status"],
        unique=False,
        if_not_exists=True,
    )
    op.create_index(
        f"ix_{_TABLE}_wallet_status",
        _TABLE,
        ["wallet_public_id", "mode", "status"],
        unique=False,
        if_not_exists=True,
    )
    op.create_index(
        f"ix_{_TABLE}_parent_status",
        _TABLE,
        ["parent_open_public_id", "status"],
        unique=False,
        if_not_exists=True,
    )


def downgrade() -> None:
    """Drop the table, but only while it holds no requests.

    Raises:
        RuntimeError: Any manual keeper request has been recorded or isolation is unsafe.
    """
    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        if bind.get_isolation_level() != "READ COMMITTED":
            raise RuntimeError("Futures keeper requests downgrade requires READ COMMITTED")
        bind.execute(sa.text(f"LOCK TABLE {_TABLE} IN ACCESS EXCLUSIVE MODE"))
    else:
        bind.exec_driver_sql(f"UPDATE {_TABLE} SET public_id = public_id WHERE 0")
        if getattr(bind.connection.driver_connection, "in_transaction", None) is not True:
            raise RuntimeError("Futures keeper requests downgrade requires a write transaction")
    requests = sa.table(_TABLE, sa.column("public_id"))
    if bind.scalar(sa.select(requests.c.public_id).limit(1)) is not None:
        raise RuntimeError(f"Cannot downgrade while {_TABLE} has rows")
    op.drop_table(_TABLE)
