"""Store immutable Kraken Spot consolidated trade evidence.

Revises 0102.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from snapper.data.kraken_spot_trade_group_triggers import KRAKEN_SPOT_TRADE_GROUP_EVIDENCE_TABLE
from snapper.data.kraken_spot_trade_group_triggers import install_kraken_spot_trade_group_triggers
from snapper.data.models import TZDateTime
from snapper.data.models import UUIDColumn

revision: str = "0103"
down_revision: str | None = "0102"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = KRAKEN_SPOT_TRADE_GROUP_EVIDENCE_TABLE


def _supported_bind() -> sa.Connection:
    """Get the migration connection for a dialect with physical evidence guards."""
    bind = op.get_bind()
    if bind.dialect.name not in ("sqlite", "postgresql"):
        raise NotImplementedError("Kraken Spot trade group evidence requires SQLite or PostgreSQL")
    return bind


def _begin_sqlite_transaction(bind: sa.Connection) -> None:
    """Keep the table, its evidence guards and the Alembic revision change atomic."""
    driver = bind.connection.driver_connection
    if getattr(driver, "autocommit", None) is True:
        raise RuntimeError("Kraken Spot evidence migration requires caller-controlled transactions")
    if getattr(driver, "in_transaction", None) is False:
        bind.exec_driver_sql("BEGIN IMMEDIATE")
    if getattr(driver, "in_transaction", None) is not True:
        raise RuntimeError("Kraken Spot evidence migration requires a physical SQLite transaction")


def upgrade() -> None:
    """Add scoped evidence without changing stored executions or ledger postings."""
    bind = _supported_bind()
    sqlite = bind.dialect.name == "sqlite"
    if sqlite and not op.get_context().as_sql:
        _begin_sqlite_transaction(bind)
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
    install_kraken_spot_trade_group_triggers(bind)


def _fence_downgrade(bind: sa.Connection) -> None:
    """Exclude writers and read the newest state after acquiring the write fence."""
    if bind.dialect.name == "postgresql":
        if bind.get_isolation_level() != "READ COMMITTED":
            raise RuntimeError("Kraken Spot evidence downgrade requires READ COMMITTED")
        bind.execute(sa.text(f"LOCK TABLE {_TABLE} IN ACCESS EXCLUSIVE MODE"))
    else:
        _begin_sqlite_transaction(bind)
        bind.exec_driver_sql(f"UPDATE {_TABLE} SET order_id = order_id WHERE 0")


def downgrade() -> None:
    """Remove only an empty proof table under the same caller-controlled write fence.

    Raises:
        RuntimeError: When the migration cannot inspect the evidence or proof rows exist.
    """
    if op.get_context().as_sql:
        raise RuntimeError("Kraken Spot evidence downgrade must inspect the database for proof")
    bind = _supported_bind()
    _fence_downgrade(bind)
    if bind.scalar(sa.text(f"SELECT 1 FROM {_TABLE} LIMIT 1")) is not None:
        raise RuntimeError("Cannot downgrade while recorded Kraken Spot trade group proof exists")
    op.drop_table(_TABLE)
