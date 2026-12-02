"""Add the one-shot round-trip journal.

One row per strategy name records the buy, the exit, and the terminal
outcome. A filled buy stores the execution identity, the checkpoint
watermark, and the proven long. Success requires both command ids and
that buy proof. Downgrade refuses while any row exists, because dropping
the table would make a used strategy name look unstarted after the table
is created again. Revises 0076.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from snapper.data.models import CK_ONESHOT_ROUNDTRIP_AMOUNTS
from snapper.data.models import CK_ONESHOT_ROUNDTRIP_BUY_PROOF
from snapper.data.models import CK_ONESHOT_ROUNDTRIP_EXIT_DEADLINE
from snapper.data.models import CK_ONESHOT_ROUNDTRIP_OUTCOME
from snapper.data.models import CK_ONESHOT_ROUNDTRIP_PHASE
from snapper.data.models import CK_ONESHOT_ROUNDTRIP_SELL_COMMAND
from snapper.data.models import CK_ONESHOT_ROUNDTRIP_SELL_SIGNAL
from snapper.data.models import CK_ONESHOT_ROUNDTRIP_SUCCESS_COMMANDS
from snapper.data.models import TZDateTime
from snapper.data.models import UUIDColumn

revision: str = "0077"
down_revision: str | None = "0076"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "oneshot_roundtrip_journal"


def upgrade() -> None:
    """Create the one-shot round-trip journal."""
    op.create_table(
        _TABLE,
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("strategy_name", sa.String(length=64), nullable=False),
        sa.Column("phase", sa.String(length=16), nullable=False),
        sa.Column("outcome", sa.String(length=16), nullable=True),
        sa.Column("incident_reason", sa.String(length=256), nullable=True),
        sa.Column("exchange", sa.String(length=32), nullable=False),
        sa.Column("instrument", sa.String(length=64), nullable=False),
        sa.Column("wallet_public_id", UUIDColumn(), nullable=False),
        sa.Column("operator_public_id", UUIDColumn(), nullable=False),
        sa.Column("quantity_text", sa.String(length=64), nullable=False),
        sa.Column("max_order_base_qty_text", sa.String(length=64), nullable=False),
        sa.Column("buy_signal_public_id", UUIDColumn(), nullable=False),
        sa.Column("buy_deadline", TZDateTime(), nullable=False),
        sa.Column("buy_limit_price", sa.Float(), nullable=True),
        sa.Column("buy_price_source_at", TZDateTime(), nullable=True),
        sa.Column("buy_command_public_id", UUIDColumn(), nullable=True),
        sa.Column("buy_execution_public_id", sa.String(length=512), nullable=True),
        sa.Column("buy_checkpoint_watermark", sa.Integer(), nullable=True),
        sa.Column("sell_signal_public_id", UUIDColumn(), nullable=True),
        sa.Column("exit_deadline", TZDateTime(), nullable=True),
        sa.Column("sell_command_public_id", UUIDColumn(), nullable=True),
        sa.Column("credential_public_id", UUIDColumn(), nullable=False),
        sa.Column("credential_timestamp", TZDateTime(), nullable=False),
        sa.Column("proven_long_text", sa.String(length=64), nullable=True),
        sa.Column("created_at", TZDateTime(), nullable=False),
        sa.Column("updated_at", TZDateTime(), nullable=False),
        sa.UniqueConstraint("strategy_name", name="uq_oneshot_roundtrip_strategy_name"),
        sa.CheckConstraint(CK_ONESHOT_ROUNDTRIP_PHASE, name="ck_oneshot_roundtrip_phase"),
        sa.CheckConstraint(CK_ONESHOT_ROUNDTRIP_OUTCOME, name="ck_oneshot_roundtrip_outcome"),
        sa.CheckConstraint(
            CK_ONESHOT_ROUNDTRIP_SELL_SIGNAL, name="ck_oneshot_roundtrip_sell_signal"
        ),
        sa.CheckConstraint(
            CK_ONESHOT_ROUNDTRIP_EXIT_DEADLINE, name="ck_oneshot_roundtrip_exit_deadline"
        ),
        sa.CheckConstraint(CK_ONESHOT_ROUNDTRIP_BUY_PROOF, name="ck_oneshot_roundtrip_buy_proof"),
        sa.CheckConstraint(
            CK_ONESHOT_ROUNDTRIP_SELL_COMMAND, name="ck_oneshot_roundtrip_sell_command"
        ),
        sa.CheckConstraint(
            CK_ONESHOT_ROUNDTRIP_SUCCESS_COMMANDS, name="ck_oneshot_roundtrip_success_commands"
        ),
        sa.CheckConstraint(CK_ONESHOT_ROUNDTRIP_AMOUNTS, name="ck_oneshot_roundtrip_amounts"),
    )


def _lock_journal_downgrade() -> None:
    """Reserve writes before counting rows without committing the caller transaction.

    PostgreSQL takes an access-exclusive lock. SQLite starts ``BEGIN IMMEDIATE``
    when the caller has not already opened a transaction, and otherwise issues
    a no-op write so the existing transaction keeps the write lock through the
    drop.

    Raises:
        RuntimeError: The connection is not in the isolation this downgrade can hold.
        NotImplementedError: The database is neither PostgreSQL nor SQLite.
    """
    connection = op.get_bind()
    dialect = connection.dialect.name
    if dialect == "postgresql":
        if connection.get_isolation_level() != "READ COMMITTED":
            raise RuntimeError("oneshot journal downgrade requires READ COMMITTED isolation")
        connection.execute(sa.text(f"LOCK TABLE {_TABLE} IN ACCESS EXCLUSIVE MODE"))
        return
    if dialect != "sqlite":
        raise NotImplementedError("oneshot journal downgrade supports only SQLite and PostgreSQL")
    driver = connection.connection.driver_connection
    if getattr(driver, "autocommit", None) is True:
        raise RuntimeError(
            "oneshot journal downgrade requires caller-controlled transaction completion"
        )
    active = getattr(driver, "in_transaction", None)
    if not isinstance(active, bool):
        raise RuntimeError("oneshot journal downgrade requires the SQLite driver transaction state")
    if active:
        connection.exec_driver_sql(f"UPDATE {_TABLE} SET id = id WHERE 0")
    else:
        connection.exec_driver_sql("BEGIN IMMEDIATE")
    if getattr(driver, "in_transaction", None) is not True:
        raise RuntimeError("oneshot journal downgrade did not retain its SQLite write transaction")


def downgrade() -> None:
    """Refuse to drop the journal while any claim exists.

    Dropping a populated table erases the claim. A later upgrade would
    then treat that strategy name as unstarted. Remove the rows explicitly
    before downgrading an empty table. The write lock is held from the count
    through the drop.

    Raises:
        RuntimeError: The journal still holds one or more rows, or the
            connection cannot hold the write lock.
    """
    _lock_journal_downgrade()
    count = op.get_bind().execute(sa.text(f"SELECT COUNT(*) FROM {_TABLE}")).scalar()
    if count:
        raise RuntimeError(
            "oneshot round-trip journal downgrade refused: "
            f"{int(count)} row(s) exist; dropping the table would make a used "
            "strategy name look unstarted"
        )
    op.drop_table(_TABLE)
