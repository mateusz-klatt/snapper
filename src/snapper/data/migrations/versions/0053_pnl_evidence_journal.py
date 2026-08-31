"""Create the P&L evidence journal, epoch, and seal tables plus triggers.

The generation seal of the P&L snapshotter (candidate-7 review round)
needs three pieces of durable infrastructure: an append-only journal of
EVERY mutation of every evidence table, a single transactional epoch row
each evidence writer locks and bumps in its own transaction (the row lock
serializes writers against the seal's clear transaction and removes the
serial-commit-order hole), and a per-scope seal cursor
``{sealed_epoch, sealed_through}`` advanced atomically only after a fully
applied and revalidated pass.

The journal triggers are installed from
:mod:`snapper.data.pnl_evidence_journal_triggers`, the SAME module the
``create_all`` metadata hook in :mod:`snapper.data.models` calls, so the
emitted DDL is byte-identical between migration-built production
databases and ``create_all``-built test fixtures. That module also
installs the append-only reject walls: the journal refuses ``UPDATE`` and
``DELETE``, and the epoch singleton can be neither deleted nor rewound,
so sealed evidence history cannot be silently rewritten by any code path
or ad-hoc statement. On the PostgreSQL daily-partitioned ``candles``
parent the row trigger is created on the PARENT and cloned by PostgreSQL
onto every existing and future partition.
``portfolio_pnl_points`` is deliberately NOT journaled (the snapshotter's
own output; journaling it would flip every scope's own seal on its own
writes — see the trigger module docstring).

The registry covers eighteen source tables: the fourteen valuation
inputs plus the four TOPOLOGY sources whose mutations change which
venues a scope expects (``wallet_credentials``, ``wallets``,
``wallet_operator_scope_grants``, and ``settings`` filtered at the
trigger to the single mint-pin key). ``pnl_scope_seals.scope_key`` holds
the 64-character SHA-256 digest of the scope tuple, which is why
``String(64)`` is exact rather than merely generous.

Offline ``--sql`` rendering is refused: the install helper branches on
the live bind's dialect. Revises 0052.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from snapper.data.models import TZDateTime
from snapper.data.pnl_evidence_journal_triggers import drop_pnl_evidence_journal_triggers
from snapper.data.pnl_evidence_journal_triggers import install_pnl_evidence_journal_triggers

revision: str = "0053"
down_revision: str | None = "0052"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _require_online_bind() -> None:
    """Refuse offline ``--sql`` rendering before touching the schema.

    The trigger installer executes dialect-specific DDL against a live
    bind; offline rendering has neither. Mirrors the 0030 online guard.
    """
    if op.get_context().as_sql:
        raise RuntimeError(
            "migration 0053 requires an online connection: it installs "
            "dialect-specific trigger DDL through a live bind"
        )


def upgrade() -> None:
    """Create the journal infrastructure, seed the epoch, install triggers."""
    _require_online_bind()
    op.create_table(
        "pnl_evidence_epoch",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=False),
        sa.Column("epoch", sa.BigInteger(), nullable=False),
    )
    op.execute(sa.text("INSERT INTO pnl_evidence_epoch (id, epoch) VALUES (1, 0)"))
    op.create_table(
        "pnl_evidence_journal",
        sa.Column(
            "id",
            sa.BigInteger().with_variant(sa.Integer(), "sqlite"),
            primary_key=True,
            autoincrement=True,
        ),
        sa.Column("epoch", sa.BigInteger(), nullable=False),
        sa.Column("source", sa.String(64), nullable=False),
        sa.Column("wallet_scope", sa.String(36), nullable=True),
        sa.Column("dependency_key", sa.String(256), nullable=True),
        sa.Column("data_time", TZDateTime(), nullable=True),
    )
    op.create_index("ix_pnl_evidence_journal_epoch", "pnl_evidence_journal", ["epoch"])
    op.create_index(
        "ix_pnl_evidence_journal_scope_time",
        "pnl_evidence_journal",
        ["wallet_scope", "data_time"],
    )
    op.create_table(
        "pnl_scope_seals",
        sa.Column("scope_key", sa.String(64), primary_key=True),
        sa.Column("sealed_epoch", sa.BigInteger(), nullable=False),
        sa.Column("sealed_through", TZDateTime(), nullable=False),
    )
    install_pnl_evidence_journal_triggers(op.get_bind())


def downgrade() -> None:
    """Drop the triggers first, then the three journal tables."""
    _require_online_bind()
    drop_pnl_evidence_journal_triggers(op.get_bind())
    op.drop_table("pnl_scope_seals")
    op.drop_index("ix_pnl_evidence_journal_scope_time", table_name="pnl_evidence_journal")
    op.drop_index("ix_pnl_evidence_journal_epoch", table_name="pnl_evidence_journal")
    op.drop_table("pnl_evidence_journal")
    op.drop_table("pnl_evidence_epoch")
