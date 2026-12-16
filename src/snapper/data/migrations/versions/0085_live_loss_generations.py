"""Scope live loss outage steps to their budget and bind Earn credits to a reference. Revises 0084.

``live_loss_outages`` gains ``budget_id``, the sample that started the budget,
in its primary key. A re-anchor on the outage's own sample then starts with no
consumed step. Existing rows take the sample of their wallet's newest open
anchor, so an upgrade neither repeats a page nor a latch of the budget in
force.

``live_loss_funding`` gains ``reference_sample_id``, the last valid sample
before an entry was detected. Only that sample may later prove an Earn credit
internal, whatever the host clock did since.

Both tables are rebuilt or altered under the same lock order as 0084:
anchors first. The downgrade drops both columns and keeps one row per outage
sample and step.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0085"
down_revision: str | None = "0084"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_ANCHORS = "live_loss_anchors"
_FUNDING = "live_loss_funding"
_OUTAGES = "live_loss_outages"
_STAGING = "live_loss_outages_0085"
_UUID = sa.String(36).with_variant(sa.Uuid(as_uuid=False), "postgresql")
_TIMESTAMP = sa.DateTime(timezone=True)
_KNOWN_TO_ACTIVE = {
    "postgresql": "known_to = '9999-12-31T23:59:59+00:00'",
    "sqlite": "known_to = '9999-12-31 23:59:59.000000'",
}

_LOCKS = {
    "postgresql": tuple(
        f"LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE" for table in (_ANCHORS, _FUNDING, _OUTAGES)
    ),
    "sqlite": (f"UPDATE {_ANCHORS} SET wallet_id = wallet_id WHERE 0 = 1",),
}
_KEY_RENAMES = {
    "postgresql": (f"ALTER INDEX {_STAGING}_pkey RENAME TO {_OUTAGES}_pkey",),
    "sqlite": (),
}


def upgrade() -> None:
    """Add both columns, rebuilding the outage table around its new primary key."""
    _lock()
    columns = {item["name"] for item in sa.inspect(op.get_bind()).get_columns(_FUNDING)}
    if "reference_sample_id" not in columns:
        with op.batch_alter_table(_FUNDING) as batch:
            batch.add_column(sa.Column("reference_sample_id", _UUID, nullable=True))
    outage_columns = {item["name"] for item in sa.inspect(op.get_bind()).get_columns(_OUTAGES)}
    if "budget_id" in outage_columns:
        return
    _outage_table(_STAGING, scoped=True)
    active = _KNOWN_TO_ACTIVE[op.get_bind().dialect.name]
    budget = (
        f"COALESCE((SELECT CAST(a.sample_id AS VARCHAR(36)) FROM {_ANCHORS} a "
        f"WHERE a.wallet_id = o.wallet_id AND a.{active} ORDER BY a.id DESC LIMIT 1), '')"
    )
    op.execute(
        f"INSERT INTO {_STAGING} (sample_id, budget_id, step, wallet_id, recorded_at) "
        f"SELECT o.sample_id, {budget}, o.step, o.wallet_id, o.recorded_at FROM {_OUTAGES} o"
    )
    _replace_outages()


def downgrade() -> None:
    """Drop both columns and collapse outage steps that only the budget told apart."""
    _lock()
    _outage_table(_STAGING, scoped=False)
    op.execute(
        f"INSERT INTO {_STAGING} (sample_id, step, wallet_id, recorded_at) "
        f"SELECT sample_id, step, MIN(wallet_id), MIN(recorded_at) FROM {_OUTAGES} "
        "GROUP BY sample_id, step"
    )
    _replace_outages()
    with op.batch_alter_table(_FUNDING) as batch:
        batch.drop_column("reference_sample_id")


def _lock() -> None:
    """Lock the loss tables, anchors first, like every writer does."""
    for statement in _LOCKS[op.get_bind().dialect.name]:
        op.execute(statement)


def _replace_outages() -> None:
    """Swap the staged outage table in and give its key the original name."""
    op.drop_table(_OUTAGES)
    op.rename_table(_STAGING, _OUTAGES)
    for statement in _KEY_RENAMES[op.get_bind().dialect.name]:
        op.execute(statement)


def _outage_table(name: str, *, scoped: bool) -> None:
    """Create the outage table, with or without the budget in its key."""
    budget = [sa.Column("budget_id", sa.String(length=36), primary_key=True)] if scoped else []
    op.create_table(
        name,
        sa.Column("sample_id", _UUID, primary_key=True),
        *budget,
        sa.Column("step", sa.String(length=16), primary_key=True),
        sa.Column("wallet_id", sa.String(length=36), nullable=False),
        sa.Column("recorded_at", _TIMESTAMP, nullable=False),
        sa.CheckConstraint("step IN ('blind', 'latched')", name="ck_live_loss_outages_step"),
    )
