"""Store append-only model, subscription and runtime readings from AI agents.

Revises 0100.
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from snapper.data.models import TZDateTime
from snapper.data.models import UUIDColumn

revision: str = "0101"
down_revision: str | None = "0100"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "ai_agent_usage_reports"


def upgrade() -> None:
    """Create the reports table and its observation and answer lookup indexes."""
    op.create_table(
        _TABLE,
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("agent_public_id", UUIDColumn(), nullable=False),
        sa.Column("report_public_id", UUIDColumn(), nullable=False),
        sa.Column("role", sa.String(8), nullable=False),
        sa.Column("observed_at", TZDateTime(), nullable=False),
        sa.Column("answer_public_id", UUIDColumn(), nullable=True),
        sa.Column("report", sa.JSON(), nullable=False),
        sa.UniqueConstraint(
            "agent_public_id", "report_public_id", name="uq_ai_agent_usage_reports_agent_report"
        ),
        sa.CheckConstraint("role IN ('review', 'research')", name="ck_ai_agent_usage_reports_role"),
    )
    op.create_index("ix_ai_agent_usage_reports_observed", _TABLE, ["observed_at", "id"])
    op.create_index("ix_ai_agent_usage_reports_answer", _TABLE, ["role", "answer_public_id", "id"])


def downgrade() -> None:
    """Remove the subscription usage reports table."""
    op.drop_table(_TABLE)
