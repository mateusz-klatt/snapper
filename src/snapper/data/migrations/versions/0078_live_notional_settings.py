"""Install the default live order notional policy on existing databases."""

from collections.abc import Sequence
from datetime import UTC
from datetime import datetime
from uuid import uuid7

from alembic import op
from sqlalchemy import insert
from sqlalchemy import select

from snapper.core.live_order_risk import LIVE_MARKET_ORDER_NOTIONAL_BUFFER
from snapper.core.live_order_risk import LIVE_MAX_ORDER_NOTIONAL_EUR
from snapper.core.live_order_risk import LIVE_NOTIONAL_DEFAULTS
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Setting

revision: str = "0078"
down_revision: str | None = "0077"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_DESCRIPTIONS = {
    LIVE_MAX_ORDER_NOTIONAL_EUR: "Maximum EUR notional per live order.",
    LIVE_MARKET_ORDER_NOTIONAL_BUFFER: "Fraction added to the live market order mark.",
}


def upgrade() -> None:
    """Create missing policy keys without replacing operator settings."""
    bind = op.get_bind()
    session_id = str(uuid7())
    now = datetime.now(UTC)
    for sequence, (key, value) in enumerate(LIVE_NOTIONAL_DEFAULTS.items(), start=1):
        exists = bind.scalar(select(Setting.id).where(Setting.key == key))
        if exists is None:
            bind.execute(
                insert(Setting).values(
                    key=key,
                    value=value,
                    category="risk",
                    description=_DESCRIPTIONS[key],
                    session_id=session_id,
                    sequence_id=sequence,
                    timestamp=now,
                    known_to=KNOWN_TO_MAX,
                )
            )


def downgrade() -> None:
    """Retain the operator's policy and history across a downgrade."""
