"""Read from the stored versions of a paired leg how long it has been open."""

from datetime import datetime
from typing import Final

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.core.types import PairedExecutionLegStatusEnum
from snapper.data.models import PairedExecutionLeg

_QTY_EPSILON: Final[float] = 1e-12
_ENDED_OR_COMPENSATING: Final[frozenset[str]] = frozenset(
    {
        PairedExecutionLegStatusEnum.FILLED.value,
        PairedExecutionLegStatusEnum.CANCELLED.value,
        PairedExecutionLegStatusEnum.EXPIRED.value,
        PairedExecutionLegStatusEnum.REJECTED.value,
        PairedExecutionLegStatusEnum.COMPENSATING.value,
    }
)


async def paired_leg_open_since(
    session: AsyncSession, group_public_id: str, leg_public_id: str
) -> datetime | None:
    """Return when the current open span of an ended leg began.

    The span covers every compensation round, so a closing order that fails and
    reopens the leg does not start it again. It ends when the leg is flat.

    Args:
        session: Session that reads the stored versions.
        group_public_id: Group of the leg. Its index covers every stored
            version, while the one on the leg covers only current rows.
        leg_public_id: Leg to look up.

    Returns:
        Start of the oldest version in the unbroken run up to the current one,
        or None when the leg is not ended or has no open quantity.
    """
    versions = await session.execute(
        select(
            PairedExecutionLeg.status,
            PairedExecutionLeg.filled_signed_qty,
            PairedExecutionLeg.compensated_signed_qty,
            PairedExecutionLeg.timestamp,
        )
        .where(
            PairedExecutionLeg.group_public_id == group_public_id,
            PairedExecutionLeg.public_id == leg_public_id,
        )
        .order_by(PairedExecutionLeg.id.desc())
    )
    since: datetime | None = None
    for status, filled, compensated, timestamp in versions:
        if status not in _ENDED_OR_COMPENSATING or abs(filled - compensated) < _QTY_EPSILON:
            break
        since = timestamp
    return since
