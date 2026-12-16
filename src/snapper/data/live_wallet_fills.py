"""Find filled live wallet orders whose reservations have not closed."""

from dataclasses import dataclass
from datetime import datetime
from decimal import InvalidOperation

from sqlalchemy import and_
from sqlalchemy import exists
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from snapper.core.live_wallet_risk import wallet_decimal
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact


@dataclass(frozen=True)
class StalledWalletFill:
    """A filled order whose reservation has not closed."""

    wallet_id: str
    client_id: str
    instrument: str
    reported_at: datetime


async def stalled_wallet_fills(
    session: AsyncSession, reported_before: datetime
) -> list[StalledWalletFill]:
    """Find filled orders that Kraken reported finished and no snapshot pair closed.

    Args:
        session: Any session. No fence is needed for this read.
        reported_before: Latest terminal report to include.

    Returns:
        Unclosed fills of every live wallet, oldest report first.
    """
    closed = aliased(LiveWalletReservationFact)
    rows = await session.execute(
        select(LiveWalletReservationFact, LiveWalletReservation.intent)
        .join(
            LiveWalletReservation,
            and_(
                LiveWalletReservation.wallet_id == LiveWalletReservationFact.wallet_id,
                LiveWalletReservation.client_id == LiveWalletReservationFact.client_id,
            ),
        )
        .where(
            LiveWalletReservationFact.fact == "terminal",
            LiveWalletReservationFact.recorded_at <= reported_before,
            ~exists().where(
                closed.wallet_id == LiveWalletReservationFact.wallet_id,
                closed.client_id == LiveWalletReservationFact.client_id,
                closed.fact == "closed",
            ),
        )
        .order_by(LiveWalletReservationFact.recorded_at)
    )
    return [
        StalledWalletFill(
            fact.wallet_id, fact.client_id, str(intent["instrument"]), fact.recorded_at
        )
        for fact, intent in rows
        if _has_filled_quantity(fact)
    ]


def _has_filled_quantity(fact: LiveWalletReservationFact) -> bool:
    """Select positive usable totals for the stalled-fill page."""
    try:
        return bool(wallet_decimal((fact.detail or {}).get("filled")))
    except (InvalidOperation, ValueError):
        return False
