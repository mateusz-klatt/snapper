"""Find live wallet orders that keep their capacity for too long."""

from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import Select
from sqlalchemy import String
from sqlalchemy import and_
from sqlalchemy import cast
from sqlalchemy import exists
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy import tuple_
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from snapper.core.live_wallet_risk import wallet_decimal
from snapper.core.types import ExchangeEnum
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import Order
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.repository import where_current_revision

VENUE_ORDER_EVENT_TYPES = ("order_accepted", "fill_observed", "order_terminal")
"""Kraken venue events that name a venue order and so prove the venue accepted it."""


@dataclass(frozen=True)
class StalledWalletFill:
    """A filled order whose reservation has not closed."""

    wallet_id: str
    client_id: str
    instrument: str
    reported_at: datetime


@dataclass(frozen=True)
class UnsentWalletOrder:
    """A reserved order that was never claimed for sending."""

    wallet_id: str
    client_id: str
    instrument: str


async def unsent_wallet_orders(
    session: AsyncSession, created_before: datetime
) -> list[UnsentWalletOrder]:
    """Find reservations that are neither claimed for sending nor closed.

    Args:
        session: Any session. No fence is needed for this read.
        created_before: Latest command creation time to include.

    Returns:
        Open unsent reservations of every live wallet.
    """
    rows = await session.scalars(
        select(LiveWalletReservation).where(
            ~exists().where(
                LiveWalletReservationFact.wallet_id == LiveWalletReservation.wallet_id,
                LiveWalletReservationFact.client_id == LiveWalletReservation.client_id,
                LiveWalletReservationFact.fact.in_(("started", "closed")),
            )
        )
    )
    unsent = {(row.wallet_id, row.client_id): row for row in rows}
    if not unsent:
        return []
    old = await session.execute(
        select(TradeCommand.wallet_public_id, TradeCommand.client_order_id)
        .where(
            tuple_(TradeCommand.wallet_public_id, TradeCommand.client_order_id).in_(unsent),
            TradeCommand.exchange == ExchangeEnum.KRAKEN,
            TradeCommand.command_type.in_(("create", "submit")),
            TradeCommand.created_at <= created_before,
            where_current_revision(TradeCommand.known_to),
        )
        .order_by(TradeCommand.created_at)
    )
    return [
        UnsentWalletOrder(wallet, client, str(unsent[wallet, client].intent["instrument"]))
        for wallet, client in old
    ]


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
        if wallet_decimal((fact.detail or {})["filled"])
    ]


def unresolved_late_acceptances() -> Select[str, str]:
    """Find negative closures contradicted by venue evidence without operator release.

    The evidence is the same as ``LiveWalletStore.has_venue_order`` accepts: the
    ``accepted`` fact, an accepted, fill or terminal event that names a venue
    order, or an order or command row with a venue ID. A late fill alone
    therefore blocks admission just as a late acceptance does.
    """
    closed = LiveWalletReservationFact
    fact = aliased(LiveWalletReservationFact)
    same_order = and_(fact.wallet_id == closed.wallet_id, fact.client_id == closed.client_id)
    accepted = exists().where(same_order, fact.fact == "accepted")
    event = exists().where(
        cast(VenueEvent.wallet_public_id, String) == closed.wallet_id,
        VenueEvent.client_order_id == closed.client_id,
        VenueEvent.exchange == ExchangeEnum.KRAKEN,
        VenueEvent.event_type.in_(VENUE_ORDER_EVENT_TYPES),
        VenueEvent.exchange_order_id.is_not(None),
    )
    records = (
        exists().where(
            cast(model.wallet_public_id, String) == closed.wallet_id,
            model.client_order_id == closed.client_id,
            model.exchange_order_id.is_not(None),
        )
        for model in (Order, TradeCommand)
    )
    return select(closed.wallet_id, closed.client_id).where(
        closed.fact == "closed",
        closed.detail["basis"].as_string().in_(("never_accepted", "rejected", "never_sent")),
        or_(accepted, event, *records),
        ~exists().where(same_order, fact.fact == "late_resolved"),
    )
