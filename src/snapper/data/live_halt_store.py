"""Session-scoped reads behind the live halt latch, its sweep and its reduce-only rule.

Every query selects the open-ended version of a temporal row, so a writer
whose clock runs ahead of this process can never hide a latch, a position or a
working order. Callers own the session and its transaction.
"""

from collections.abc import Sequence
from decimal import Decimal
from typing import Final

from sqlalchemy import and_
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.core.live_halt_risk import LIVE_HALT_CANCEL_KEY_PREFIX
from snapper.core.live_halt_risk import LIVE_HALT_SCOPE
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.models import Instrument
from snapper.data.models import LiveHaltLatch
from snapper.data.models import Position
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.repository import where_open_version

ORDER_COMMAND_TYPES: Final[tuple[str, ...]] = ("create", "submit")
"""Command types that place an order. Cancels and replaces reuse its client id."""

TERMINAL_COMMAND_STATUSES: Final[frozenset[str]] = frozenset(
    {
        TradeCommandStatusEnum.FILLED.value,
        TradeCommandStatusEnum.CANCELLED.value,
        TradeCommandStatusEnum.EXPIRED.value,
        TradeCommandStatusEnum.REJECTED.value,
        TradeCommandStatusEnum.FAILED.value,
    }
)

WORKING_COMMAND_STATUSES: Final[tuple[str, ...]] = (
    TradeCommandStatusEnum.DISPATCHED.value,
    TradeCommandStatusEnum.DIRECT_DISPATCHED.value,
    TradeCommandStatusEnum.ACCEPTED.value,
    TradeCommandStatusEnum.PARTIALLY_FILLED.value,
)
"""Statuses of an order that may be resting or executing at the venue."""


class LiveHaltEvidenceError(RuntimeError):
    """Durable evidence needed by the latch is missing or ambiguous."""


async def open_latch_versions(session: AsyncSession) -> Sequence[LiveHaltLatch]:
    """Load every open-ended latch version.

    Args:
        session: Caller-owned session.

    Returns:
        Open versions of the single latch identity. More than one is a fault.
    """
    rows = await session.scalars(
        select(LiveHaltLatch).where(
            LiveHaltLatch.scope == LIVE_HALT_SCOPE, where_open_version(LiveHaltLatch)
        )
    )
    return rows.all()


async def instrument_identity(
    session: AsyncSession,
    exchange: str,
    instrument_public_id: str | None,
    native_instrument: str | None,
) -> tuple[str, str]:
    """Resolve an instrument to its public id and native symbol on one venue.

    Args:
        session: Caller-owned session.
        exchange: Venue of the order.
        instrument_public_id: Known instrument public id, if any.
        native_instrument: Known native venue symbol, if any.

    Returns:
        The instrument public id and native symbol.

    Raises:
        LiveHaltEvidenceError: When exactly one open instrument does not match.
    """
    filters = [Instrument.exchange == exchange]
    if instrument_public_id:
        filters.append(Instrument.public_id == instrument_public_id)
    if native_instrument:
        filters.append(Symbol.native_symbol == native_instrument)
    if len(filters) == 1:
        raise LiveHaltEvidenceError("Order has no instrument identity")
    rows = (
        await session.execute(
            select(Instrument.public_id, Symbol.native_symbol)
            .join(
                Symbol,
                and_(
                    Instrument.symbol_public_id == Symbol.public_id,
                    where_open_version(Symbol),
                ),
            )
            .where(*filters, where_open_version(Instrument))
        )
    ).all()
    if len(rows) != 1:
        raise LiveHaltEvidenceError("Instrument identity is absent or ambiguous")
    return str(rows[0][0]), str(rows[0][1])


async def live_position_quantity(
    session: AsyncSession, wallet_public_id: str, instrument_public_id: str, market: tuple[str, str]
) -> Decimal:
    """Read the signed live position only after its projection has consumed known fills.

    Args:
        session: Caller-owned session.
        wallet_public_id: Wallet that would place the order.
        instrument_public_id: Instrument of the order.
        market: Venue and native venue symbol of the order.

    Returns:
        The signed quantity, or zero when it is missing or behind the durable fills.

    Raises:
        LiveHaltEvidenceError: When several open position rows match.
    """
    exchange, native_instrument = market
    unprojected_fill = (
        select(VenueEvent.id)
        .where(
            VenueEvent.wallet_public_id == Position.wallet_public_id,
            VenueEvent.exchange == exchange,
            VenueEvent.instrument == native_instrument,
            VenueEvent.mode == "live",
            VenueEvent.event_type == "fill_observed",
            VenueEvent.id > func.coalesce(Position.source_venue_event_id, 0),
        )
        .exists()
    )
    rows = (
        await session.scalars(
            select(Position.quantity).where(
                Position.wallet_public_id == wallet_public_id,
                Position.instrument_public_id == instrument_public_id,
                Position.mode == "live",
                where_open_version(Position),
                ~unprojected_fill,
            )
        )
    ).all()
    if len(rows) > 1:
        raise LiveHaltEvidenceError("Live position identity is ambiguous")
    return Decimal(str(rows[0])) if rows else Decimal(0)


async def working_same_side_quantity(
    session: AsyncSession,
    *,
    wallet_public_id: str,
    market: tuple[str, str],
    side: str,
    exclude_client_order_id: str | None,
) -> Decimal:
    """Sum every other non-terminal order on the same wallet, instrument and side.

    Partially filled orders count at their full quantity, which can only make
    the reduce-only rule stricter.

    Args:
        session: Caller-owned session.
        wallet_public_id: Wallet that would place the order.
        market: Venue and native venue symbol of the order.
        side: Order side.
        exclude_client_order_id: The order's own client id, when it is already stored.

    Returns:
        The total quantity of the sibling orders.
    """
    exchange, native_instrument = market
    query = select(TradeCommand.quantity).where(
        TradeCommand.wallet_public_id == wallet_public_id,
        TradeCommand.exchange == exchange,
        TradeCommand.instrument == native_instrument,
        TradeCommand.side == side,
        TradeCommand.command_type.in_(ORDER_COMMAND_TYPES),
        TradeCommand.status.notin_(TERMINAL_COMMAND_STATUSES),
        where_open_version(TradeCommand),
    )
    if exclude_client_order_id:
        query = query.where(TradeCommand.client_order_id != exclude_client_order_id)
    rows = (await session.scalars(query)).all()
    return sum((Decimal(str(quantity)) for quantity in rows), Decimal(0))


async def working_live_orders(session: AsyncSession) -> Sequence[TradeCommand]:
    """Load every order command that may be working at a live venue.

    Args:
        session: Caller-owned session.

    Returns:
        Open versions of live order commands in a working status, oldest first.
    """
    rows = await session.scalars(
        select(TradeCommand)
        .where(
            TradeCommand.command_type.in_(ORDER_COMMAND_TYPES),
            TradeCommand.exchange != ExchangeEnum.PAPER.value,
            TradeCommand.mode == "live",
            TradeCommand.status.in_(WORKING_COMMAND_STATUSES),
            where_open_version(TradeCommand),
        )
        .order_by(TradeCommand.created_at, TradeCommand.id)
    )
    return rows.all()


async def latch_cancel_commands(
    session: AsyncSession, latch_public_id: str
) -> Sequence[TradeCommand]:
    """Load every sweep cancel command issued under one latch episode.

    Args:
        session: Caller-owned session.
        latch_public_id: Latched version that owns the sweep.

    Returns:
        Open versions of the sweep cancel commands, oldest first.
    """
    prefix = f"{LIVE_HALT_CANCEL_KEY_PREFIX}:{latch_public_id}:"
    rows = await session.scalars(
        select(TradeCommand)
        .where(
            TradeCommand.command_type == "cancel",
            TradeCommand.idempotency_key.startswith(prefix, autoescape=True),
            where_open_version(TradeCommand),
        )
        .order_by(TradeCommand.created_at, TradeCommand.id)
    )
    return rows.all()
