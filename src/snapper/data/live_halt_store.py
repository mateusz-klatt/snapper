"""Session-scoped reads behind the live halt latch, its sweep and its reduce-only rule.

Every query selects the open-ended version of a temporal row, so a writer
whose clock runs ahead of this process can never hide a latch, a position or a
working order. Callers own the session and its transaction.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import Final

from sqlalchemy import and_
from sqlalchemy import func
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from snapper.application.portfolio.fill_booking import booked_signed_quantity
from snapper.application.portfolio.fill_booking import native_base_asset
from snapper.application.portfolio.fill_booking import resolve_position_quantity_unit
from snapper.core.live_halt_risk import LIVE_HALT_CANCEL_KEY_PREFIX
from snapper.core.live_halt_risk import LIVE_HALT_REFUSAL_CODES
from snapper.core.live_halt_risk import LIVE_HALT_SCOPE
from snapper.core.live_halt_risk import LIVE_HALT_STATE_LATCHED
from snapper.core.live_halt_risk import PositionProduct
from snapper.core.live_halt_risk import within_close_noise
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.models import Instrument
from snapper.data.models import LiveHaltLatch
from snapper.data.models import Position
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.models import is_open_ended_version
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

_REFUSED_COMMAND_STATUSES: Final[frozenset[str]] = frozenset(
    {TradeCommandStatusEnum.REJECTED.value, TradeCommandStatusEnum.FAILED.value}
)
"""Terminal statuses of an order that normally never traded."""

SETTLEMENT_WINDOW: Final[timedelta] = timedelta(minutes=15)
"""How long an ended order may still owe a fill row the venue gave no total for."""

SWEEP_GRACE: Final[timedelta] = timedelta(seconds=60)
"""Slack after the latch time in which a new order may still predate the stop.

A latch becomes visible when its transaction commits, and clocks differ
between hosts. An order created inside the slack may have been admitted
before the stop was visible, so the sweep cancels it, even when it would
only have reduced a position.
"""

_FILL_EVENT: Final[str] = "fill_observed"
_TERMINAL_EVENT: Final[str] = "order_terminal"
_SETTLEMENT_EVENTS: Final[tuple[str, ...]] = (
    _FILL_EVENT,
    _TERMINAL_EVENT,
    "order_accepted",
    "order_submit_unknown",
)
"""Venue evidence that an order may have traded, and how much."""

_QUANTITY_TOLERANCE: Final[Decimal] = Decimal("1e-9")
"""Rounding slack between float fill rows and the projected position."""


class LiveHaltEvidenceError(RuntimeError):
    """Durable evidence needed by the latch is missing or ambiguous."""


@dataclass(frozen=True, slots=True)
class LivePosition:
    """A signed live position and the last venue event its projection consumed."""

    quantity: Decimal
    consumed_event_id: int


@dataclass(frozen=True, slots=True)
class SiblingScope:
    """The other orders that compete with one order for the same position.

    Attributes:
        wallet_public_id: Wallet that would place the order.
        market: Venue and native venue symbol of the order.
        side: Order side.
        exclude_client_order_id: The order's own client id, when already stored.
        consumed_event_id: Last venue event the position has consumed.
    """

    wallet_public_id: str
    market: tuple[str, str]
    side: str
    exclude_client_order_id: str | None
    consumed_event_id: int


@dataclass(frozen=True, slots=True)
class LatchedEpisode:
    """One stop, from its latch to its reset."""

    episode_id: str
    reason: str
    actor_kind: str
    actor: str
    latched_at: datetime
    active: bool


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


async def latched_episodes(session: AsyncSession, since: datetime) -> list[LatchedEpisode]:
    """Load the active episode and every episode latched after ``since``.

    Args:
        session: Caller-owned session.
        since: Lower bound for episodes that already ended.

    Returns:
        One entry per episode, oldest first. A stop writes one latched version,
        and the schema requires its episode id and time.
    """
    rows = await session.scalars(
        select(LiveHaltLatch)
        .where(
            LiveHaltLatch.scope == LIVE_HALT_SCOPE,
            LiveHaltLatch.state == LIVE_HALT_STATE_LATCHED,
            or_(LiveHaltLatch.latched_at >= since, where_open_version(LiveHaltLatch)),
        )
        .order_by(LiveHaltLatch.id)
    )
    return [
        LatchedEpisode(
            row.episode_id,
            row.reason,
            row.actor_kind,
            row.actor,
            row.latched_at,
            is_open_ended_version(row.known_to),
        )
        for row in rows.all()
        if row.episode_id is not None and row.latched_at is not None
    ]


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
) -> LivePosition:
    """Read the signed live position only after its projection has consumed known fills.

    Args:
        session: Caller-owned session.
        wallet_public_id: Wallet that would place the order.
        instrument_public_id: Instrument of the order.
        market: Venue and native venue symbol of the order.

    Returns:
        The position, or a flat one when the wallet never traded the instrument.

    Raises:
        LiveHaltEvidenceError: When several open position rows match, or a
            durable fill is not in the position yet.
    """
    rows = (
        await session.scalars(
            select(Position).where(
                Position.wallet_public_id == wallet_public_id,
                Position.instrument_public_id == instrument_public_id,
                Position.mode == "live",
                where_open_version(Position),
            )
        )
    ).all()
    if len(rows) > 1:
        raise LiveHaltEvidenceError("Live position identity is ambiguous")
    newest_fill = await session.scalar(
        select(func.max(VenueEvent.id)).where(*_live_fills(wallet_public_id, market))
    )
    consumed = rows[0].source_venue_event_id or 0 if rows else 0
    if (newest_fill or 0) > consumed:
        raise LiveHaltEvidenceError("Live position is behind its durable fills")
    return LivePosition(Decimal(str(rows[0].quantity)) if rows else Decimal(0), consumed)


def _live_fills(wallet_public_id: str, market: tuple[str, str]) -> tuple[ColumnElement[bool], ...]:
    """Match every durable live fill of one wallet on one market."""
    exchange, native_instrument = market
    return (
        VenueEvent.wallet_public_id == wallet_public_id,
        VenueEvent.exchange == exchange,
        VenueEvent.instrument == native_instrument,
        VenueEvent.mode == "live",
        VenueEvent.event_type == _FILL_EVENT,
        where_open_version(VenueEvent),
    )


async def position_product(
    session: AsyncSession,
    wallet_public_id: str,
    market: tuple[str, str],
    position: Decimal,
) -> PositionProduct | None:
    """Attribute the current spot position cycle to cash inventory or margin.

    Walks the fills back from the newest one until they explain the whole
    position. Every one of them must belong to exactly one stored order
    command, and those commands must agree on borrowing: no leverage is cash,
    any leverage is margin.

    Args:
        session: Caller-owned session.
        wallet_public_id: Wallet that holds the position.
        market: Venue and native venue symbol of the position.
        position: Signed position quantity.

    Returns:
        The product, or None when the fills are mixed, unattributed or do not
        add up to the position.
    """
    fills = (
        await session.execute(
            select(
                VenueEvent.client_order_id,
                VenueEvent.side,
                VenueEvent.fill_size,
                VenueEvent.fee,
                VenueEvent.fee_asset,
            )
            .where(*_live_fills(wallet_public_id, market))
            .order_by(VenueEvent.id.desc())
        )
    ).all()
    remaining = position
    cycle: set[str | None] = set()
    base = native_base_asset(market[1])
    unit = resolve_position_quantity_unit(market[0])
    for client_order_id, side, size, fee, asset in fills:
        if abs(remaining) <= _QUANTITY_TOLERANCE:
            break
        direction = (side or "").lower()
        if direction not in ("buy", "sell"):
            return None
        signed = booked_signed_quantity(direction, size or 0.0, fee or 0.0, asset, base, unit)
        remaining -= Decimal(str(signed))
        cycle.add(client_order_id)
    if abs(remaining) > _QUANTITY_TOLERANCE or None in cycle:
        return None
    return await _commands_product(session, wallet_public_id, market, cycle)


async def _commands_product(
    session: AsyncSession,
    wallet_public_id: str,
    market: tuple[str, str],
    client_order_ids: set[str | None],
) -> PositionProduct | None:
    """Classify a set of orders that must all be stored and agree on borrowing."""
    rows = (
        await session.execute(
            select(TradeCommand.client_order_id, TradeCommand.leverage).where(
                TradeCommand.client_order_id.in_(client_order_ids),
                *_order_commands(wallet_public_id, market),
            )
        )
    ).all()
    if len(rows) != len(client_order_ids):
        return None
    products = {"cash" if leverage is None else "margin" for _, leverage in rows}
    if products == {"cash"}:
        return "cash"
    return "margin" if products == {"margin"} else None


def _order_commands(
    wallet_public_id: str, market: tuple[str, str]
) -> tuple[ColumnElement[bool], ...]:
    """Match the open version of every order command of one wallet on one market."""
    exchange, native_instrument = market
    return (
        TradeCommand.wallet_public_id == wallet_public_id,
        TradeCommand.exchange == exchange,
        TradeCommand.instrument == native_instrument,
        TradeCommand.command_type.in_(ORDER_COMMAND_TYPES),
        where_open_version(TradeCommand),
    )


async def committed_same_side_quantity(
    session: AsyncSession, scope: SiblingScope, now: datetime
) -> Decimal:
    """Sum what every other order on the same side may still take from the position.

    A non-terminal order counts at its full quantity, even when part of it is
    already filled. An order that ended inside the settlement window, or that
    the venue reported filled after the position's last consumed event, or
    a cancelled order with a positive terminal total, counts
    for the part of its fill that no durable fill row explains yet.

    Args:
        session: Caller-owned session.
        scope: Wallet, market and side of the order, and the position's watermark.
        now: Current time.

    Returns:
        The total quantity claimed by the sibling orders.
    """
    reported_filled = (
        select(VenueEvent.id)
        .where(
            VenueEvent.client_order_id == TradeCommand.client_order_id,
            VenueEvent.wallet_public_id == scope.wallet_public_id,
            VenueEvent.event_type == _TERMINAL_EVENT,
            or_(
                and_(
                    TradeCommand.status == TradeCommandStatusEnum.FILLED.value,
                    VenueEvent.id > scope.consumed_event_id,
                ),
                and_(
                    TradeCommand.status == TradeCommandStatusEnum.CANCELLED.value,
                    VenueEvent.cum_fill_size > 0,
                ),
            ),
            where_open_version(VenueEvent),
        )
        .exists()
    )
    query = select(TradeCommand).where(
        *_order_commands(scope.wallet_public_id, scope.market),
        TradeCommand.side == scope.side,
        or_(
            TradeCommand.status.notin_(TERMINAL_COMMAND_STATUSES),
            TradeCommand.timestamp >= now - SETTLEMENT_WINDOW,
            reported_filled,
        ),
    )
    if scope.exclude_client_order_id:
        query = query.where(TradeCommand.client_order_id != scope.exclude_client_order_id)
    total = Decimal(0)
    for command in (await session.scalars(query)).all():
        if command.status in TERMINAL_COMMAND_STATUSES:
            total += await _unsettled_quantity(session, command)
        else:
            total += Decimal(str(command.quantity))
    return total


async def _unsettled_quantity(session: AsyncSession, command: TradeCommand) -> Decimal:
    """Return the part of an ended order's fill that has no durable fill row yet.

    The venue's final cumulative fill is exact when its terminal event
    carries one. Without it the whole quantity may have filled. A refused
    order counts only when the venue may have seen it. Both the terminal
    total and the recorded executions are gross. Their difference is the
    outstanding execution size. Only the position fold books fees, so a
    base fee cannot explain a missing execution or claim inventory twice.
    """
    events = (
        await session.scalars(
            select(VenueEvent).where(
                VenueEvent.client_order_id == command.client_order_id,
                VenueEvent.wallet_public_id == command.wallet_public_id,
                VenueEvent.event_type.in_(_SETTLEMENT_EVENTS),
                where_open_version(VenueEvent),
            )
        )
    ).all()
    if command.status in _REFUSED_COMMAND_STATUSES and not events:
        return Decimal(0)
    recorded_gross = sum(
        (Decimal(str(e.fill_size or 0)) for e in events if e.event_type == _FILL_EVENT), Decimal(0)
    )
    reported = [
        Decimal(str(e.cum_fill_size))
        for e in events
        if e.event_type == _TERMINAL_EVENT and e.cum_fill_size is not None
    ]
    expected = max(reported) if reported else Decimal(str(command.quantity))
    missing = expected - recorded_gross
    return (
        missing if missing > 0 and not within_close_noise(recorded_gross, expected) else Decimal(0)
    )


async def working_live_orders(
    session: AsyncSession, latched_at: datetime
) -> Sequence[TradeCommand]:
    """Load every pre-stop order command that may reach or rest at a live venue.

    ``created`` counts, because the outbox publishes a command before it marks
    it dispatched. An order created after :data:`SWEEP_GRACE` is not a target:
    the executor saw the latch and refused it unless it is a proven reduction.

    Args:
        session: Caller-owned session.
        latched_at: Start of the latch episode.

    Returns:
        Open versions of live order commands that are not terminal, oldest first.
    """
    rows = await session.scalars(
        select(TradeCommand)
        .where(
            TradeCommand.command_type.in_(ORDER_COMMAND_TYPES),
            TradeCommand.exchange != ExchangeEnum.PAPER.value,
            TradeCommand.mode == "live",
            TradeCommand.status.notin_(TERMINAL_COMMAND_STATUSES),
            TradeCommand.created_at <= latched_at + SWEEP_GRACE,
            where_open_version(TradeCommand),
        )
        .order_by(TradeCommand.created_at, TradeCommand.id)
    )
    return rows.all()


async def latch_cancel_commands(session: AsyncSession, episode_id: str) -> Sequence[TradeCommand]:
    """Load every sweep cancel command issued under one latch episode.

    Args:
        session: Caller-owned session.
        episode_id: Latch episode that owns the sweep.

    Returns:
        Open versions of the sweep cancel commands, oldest first.
    """
    prefix = f"{LIVE_HALT_CANCEL_KEY_PREFIX}:{episode_id}:"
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


async def stopped_by_live_halt(session: AsyncSession, command_public_ids: Sequence[str]) -> bool:
    """Return whether the halt cancelled or refused any of these orders or their flattens.

    The evidence is durable and outlives a reset, so an exposure the stop
    created is never flattened automatically later either.

    Args:
        session: Caller-owned session.
        command_public_ids: Original order commands of one paired group.

    Returns:
        True when a sweep cancel targets one of the orders, or a halt refusal
        ended one of them.
    """
    ids = tuple(command_public_ids)
    prefix = f"{LIVE_HALT_CANCEL_KEY_PREFIX}:"
    related = select(TradeCommand.public_id).where(
        or_(TradeCommand.public_id.in_(ids), TradeCommand.supersedes_command_id.in_(ids)),
        where_open_version(TradeCommand),
    )
    evidence = select(TradeCommand.id).where(
        where_open_version(TradeCommand),
        or_(
            and_(
                TradeCommand.command_type == "cancel",
                TradeCommand.supersedes_command_id.in_(related),
                TradeCommand.idempotency_key.startswith(prefix, autoescape=True),
            ),
            and_(
                TradeCommand.public_id.in_(related),
                TradeCommand.last_error.in_(LIVE_HALT_REFUSAL_CODES),
            ),
        ),
    )
    return await session.scalar(evidence.limit(1)) is not None
