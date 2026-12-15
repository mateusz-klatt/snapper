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
from itertools import groupby
from typing import Final

from sqlalchemy import String
from sqlalchemy import and_
from sqlalchemy import cast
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
from snapper.core.live_halt_risk import SALE_BASE_FEE_CEILING
from snapper.core.live_halt_risk import PositionProduct
from snapper.core.live_halt_risk import within_close_noise
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.models import Instrument
from snapper.data.models import LiveHaltLatch
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import Order
from snapper.data.models import Position
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.models import is_open_ended_version
from snapper.data.repository import where_current_revision
from snapper.data.repository_types import TradeCommandRow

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
class SiblingClaim:
    """What the other orders on one side may still take from a position.

    Attributes:
        quantity: Gross size the sibling orders may still execute.
        booked_base_fees: Base fees that the unsettled sibling sales already
            debited from the position, each capped at the venue fee ceiling.
    """

    quantity: Decimal
    booked_base_fees: Decimal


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
            LiveHaltLatch.scope == LIVE_HALT_SCOPE, where_current_revision(LiveHaltLatch.known_to)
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
            or_(LiveHaltLatch.latched_at >= since, where_current_revision(LiveHaltLatch.known_to)),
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
                    where_current_revision(Symbol.known_to),
                ),
            )
            .where(*filters, where_current_revision(Instrument.known_to))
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
                where_current_revision(Position.known_to),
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
        where_current_revision(VenueEvent.known_to),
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
        *_live_order_filters(),
        TradeCommand.wallet_public_id == wallet_public_id,
        TradeCommand.exchange == exchange,
        TradeCommand.instrument == native_instrument,
    )


async def committed_same_side_quantity(
    session: AsyncSession, scope: SiblingScope, now: datetime
) -> SiblingClaim:
    """Sum what every other order on the same side may still take from the position.

    A working order claims its unbooked gross size. Positive terminal totals
    remain outstanding until matched by gross executions, even when an
    unrelated fill advances the watermark. A sale that still claims quantity
    also reports the base fees its booked fills debited, see
    :func:`snapper.core.live_halt_risk.reduction_verdict`.

    An ended order outside the settlement window is read only while the
    database finds it unsettled: its final or ordered total exceeds the sum of
    its booked gross executions. A settled history therefore never leaves the
    database. The remaining rows go through the same decimal fold as before.

    Args:
        session: Caller-owned session.
        scope: Wallet, market and side of the order, and the position's watermark.
        now: Current time.

    Returns:
        The gross quantity claimed by the sibling orders and their booked base fees.
    """
    same_order = (
        VenueEvent.client_order_id == TradeCommand.client_order_id,
        VenueEvent.wallet_public_id == TradeCommand.wallet_public_id,
        VenueEvent.exchange == TradeCommand.exchange,
        VenueEvent.instrument == TradeCommand.instrument,
        VenueEvent.mode == "live",
        where_current_revision(VenueEvent.known_to),
    )
    booked_fill = (
        VenueEvent.event_type == _FILL_EVENT,
        VenueEvent.id <= scope.consumed_event_id,
    )
    query = (
        select(TradeCommand, VenueEvent)
        .outerjoin(
            VenueEvent,
            and_(
                *same_order,
                VenueEvent.event_type.in_(_SETTLEMENT_EVENTS),
                or_(VenueEvent.event_type != _FILL_EVENT, VenueEvent.id <= scope.consumed_event_id),
            ),
        )
        .where(
            *_order_commands(scope.wallet_public_id, scope.market),
            TradeCommand.side == scope.side,
            or_(
                TradeCommand.status.notin_(TERMINAL_COMMAND_STATUSES),
                TradeCommand.timestamp >= now - SETTLEMENT_WINDOW,
                _unsettled_history(same_order, booked_fill),
            ),
        )
        .order_by(TradeCommand.id)
    )
    if scope.exclude_client_order_id:
        query = query.where(TradeCommand.client_order_id != scope.exclude_client_order_id)
    quantity, fees = Decimal(0), Decimal(0)
    rows = await session.execute(query)
    for command, group in groupby(rows, key=lambda row: row[0]):
        events = [event for _, event in group if event is not None]
        missing = _unsettled_quantity(command, events)
        quantity += missing
        if missing > 0 and scope.side == "sell":
            fees += _booked_base_fees(events, scope.market)
    return SiblingClaim(quantity, fees)


def _unsettled_history(
    same_order: tuple[ColumnElement[bool], ...], booked_fill: tuple[ColumnElement[bool], ...]
) -> ColumnElement[bool]:
    """Match an ended order that the venue reports filled and that is not yet settled.

    The order is filled, or the venue reported a positive final total. Its
    expected total is the largest reported one, else the ordered quantity. It
    stays a candidate while that total exceeds its booked gross executions.
    Every row the decimal fold would count passes, because a dropped row has
    booked at least its expected total.
    """
    terminal = (*same_order, VenueEvent.event_type == _TERMINAL_EVENT)
    reported_filled = (
        select(VenueEvent.id)
        .where(*terminal, VenueEvent.cum_fill_size > 0)
        .correlate(TradeCommand)
        .exists()
    )
    reported_total = (
        select(func.max(VenueEvent.cum_fill_size))
        .where(*terminal, VenueEvent.cum_fill_size.is_not(None))
        .correlate(TradeCommand)
        .scalar_subquery()
    )
    booked_gross = (
        select(func.coalesce(func.sum(VenueEvent.fill_size), 0.0))
        .where(*same_order, *booked_fill)
        .correlate(TradeCommand)
        .scalar_subquery()
    )
    return and_(
        or_(TradeCommand.status == TradeCommandStatusEnum.FILLED.value, reported_filled),
        func.coalesce(reported_total, TradeCommand.quantity) > booked_gross,
    )


def _booked_base_fees(events: Sequence[VenueEvent], market: tuple[str, str]) -> Decimal:
    """Return the base fees the projection debited for one sale's booked fills.

    Only a fee the accounting fold books against base inventory counts, so a
    quote fee, an unknown fee currency or a contract-count venue adds nothing.
    Each fee is credited up to :data:`SALE_BASE_FEE_CEILING` of its fill.
    """
    base = native_base_asset(market[1])
    unit = resolve_position_quantity_unit(market[0])
    total = Decimal(0)
    for event in events:
        size, fee = event.fill_size or 0.0, event.fee or 0.0
        if event.event_type != _FILL_EVENT:
            continue
        if booked_signed_quantity("sell", size, fee, event.fee_asset, base, unit) == -size:
            continue
        total += min(Decimal(str(fee)), Decimal(str(size)) * SALE_BASE_FEE_CEILING)
    return total


def _unsettled_quantity(command: TradeCommand, events: Sequence[VenueEvent]) -> Decimal:
    """Subtract only projected gross executions from the possible gross fill.

    A working order may fill completely. An ended order can release the
    unfilled part if the venue gave a final total. Fees already debited by
    the projection never settle a missing execution.
    """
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
    expected = Decimal(str(command.quantity))
    if reported and command.status in TERMINAL_COMMAND_STATUSES:
        expected = max(reported)
    missing = expected - recorded_gross
    return (
        missing if missing > 0 and not within_close_noise(recorded_gross, expected) else Decimal(0)
    )


def _live_order_filters() -> tuple[ColumnElement[bool], ...]:
    """Select current live order intents, excluding replay and cancel commands."""
    return (
        TradeCommand.command_type.in_(ORDER_COMMAND_TYPES),
        TradeCommand.exchange != ExchangeEnum.PAPER.value,
        TradeCommand.mode == "live",
        TradeCommand.origin == "live",
        where_current_revision(TradeCommand.known_to),
    )


def _venue_order_id() -> ColumnElement[str | None]:
    """Recover a wallet acknowledgement before the trade projection catches up."""
    accepted = (
        select(LiveWalletReservationFact.detail["exchange_id"].as_string())
        .where(
            TradeCommand.exchange == ExchangeEnum.KRAKEN.value,
            LiveWalletReservationFact.wallet_id == cast(TradeCommand.wallet_public_id, String),
            LiveWalletReservationFact.client_id == TradeCommand.client_order_id,
            LiveWalletReservationFact.fact == "accepted",
        )
        .correlate(TradeCommand)
        .scalar_subquery()
    )
    return func.coalesce(func.nullif(TradeCommand.exchange_order_id, ""), accepted)


async def inventory_command(
    session: AsyncSession,
    wallet: str,
    market: tuple[str, str],
    venue_id: str,
    client_id: str | None,
) -> TradeCommand | None:
    """Identify a venue order without trusting a client id from another wallet.

    Args:
        session: Reader transaction.
        wallet: Wallet whose open orders were read.
        market: Exchange and native instrument.
        venue_id: Order identifier from the open inventory.
        client_id: Optional venue client identifier.

    Returns:
        The command with that venue id, falling back only to a local order
        whose venue id is still unknown.
    """
    exchange, instrument = market
    known_id = _venue_order_id()
    local = TradeCommand.wallet_public_id == wallet
    return await session.scalar(
        select(TradeCommand)
        .where(
            *_live_order_filters(),
            TradeCommand.exchange == exchange,
            TradeCommand.instrument == instrument,
            or_(
                known_id == venue_id,
                and_(
                    known_id.is_(None),
                    local,
                    or_(
                        TradeCommand.client_order_id == client_id,
                        TradeCommand.venue_client_id == client_id,
                    ),
                ),
            ),
        )
        .order_by(
            known_id.is_not(None).desc(),
            local.desc(),
            TradeCommand.status.notin_(TERMINAL_COMMAND_STATUSES).desc(),
        )
        .limit(1)
    )


def _admitted_in_episode(episode_id: str) -> ColumnElement[bool]:
    """Match only the immutable Kraken reservation proven under this stop.

    Args:
        episode_id: Active stop identity.

    Returns:
        A correlated predicate on the wallet-scoped client order identity.
    """
    return (
        select(LiveWalletReservation.client_id)
        .where(
            TradeCommand.exchange == ExchangeEnum.KRAKEN.value,
            LiveWalletReservation.wallet_id == cast(TradeCommand.wallet_public_id, String),
            LiveWalletReservation.client_id == TradeCommand.client_order_id,
            LiveWalletReservation.intent["halt_episode_id"].as_string() == episode_id,
        )
        .exists()
    )


async def working_live_orders(session: AsyncSession, episode_id: str) -> Sequence[TradeCommand]:
    """Find every working order except reductions admitted by this stop.

    The outbox can publish a created command before marking it dispatched.
    Neither the originating host's clock nor the time of a later revision
    establishes which side of the stop admitted the order.

    Args:
        session: Caller-owned session.
        episode_id: Active stop identity.

    Returns:
        Open versions of working live commands, oldest first.
    """
    rows = await session.scalars(
        select(TradeCommand)
        .where(
            *_live_order_filters(),
            TradeCommand.status.notin_(TERMINAL_COMMAND_STATUSES),
            ~_admitted_in_episode(episode_id),
        )
        .order_by(TradeCommand.created_at, TradeCommand.id)
    )
    return rows.all()


async def halt_target_id(session: AsyncSession, cancel: TradeCommandRow) -> str | None:
    """Resolve a held sweep cancel only from its own execution scope.

    Args:
        session: Reader transaction.
        cancel: A held halt cancel linked to the original command.

    Returns:
        The unique venue id across the command, projection and fill or ack evidence.

    Raises:
        MultipleResultsFound: When the sources disagree. Leave the cancel held.
    """
    wallet, client = cancel["wallet_public_id"], cancel["client_order_id"]
    exchange, instrument = cancel["exchange"], cancel["instrument"]
    target = cancel["supersedes_command_id"]
    venue_id = _venue_order_id()
    command = select(venue_id).where(
        *_live_order_filters(),
        TradeCommand.public_id == target,
        TradeCommand.wallet_public_id == wallet,
        TradeCommand.client_order_id == client,
        TradeCommand.exchange == exchange,
        TradeCommand.instrument == instrument,
        venue_id != "",
    )
    events = select(VenueEvent.exchange_order_id).where(
        VenueEvent.wallet_public_id == wallet,
        VenueEvent.client_order_id == client,
        VenueEvent.exchange == exchange,
        VenueEvent.instrument == instrument,
        VenueEvent.mode == "live",
        VenueEvent.event_type.in_(("order_accepted", _FILL_EVENT)),
        or_(VenueEvent.command_public_id.is_(None), VenueEvent.command_public_id == target),
        VenueEvent.exchange_order_id != "",
        where_current_revision(VenueEvent.known_to),
    )
    orders = (
        select(Order.exchange_order_id)
        .join(Instrument, Instrument.public_id == Order.instrument_public_id)
        .join(Symbol, Symbol.public_id == Instrument.symbol_public_id)
        .where(
            Order.wallet_public_id == wallet,
            Order.client_order_id == client,
            Order.mode == "live",
            Order.exchange_order_id != "",
            Instrument.exchange == exchange,
            Symbol.native_symbol == instrument,
            where_current_revision(Order.known_to),
            where_current_revision(Instrument.known_to),
            where_current_revision(Symbol.known_to),
        )
    )
    return (await session.scalars(command.union(events, orders))).one_or_none()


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
            where_current_revision(TradeCommand.known_to),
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
        where_current_revision(TradeCommand.known_to),
    )
    evidence = select(TradeCommand.id).where(
        where_current_revision(TradeCommand.known_to),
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
