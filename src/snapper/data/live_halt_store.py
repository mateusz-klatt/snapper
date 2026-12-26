"""Session-scoped reads behind the live halt latch, its sweep and its reduce-only rule.

Every query selects the open-ended version of a temporal row, so a writer
whose clock runs ahead of this process can never hide a latch, a position or a
working order. Callers own the session and its transaction.
"""

import json
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import replace
from datetime import datetime
from decimal import Decimal
from decimal import InvalidOperation
from typing import Final
from typing import cast as typing_cast
from uuid import UUID

from loguru import logger
from sqlalchemy import String
from sqlalchemy import and_
from sqlalchemy import cast
from sqlalchemy import exists
from sqlalchemy import func
from sqlalchemy import literal_column
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy.exc import MultipleResultsFound
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased
from sqlalchemy.sql.elements import ColumnElement

from snapper.application.portfolio.fill_booking import booked_signed_quantity
from snapper.application.portfolio.fill_booking import native_base_asset
from snapper.application.portfolio.fill_booking import resolve_position_quantity_unit
from snapper.core.live_halt_risk import LIVE_HALT_CANCEL_KEY_PREFIX
from snapper.core.live_halt_risk import LIVE_HALT_ORDER_DECISION_TYPE
from snapper.core.live_halt_risk import LIVE_HALT_REFUSAL_CODES
from snapper.core.live_halt_risk import LIVE_HALT_SCOPE
from snapper.core.live_halt_risk import LIVE_HALT_STATE_LATCHED
from snapper.core.live_halt_risk import LIVE_HALT_STATE_RELEASED
from snapper.core.live_halt_risk import OrderExecution
from snapper.core.live_halt_risk import OrderKeepDecision
from snapper.core.live_halt_risk import PositionProduct
from snapper.core.live_halt_risk import on_step
from snapper.core.live_loss_risk import LIVE_LOSS_REFUSAL_CODES
from snapper.core.live_wallet_risk import WalletReservation
from snapper.core.live_wallet_risk import WalletTerminal
from snapper.core.live_wallet_risk import ended_evidence
from snapper.core.live_wallet_risk import wallet_decimal
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.live_wallet_inventory import OPERATOR_RELEASE_FACT
from snapper.data.live_wallet_inventory import WalletInventory
from snapper.data.live_wallet_inventory import is_operator_release_fact
from snapper.data.live_wallet_inventory import operator_releases
from snapper.data.models import Control
from snapper.data.models import Instrument
from snapper.data.models import InstrumentSpec
from snapper.data.models import LiveHaltLatch
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import Order
from snapper.data.models import Position
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.models import is_open_ended_version
from snapper.data.models import where_current_revision
from snapper.data.repository_types import TradeCommandRow
from snapper.infrastructure.exchanges.contracts import is_usable_venue_order_id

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

_FILL_EVENT: Final[str] = "fill_observed"
_TERMINAL_EVENT: Final[str] = "order_terminal"
_FILLED_STATUS: Final[str] = "filled"

_ACTIVE_SQLITE: Final[str] = "'9999-12-31 23:59:59.000000'"
_ACTIVE_POSTGRESQL: Final[str] = "'9999-12-31T23:59:59+00:00'"
"""The open-version sentinel as the partial index states it, per dialect."""

_QUANTITY_TOLERANCE: Final[Decimal] = Decimal("1e-9")
"""Rounding slack between float fill rows and the projected position."""

_READER_LOCK: Final[str] = "SELECT pg_advisory_xact_lock_shared(hashtext('snapper.live_halt'))"


class LiveHaltStateError(RuntimeError):
    """The durable latch is missing, ambiguous or holds an unknown state."""


class LiveHaltEvidenceError(RuntimeError):
    """Durable evidence needed by the latch is missing or ambiguous."""


OAUTH_LIVE_HALT_FENCE_PARAM: Final[str] = "oauth_live_halt_fence"


class LiveHaltCancelBlockedError(RuntimeError):
    """Raised inside a fenced write transaction when a live halt blocks a cancel."""

    def __init__(self, cap_type: str) -> None:
        """Store the live-halt risk code carried into ``CapsViolationError``."""
        super().__init__(cap_type)
        self.cap_type = cap_type


class PositionBehindFillsError(LiveHaltEvidenceError):
    """The live position projection has not yet consumed all durable fills."""


@dataclass(frozen=True, slots=True)
class LivePosition:
    """A signed live position and the last venue event its projection consumed."""

    quantity: Decimal
    consumed_event_id: int


@dataclass(frozen=True, slots=True)
class CashMarketEvidence:
    """Consistent position, product and per-order executed fill snapshot for one cash market."""

    position: Decimal
    consumed_event_id: int
    product: PositionProduct | None
    executed_by_client: dict[str, Decimal]


@dataclass(frozen=True, slots=True)
class OpenCashSell:
    """One open Kraken cash sell claiming base-asset inventory."""

    client_order_id: str
    instrument: str
    quantity: Decimal


@dataclass(frozen=True, slots=True)
class StoredOrderDecision:
    """Newest persisted keep, wait or cancel decision for one order in an episode."""

    target_command_public_id: str
    client_order_id: str
    decision: OrderKeepDecision
    reason: str
    wait_since: datetime | None
    decided_at: datetime


@dataclass(frozen=True, slots=True)
class SiblingScope:
    """The other orders that compete with one order for the same position.

    Attributes:
        wallet_public_id: Wallet that would place the order.
        market: Venue and native venue symbol of the order. Orders on every
            pair of its base asset compete.
        side: Order side.
        exclude_client_order_id: The order's own client id, when already stored.
        product: Cash custody or a margin position on the exact pair.
    """

    wallet_public_id: str
    market: tuple[str, str]
    side: str
    exclude_client_order_id: str | None
    product: PositionProduct = "cash"


@dataclass(frozen=True, slots=True)
class LatchedEpisode:
    """One stop, from its latch to its reset."""

    episode_id: str
    reason: str
    actor_kind: str
    actor: str
    latched_at: datetime
    active: bool


@dataclass(frozen=True, slots=True)
class LiveHaltState:
    """Current latch state.

    Attributes:
        latched: Whether exposure-increasing live orders are refused.
        episode_id: Current latch episode, or the last one after a reset.
            A reset must present it. None only before the first latch.
        reason: Reason recorded with the current version.
        actor_kind: Kind of actor that wrote that version.
        actor: Actor that wrote that version.
        latched_at: Start of the current latch episode, when latched.
        changed_at: Time the current version was written.
    """

    latched: bool
    episode_id: str | None
    reason: str
    actor_kind: str
    actor: str
    latched_at: datetime | None
    changed_at: datetime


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


def latch_state_from_row(row: LiveHaltLatch) -> LiveHaltState:
    """Project one latch version, refusing an unknown or incomplete state.

    Args:
        row: Open-ended latch version row.

    Returns:
        Projected current latch state.

    Raises:
        LiveHaltStateError: When the state is unknown or lacks episode fields.
    """
    if row.state not in (LIVE_HALT_STATE_LATCHED, LIVE_HALT_STATE_RELEASED):
        raise LiveHaltStateError(f"Unknown live halt latch state {row.state!r}")
    latched = row.state == LIVE_HALT_STATE_LATCHED
    if latched and (row.episode_id is None or row.latched_at is None):
        raise LiveHaltStateError("Latched version lacks its episode identity")
    return LiveHaltState(
        latched=latched,
        episode_id=row.episode_id,
        reason=row.reason,
        actor_kind=row.actor_kind,
        actor=row.actor,
        latched_at=row.latched_at,
        changed_at=row.timestamp,
    )


async def read_live_halt(session: AsyncSession) -> LiveHaltState:
    """Read the single open latch version.

    Args:
        session: Caller-owned session.

    Returns:
        The current state.

    Raises:
        LiveHaltStateError: When there is not exactly one open version, or its
            state is unknown. The migration seeds one released row, so a
            missing row is a fault and never reads as released.
    """
    rows = await open_latch_versions(session)
    if len(rows) != 1:
        raise LiveHaltStateError(f"Expected one open live halt latch version, found {len(rows)}")
    return latch_state_from_row(rows[0])


async def read_fenced_live_halt(session: AsyncSession) -> LiveHaltState:
    """Read the latch and hold it still until the caller's transaction ends.

    An order claim that commits in the same transaction is then ordered
    against every stop: either the claim commits first and the sweep sees it,
    or the stop commits first and this read sees it. PostgreSQL takes a shared
    advisory lock against the writer's exclusive one. SQLite callers already
    hold the database's single write reservation.

    Args:
        session: Caller-owned write transaction.

    Returns:
        The current state.
    """
    if session.get_bind().dialect.name == "postgresql":
        await session.execute(text(_READER_LOCK))
    return await read_live_halt(session)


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
        raise PositionBehindFillsError("Live position is behind its durable fills")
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
    position, booking them as the trader does: a row whose execution or trade
    id was already seen is a redelivery, and an id-less row merges with an
    earlier one of the same order, size and price. Every booked row must
    belong to exactly one stored order command, and those commands must agree
    on borrowing: no leverage is cash, any leverage is margin.

    Args:
        session: Caller-owned session.
        wallet_public_id: Wallet that holds the position.
        market: Venue and native venue symbol of the position.
        position: Signed position quantity.

    Returns:
        The product, or None when the fills are mixed, unattributed or do
        not add up to the position.
    """
    fills = (
        await session.scalars(
            select(VenueEvent).where(*_live_fills(wallet_public_id, market)).order_by(VenueEvent.id)
        )
    ).all()
    return await _fills_product(session, wallet_public_id, market, position, fills)


def _trader_booking(fills: Sequence[VenueEvent]) -> list[tuple[VenueEvent, bool]]:
    """Mark each fill row, oldest first, as booked or dropped by the trader's deduplication.

    This mirrors :meth:`TradeService.dedup_fill_events`, including its merge
    of id-less rows by order, size and price.
    """
    seen: set[str] = set()
    marked: list[tuple[VenueEvent, bool]] = []
    for fill in fills:
        keys = _fill_keys(fill) or (
            f"fallback-{fill.client_order_id}-{fill.fill_size}-{fill.fill_price}",
        )
        booked = not any(key in seen for key in keys)
        if booked:
            seen.update(keys)
        marked.append((fill, booked))
    return marked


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


async def committed_same_side_quantity(session: AsyncSession, scope: SiblingScope) -> Decimal:
    """Sum the full quantity of competing reservations and working legacy orders.

    Cash sales share base custody across pairs. Margin positions are pair
    specific. Until a reservation closes, its full sent or reserved quantity
    counts. Contradictions and unconfirmed operator releases can retain that
    claim after close. An order without a reservation claims while it works.

    Args:
        session: Caller-owned session.
        scope: Wallet, market and side of the order.

    Returns:
        The quantity claimed by the sibling orders.
    """
    wallet = str(UUID(scope.wallet_public_id))
    total = await _legacy_sibling_quantity(session, scope, wallet)
    if scope.market[0] != ExchangeEnum.KRAKEN:
        return total
    reservations = await WalletInventory(session, wallet).reservations()
    contradicted, unconfirmed = await wallet_reservation_claims(session, wallet)
    reservations.update(contradicted)
    reservations.update({item.client_id: item for item in unconfirmed})
    for client_id, reservation in reservations.items():
        terms = reservation.terms
        if (
            client_id != scope.exclude_client_order_id
            and terms.side == scope.side
            and _matches_sibling_product(scope, terms.instrument, terms.leverage)
        ):
            total += terms.quantity if reservation.send is None else reservation.send.quantity
    return total


async def _legacy_sibling_quantity(
    session: AsyncSession, scope: SiblingScope, wallet_id: str
) -> Decimal:
    """Sum current working commands that have no wallet reservation."""
    query = select(TradeCommand.instrument, TradeCommand.leverage, TradeCommand.quantity).where(
        *_open_intents(scope, session.get_bind().dialect.name),
        TradeCommand.status.notin_(TERMINAL_COMMAND_STATUSES),
        ~exists().where(
            LiveWalletReservation.wallet_id == wallet_id,
            LiveWalletReservation.client_id == TradeCommand.client_order_id,
        ),
    )
    if scope.exclude_client_order_id:
        query = query.where(TradeCommand.client_order_id != scope.exclude_client_order_id)
    if scope.product == "margin":
        query = query.where(TradeCommand.instrument == scope.market[1])
    else:
        base = native_base_asset(scope.market[1])
        query = query.where(TradeCommand.instrument.startswith(f"{base}-", autoescape=True))
    return sum(
        (
            Decimal(str(quantity))
            for instrument, leverage, quantity in await session.execute(query)
            if _matches_sibling_product(scope, instrument, leverage)
        ),
        Decimal(0),
    )


def _matches_sibling_product(scope: SiblingScope, instrument: str, leverage: int | None) -> bool:
    """Match cash by base custody and margin by exact native pair."""
    if scope.market[0] == ExchangeEnum.KRAKEN and (leverage is None) != (scope.product == "cash"):
        return False
    if scope.product == "margin":
        return instrument == scope.market[1]
    return native_base_asset(instrument) == native_base_asset(scope.market[1])


async def wallet_reservation_claims(
    session: AsyncSession, wallet_id: str
) -> tuple[dict[str, WalletReservation], list[WalletReservation]]:
    """Read full contradictory claims and operator releases still awaiting confirmation.

    Re-evaluate the evidence on every read so a fill that arrived during or
    after a close restores the claim without rewriting the append-only ledger.

    Args:
        session: Caller-owned session.
        wallet_id: Wallet whose claims are being checked.

    Returns:
        Contradictory claims by client ID and other unconfirmed releases.
    """
    releases = await operator_releases(session, wallet_id)
    conflicts = await _contradicted_orders(
        session, wallet_id, {wallet_id: _confirmed_release_ids(releases)}
    )
    reservations = await WalletInventory(session, wallet_id).reservations_by_client(
        [order.client_order_id for order in conflicts]
    )
    return (
        {client_id: replace(item, settled=False) for client_id, item in reservations.items()},
        [
            item
            for item, confirmed in releases
            if not confirmed and item.client_id not in reservations
        ],
    )


@dataclass(frozen=True, slots=True)
class ContradictedOrder:
    """A Kraken order whose durable fill events contradict Kraken's report.

    Its wallet reservation keeps its full claim pending reconciliation.

    Attributes:
        wallet_public_id: Wallet that placed it.
        client_order_id: Client order id.
        reported: Executed quantity Kraken reported.
        stated: Cumulative a durable event states, or None.
        shown: The most any durable fill row shows.
    """

    wallet_public_id: str
    client_order_id: str
    reported: Decimal
    stated: Decimal | None
    shown: Decimal


async def contradicted_orders(
    session: AsyncSession,
    *,
    wallet_id: str | None = None,
    since: datetime | None = None,
) -> list[ContradictedOrder]:
    """Find contradictory execution evidence even after the reservation closed.

    The pager reads every wallet within its paging horizon. Both paging and
    admission honor explicit account-lost overrides.

    Args:
        session: Caller-owned session.
        wallet_id: Wallet to scan, or None to scan every wallet.
        since: Optional lower bound for already-closed reservations without
            newer venue events. Unclosed reservations are always included.

    Returns:
        One contradiction per affected wallet and client order.
    """
    return await _contradicted_orders(session, wallet_id, {}, since=since)


async def _contradicted_orders(
    session: AsyncSession,
    wallet_id: str | None,
    confirmed_releases: dict[str, set[str]],
    *,
    since: datetime | None = None,
) -> list[ContradictedOrder]:
    """Scan contradictions and resolve incomplete reports using wallet confirmations."""
    rows = await _terminal_reports(session, wallet_id, since=since)
    clients_by_wallet: dict[str, set[str]] = defaultdict(set)
    for fact, _, _ in rows:
        clients_by_wallet[fact.wallet_id].add(fact.client_id)
    ended: dict[tuple[str, str], OrderExecution] = {}
    for wallet, clients in clients_by_wallet.items():
        found = await ended_executions(session, wallet, sorted(clients))
        ended |= {(wallet, client): execution for client, execution in found.items()}
    contradicted: dict[tuple[str, str], ContradictedOrder] = {}
    for fact, sent, operator_closed in rows:
        key = (fact.wallet_id, fact.client_id)
        execution = ended.get(key, OrderExecution(Decimal(0), None))
        if operator_closed and (fact.detail or {}).get("filled") is None:
            if await _incomplete_report_resolved(
                session, fact, sent, execution, confirmed_releases
            ):
                continue
        order = _contradiction(fact, sent, execution)
        if order is not None:
            contradicted.setdefault(key, order)
    return list(contradicted.values())


async def _incomplete_report_resolved(
    session: AsyncSession,
    fact: LiveWalletReservationFact,
    sent: str | None,
    execution: OrderExecution,
    confirmed_releases: dict[str, set[str]],
) -> bool:
    """Allow confirmation to clear missing data only when durable fills can agree."""
    wallet_id = fact.wallet_id
    if _fill_evidence_disagrees(fact.recorded_at, sent, execution):
        return False
    if wallet_id not in confirmed_releases:
        releases = await operator_releases(session, wallet_id)
        confirmed_releases[wallet_id] = _confirmed_release_ids(releases)
    return fact.client_id in confirmed_releases[wallet_id]


def _confirmed_release_ids(releases: list[tuple[WalletReservation, bool]]) -> set[str]:
    """Identify the released orders whose confirmations have been verified."""
    return {reservation.client_id for reservation, confirmed in releases if confirmed}


def _fill_evidence_disagrees(
    reported_at: datetime, sent: str | None, execution: OrderExecution
) -> bool:
    """Test an unstated report's durable evidence for an independent contradiction."""
    maximum = wallet_decimal(sent) if sent is not None else None
    stated = execution.cumulative
    if maximum is not None and stated is not None:
        try:
            if on_step(stated, execution.step) > on_step(maximum, execution.step):
                return True
        except InvalidOperation:
            return True
    comparison = stated if stated is not None else maximum
    if comparison is None:
        return not execution.executed.is_finite() or execution.executed < 0
    return ended_evidence(WalletTerminal(reported_at, comparison), execution) == "disagrees"


def _has_recent_contradiction_event(
    fact: type[LiveWalletReservationFact], since: datetime
) -> ColumnElement[bool]:
    """Check whether this reservation has a Kraken live fill/terminal event since ``since``.

    Leads with ``client_order_id`` and ``event_type`` so PostgreSQL and SQLite
    use ``ix_venue_events_cid_event_type`` instead of scanning all venue events.
    """
    return exists().where(
        VenueEvent.client_order_id == fact.client_id,
        VenueEvent.event_type.in_((_FILL_EVENT, _TERMINAL_EVENT)),
        cast(VenueEvent.wallet_public_id, String) == fact.wallet_id,
        VenueEvent.exchange == ExchangeEnum.KRAKEN.value,
        VenueEvent.mode == "live",
        VenueEvent.received_at >= since,
        where_current_revision(VenueEvent.known_to),
    )


async def _terminal_reports(
    session: AsyncSession,
    wallet_id: str | None,
    *,
    since: datetime | None = None,
) -> list[tuple[LiveWalletReservationFact, str | None, bool]]:
    """Read selected terminal reports and whether an operator closed each reservation."""
    fact = LiveWalletReservationFact
    closed, started, later_report = aliased(fact), aliased(fact), aliased(fact)
    unresolved_unusable = and_(
        fact.fact == "unusable_report",
        ~exists().where(
            later_report.wallet_id == fact.wallet_id,
            later_report.client_id == fact.client_id,
            or_(
                later_report.fact == "terminal",
                and_(
                    is_operator_release_fact(later_report),
                    later_report.detail["filled"].as_string().is_not(None),
                ),
            ),
        ),
    )
    query = (
        select(fact, started.detail["quantity"].as_string(), closed.client_id.is_not(None))
        .outerjoin(
            started,
            and_(
                started.wallet_id == fact.wallet_id,
                started.client_id == fact.client_id,
                started.fact == "started",
            ),
        )
        .outerjoin(
            closed,
            and_(
                closed.wallet_id == fact.wallet_id,
                closed.client_id == fact.client_id,
                is_operator_release_fact(closed),
            ),
        )
        .where(
            or_(
                fact.fact == "terminal",
                unresolved_unusable,
                and_(
                    fact.detail["filled"].as_string().is_not(None),
                    or_(
                        fact.fact == "unusable_report",
                        is_operator_release_fact(fact),
                    ),
                ),
            )
        )
        .where(closed.detail["venue"].as_string().is_distinct_from("account_unreachable"))
        .order_by(fact.recorded_at)
    )
    if wallet_id is not None:
        query = query.where(fact.wallet_id == wallet_id)
    if since is not None:
        any_closed = aliased(fact)
        has_any_closed = exists().where(
            any_closed.wallet_id == fact.wallet_id,
            any_closed.client_id == fact.client_id,
            any_closed.fact == "closed",
        )
        closed_recently = exists().where(
            any_closed.wallet_id == fact.wallet_id,
            any_closed.client_id == fact.client_id,
            any_closed.fact.in_(("closed", OPERATOR_RELEASE_FACT)),
            any_closed.recorded_at >= since,
        )
        query = query.where(
            or_(
                fact.recorded_at >= since,
                ~has_any_closed,
                closed_recently,
                _has_recent_contradiction_event(fact, since),
            )
        )
    return [
        (fact, sent, operator_closed)
        for fact, sent, operator_closed in await session.execute(query)
    ]


def _contradiction(
    fact: LiveWalletReservationFact, sent: str | None, execution: OrderExecution
) -> ContradictedOrder | None:
    """Recognize conflicting statements, excess executions and impossible terminal reports."""
    terminal = WalletTerminal(fact.recorded_at, _reported_quantity(fact))
    reported = terminal.filled
    oversized = sent is not None and reported.is_finite() and reported > wallet_decimal(sent)
    if not oversized and ended_evidence(terminal, execution) != "disagrees":
        return None
    try:
        stated = execution.conflicting_total(reported) if reported.is_finite() else None
    except InvalidOperation:
        stated = None
    shown = execution.executed
    if shown.is_finite() and shown >= 0:
        shown = max(shown, execution.floor)
    return ContradictedOrder(
        fact.wallet_id,
        fact.client_id,
        reported,
        execution.cumulative if stated is None else stated,
        shown,
    )


def _reported_quantity(fact: LiveWalletReservationFact) -> Decimal:
    """Preserve malformed terminal evidence as a contradiction that can be paged."""
    try:
        return Decimal(str((fact.detail or {}).get("filled")))
    except InvalidOperation:
        return Decimal("NaN")


def _open_intents(scope: SiblingScope, dialect: str) -> tuple[ColumnElement[bool], ...]:
    """Match the current live order intents of one wallet, venue and side.

    The terms repeat the predicate of the partial index
    ``ix_trade_commands_wallet_market_side`` as literals. A planner proves
    that a partial index applies only from constants, never from bound
    parameters, so the scan then reads the index and not the history.
    """
    exchange = scope.market[0]
    sentinel = _ACTIVE_POSTGRESQL if dialect == "postgresql" else _ACTIVE_SQLITE
    return (
        TradeCommand.wallet_public_id == scope.wallet_public_id,
        TradeCommand.exchange == exchange,
        TradeCommand.exchange != ExchangeEnum.PAPER.value,
        TradeCommand.side == scope.side,
        TradeCommand.known_to == literal_column(sentinel),
        TradeCommand.mode == literal_column("'live'"),
        TradeCommand.origin == literal_column("'live'"),
        TradeCommand.command_type.in_(
            [literal_column(f"'{kind}'") for kind in ORDER_COMMAND_TYPES]
        ),
    )


async def _lot_steps(
    session: AsyncSession, markets: set[tuple[str, str]]
) -> dict[tuple[str, str], Decimal]:
    """Read the venue's quantity step of each market from the instrument catalog.

    The catalog holds one current instrument and specification per venue and
    symbol. A market without a known precision has no step.
    """
    if not markets:
        return {}
    rows = await session.execute(
        select(Instrument.exchange, Symbol.native_symbol, InstrumentSpec.qty_decimals)
        .join(Symbol, Symbol.public_id == Instrument.symbol_public_id)
        .join(InstrumentSpec, InstrumentSpec.instrument_public_id == Instrument.public_id)
        .where(
            Instrument.exchange.in_({exchange for exchange, _ in markets}),
            Symbol.native_symbol.in_({native for _, native in markets}),
            InstrumentSpec.qty_decimals.is_not(None),
            InstrumentSpec.qty_decimals >= 0,
            where_current_revision(Instrument.known_to),
            where_current_revision(Symbol.known_to),
            where_current_revision(InstrumentSpec.known_to),
        )
    )
    return {
        (str(exchange), str(native)): Decimal(1).scaleb(-(decimals or 0))
        for exchange, native, decimals in rows
    }


def _distinct_fills(events: Sequence[VenueEvent]) -> list[VenueEvent]:
    """Drop fill rows whose execution or trade id was already seen, keeping the first.

    This is the identity of :meth:`TradeService.dedup_fill_events` for fills
    that carry an id. A fill without one is never merged with another here.
    """
    seen: set[str] = set()
    distinct: list[VenueEvent] = []
    for event in sorted(events, key=lambda item: item.id):
        keys = _fill_keys(event) if event.event_type == _FILL_EVENT else ()
        if any(key in seen for key in keys):
            continue
        seen.update(keys)
        distinct.append(event)
    return distinct


def _fill_keys(event: VenueEvent) -> tuple[str, ...]:
    """Return the execution and trade ids that identify a fill row."""
    return tuple(key for key in (event.exec_id, event.trade_id) if key)


def _executed(events: Sequence[VenueEvent]) -> Decimal:
    """Sum the gross size of the distinct identified fills of one order.

    A fill without an execution or trade id cannot be told apart from a
    redelivery, so it never reduces a claim.
    """
    fills = [event for event in _distinct_fills(events) if event.event_type == _FILL_EVENT]
    return sum((Decimal(str(e.fill_size or 0)) for e in fills if _fill_keys(e)), Decimal(0))


def _states_cumulative(event: VenueEvent) -> bool:
    """Return whether an event durably states the venue's final executed quantity."""
    if event.cum_fill_size is None:
        return False
    return event.event_type == _TERMINAL_EVENT or (
        event.event_type == _FILL_EVENT and event.status == _FILLED_STATUS
    )


async def ended_executions(
    session: AsyncSession, wallet_public_id: str, client_order_ids: Sequence[str]
) -> dict[str, OrderExecution]:
    """Read the durable execution evidence of ended Kraken orders for the send boundary.

    Every current fill event with an execution or trade id counts as seen,
    once, whether or not the position consumed it yet, because the send
    boundary compares with the account snapshot and not with the projection.

    Args:
        session: Caller-owned session.
        wallet_public_id: Wallet that placed the orders.
        client_order_ids: Client ids of the ended orders.

    Returns:
        Evidence keyed by client id, only for orders with at least one event.
    """
    if not client_order_ids:
        return {}
    rows = await session.execute(
        select(VenueEvent)
        .where(
            VenueEvent.wallet_public_id == wallet_public_id,
            VenueEvent.exchange == ExchangeEnum.KRAKEN.value,
            VenueEvent.mode == "live",
            VenueEvent.client_order_id.in_(client_order_ids),
            VenueEvent.event_type.in_((_FILL_EVENT, _TERMINAL_EVENT)),
            where_current_revision(VenueEvent.known_to),
        )
        .order_by(VenueEvent.id)
    )
    grouped: dict[str, list[VenueEvent]] = {}
    for event in rows.scalars():
        grouped.setdefault(str(event.client_order_id), []).append(event)
    markets = {(str(events[0].exchange), str(events[0].instrument)) for events in grouped.values()}
    steps = await _lot_steps(session, markets)
    return {
        client_id: _execution(events, steps.get((events[0].exchange, events[0].instrument)))
        for client_id, events in grouped.items()
    }


def _execution(events: Sequence[VenueEvent], step: Decimal | None = None) -> OrderExecution:
    """Fold one order's events into its identified executions, stated total and floor.

    The floor is the largest single fill size or cumulative on any fill row,
    with or without an id or a final status. The step is the instrument's
    quantity step, when the catalog knows it.
    """
    invalid = _invalid_execution_quantity(events)
    if invalid is not None:
        return OrderExecution(invalid, None)
    executed = _executed(events)
    reported = [Decimal(str(e.cum_fill_size)) for e in events if _states_cumulative(e)]
    shown = [
        Decimal(str(value))
        for event in events
        if event.event_type == _FILL_EVENT
        for value in (event.fill_size, event.cum_fill_size)
        if value is not None
    ]
    return OrderExecution(
        executed,
        max(reported) if reported else None,
        max(shown, default=executed),
        step,
        tuple(reported),
    )


def _invalid_execution_quantity(events: Sequence[VenueEvent]) -> Decimal | None:
    """Find invalid quantities before summing fills or comparing them on a lot step."""
    for event in events:
        for raw in (event.fill_size, event.cum_fill_size):
            if raw is not None:
                size = Decimal(str(raw))
                if not size.is_finite() or size < 0:
                    return size
    return None


def _live_order_filters() -> tuple[ColumnElement[bool], ...]:
    """Select current live order intents, excluding replay and cancel commands."""
    return (
        TradeCommand.command_type.in_(ORDER_COMMAND_TYPES),
        TradeCommand.exchange != ExchangeEnum.PAPER.value,
        TradeCommand.mode == "live",
        TradeCommand.origin == "live",
        where_current_revision(TradeCommand.known_to),
    )


def _accepted_fact_venue_id() -> ColumnElement[str | None]:
    """Read the Kraken wallet acknowledgement venue order ID for a command."""
    return (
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
    accepted_id = _accepted_fact_venue_id()
    local = TradeCommand.wallet_public_id == wallet
    rows = (
        await session.execute(
            select(TradeCommand, accepted_id.label("accepted_venue_id")).where(
                *_live_order_filters(),
                TradeCommand.exchange == exchange,
                TradeCommand.instrument == instrument,
                or_(
                    TradeCommand.exchange_order_id == venue_id,
                    accepted_id == venue_id,
                    and_(
                        local,
                        or_(
                            TradeCommand.client_order_id == client_id,
                            TradeCommand.venue_client_id == client_id,
                        ),
                    ),
                ),
            )
        )
    ).all()
    matches: list[tuple[tuple[bool, bool, bool], TradeCommand]] = []
    for command, accepted in rows:
        known = (
            command.exchange_order_id
            if is_usable_venue_order_id(command.exchange_order_id)
            else (accepted if is_usable_venue_order_id(accepted) else None)
        )
        if known == venue_id or (known is None and command.wallet_public_id == wallet):
            rank = (
                known is not None,
                command.wallet_public_id == wallet,
                command.status not in TERMINAL_COMMAND_STATUSES,
            )
            matches.append((rank, command))
    if not matches:
        return None
    matches.sort(key=lambda item: item[0], reverse=True)
    return matches[0][1]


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
    command_filters = (
        *_live_order_filters(),
        TradeCommand.public_id == target,
        TradeCommand.wallet_public_id == wallet,
        TradeCommand.client_order_id == client,
        TradeCommand.exchange == exchange,
        TradeCommand.instrument == instrument,
    )
    command = select(TradeCommand.exchange_order_id).where(
        *command_filters,
        TradeCommand.exchange_order_id.is_not(None),
    )
    accepted = select(_accepted_fact_venue_id()).where(*command_filters)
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
    candidates = {
        raw
        for raw in await session.scalars(command.union(accepted, events, orders))
        if is_usable_venue_order_id(raw)
    }
    if len(candidates) > 1:
        raise MultipleResultsFound(f"Multiple venue order IDs found for halt cancel {client}")
    return next(iter(candidates), None)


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
    """Return whether a stop cancelled or refused any of these orders or their flattens.

    The evidence is durable and outlives a reset, so an exposure the stop
    created is never flattened automatically later either. A refusal by the
    loss limit counts as a stop too: the second leg of a pair can be refused
    before the latch is set, and a person decides then, not an automatic
    flatten.

    Args:
        session: Caller-owned session.
        command_public_ids: Original order commands of one paired group.

    Returns:
        True when a sweep cancel targets one of the orders, or a halt or loss
        refusal ended one of them.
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
                TradeCommand.last_error.in_(LIVE_HALT_REFUSAL_CODES | LIVE_LOSS_REFUSAL_CODES),
            ),
        ),
    )
    return await session.scalar(evidence.limit(1)) is not None


async def cash_market_evidence(
    session: AsyncSession,
    wallet_public_id: str,
    instrument_public_id: str,
    market: tuple[str, str],
) -> CashMarketEvidence:
    """Read the position first and durable fills after it for cash-sell keep decisions.

    Reading the projected position before the fill rows ensures any fill that
    arrives concurrently trips :class:`PositionBehindFillsError` rather than
    being subtracted from a position that has not consumed it yet.

    Args:
        session: Caller-owned session.
        wallet_public_id: Wallet holding the position.
        instrument_public_id: Instrument public id of ``market``.
        market: Venue and native venue symbol.

    Returns:
        Consistent position, product attribution and gross executed totals per client id.

    Raises:
        LiveHaltEvidenceError: When multiple active position rows exist.
        PositionBehindFillsError: When any durable fill is newer than the projection.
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
    fills = (
        await session.scalars(
            select(VenueEvent).where(*_live_fills(wallet_public_id, market)).order_by(VenueEvent.id)
        )
    ).all()
    consumed = rows[0].source_venue_event_id or 0 if rows else 0
    newest_fill = fills[-1].id if fills else 0
    if newest_fill > consumed:
        raise PositionBehindFillsError("Live position is behind its durable fills")
    position = Decimal(str(rows[0].quantity)) if rows else Decimal(0)
    product = await _fills_product(session, wallet_public_id, market, position, fills)
    grouped: dict[str, list[VenueEvent]] = defaultdict(list)
    for fill in fills:
        if fill.client_order_id:
            grouped[str(fill.client_order_id)].append(fill)
    executed_by_client = {
        client_id: _executed(order_fills) for client_id, order_fills in grouped.items()
    }
    return CashMarketEvidence(position, consumed, product, executed_by_client)


async def _fills_product(
    session: AsyncSession,
    wallet_public_id: str,
    market: tuple[str, str],
    position: Decimal,
    fills: Sequence[VenueEvent],
) -> PositionProduct | None:
    """Attribute ``position`` from an already-loaded sequence of durable fills."""
    remaining = position
    cycle: set[str | None] = set()
    base = native_base_asset(market[1])
    unit = resolve_position_quantity_unit(market[0])
    for fill, booked in reversed(_trader_booking(fills)):
        if abs(remaining) <= _QUANTITY_TOLERANCE:
            break
        direction = (fill.side or "").lower()
        if direction not in ("buy", "sell"):
            return None
        signed = Decimal(
            str(
                booked_signed_quantity(
                    direction, fill.fill_size or 0.0, fill.fee or 0.0, fill.fee_asset, base, unit
                )
            )
        )
        if booked:
            remaining -= signed
            cycle.add(fill.client_order_id)
    if abs(remaining) > _QUANTITY_TOLERANCE or None in cycle:
        return None
    return await _commands_product(session, wallet_public_id, market, cycle)


async def open_cash_sells(
    session: AsyncSession, wallet_public_id: str, base_asset: str
) -> list[OpenCashSell]:
    """List every open Kraken cash sell claiming ``base_asset`` individually.

    Includes open wallet reservations, contradicted and unconfirmed operator
    releases, and legacy working commands without reservations, so callers can
    exclude orders cancelled by the current stop without losing claims from
    unsettled exits or reductions admitted under the stop.

    Args:
        session: Caller-owned session.
        wallet_public_id: Wallet whose base custody is shared across pairs.
        base_asset: Base currency code, such as ``BTC``.

    Returns:
        Individual open cash sell claims keyed by client order id.
    """
    wallet = str(UUID(wallet_public_id))
    scope = SiblingScope(
        wallet_public_id, (ExchangeEnum.KRAKEN.value, f"{base_asset}-USD"), "sell", None, "cash"
    )
    claims: dict[str, OpenCashSell] = {}
    reservations = await WalletInventory(session, wallet).reservations()
    contradicted, unconfirmed = await wallet_reservation_claims(session, wallet)
    reservations.update(contradicted)
    reservations.update({item.client_id: item for item in unconfirmed})
    for client_id, reservation in reservations.items():
        terms = reservation.terms
        if (
            terms.side == "sell"
            and terms.leverage is None
            and native_base_asset(terms.instrument) == base_asset
        ):
            quantity = terms.quantity if reservation.send is None else reservation.send.quantity
            claims[client_id] = OpenCashSell(client_id, terms.instrument, quantity)
    query = select(
        TradeCommand.client_order_id,
        TradeCommand.instrument,
        TradeCommand.leverage,
        TradeCommand.quantity,
    ).where(
        *_open_intents(scope, session.get_bind().dialect.name),
        TradeCommand.status.notin_(TERMINAL_COMMAND_STATUSES),
        TradeCommand.instrument.startswith(f"{base_asset}-", autoescape=True),
        ~exists().where(
            LiveWalletReservation.wallet_id == wallet,
            LiveWalletReservation.client_id == TradeCommand.client_order_id,
        ),
    )
    for client_id, instrument, leverage, raw_quantity in await session.execute(query):
        if leverage is None and native_base_asset(instrument) == base_asset:
            claims[str(client_id)] = OpenCashSell(
                str(client_id), str(instrument), Decimal(str(raw_quantity))
            )
    return list(claims.values())


async def latest_order_decisions(
    session: AsyncSession, episode_id: str
) -> dict[str, StoredOrderDecision]:
    """Read the newest persisted keep, wait or cancel decision per order in an episode.

    Uses the indexed ``(client_public_id, message_type, id)`` control rows so
    the sweep, status, alerts and reset agree and wait deadlines survive restarts.

    Args:
        session: Caller-owned session.
        episode_id: Active or historical stop episode id.

    Returns:
        Newest valid decision keyed by ``target_command_public_id``.
    """
    rows = await session.execute(
        select(Control.payload, Control.timestamp)
        .where(
            Control.client_public_id == episode_id,
            Control.message_type == LIVE_HALT_ORDER_DECISION_TYPE,
        )
        .order_by(Control.id)
    )
    latest: dict[str, StoredOrderDecision] = {}
    for payload, timestamp in rows:
        parsed = _parse_order_decision(payload, timestamp)
        if parsed is not None:
            latest[parsed.target_command_public_id] = parsed
    return latest


async def revoked_kept_order_decisions(
    session: AsyncSession, episode_id: str
) -> dict[str, StoredOrderDecision]:
    """Return latest ``cancel`` decisions for orders previously marked ``keep`` in an episode.

    Args:
        session: Caller-owned session.
        episode_id: Active or historical stop episode id.

    Returns:
        Newest ``cancel`` decision keyed by ``target_command_public_id`` for each
        order that was kept earlier in ``episode_id`` and later cancelled.
    """
    rows = await session.execute(
        select(Control.payload, Control.timestamp)
        .where(
            Control.client_public_id == episode_id,
            Control.message_type == LIVE_HALT_ORDER_DECISION_TYPE,
        )
        .order_by(Control.id)
    )
    ever_kept: set[str] = set()
    latest: dict[str, StoredOrderDecision] = {}
    for payload, timestamp in rows:
        parsed = _parse_order_decision(payload, timestamp)
        if parsed is None:
            continue
        target_id = parsed.target_command_public_id
        if parsed.decision == "keep":
            ever_kept.add(target_id)
        latest[target_id] = parsed
    return {
        target_id: decision
        for target_id, decision in latest.items()
        if target_id in ever_kept and decision.decision == "cancel"
    }


def _parse_order_decision(payload: str | None, timestamp: datetime) -> StoredOrderDecision | None:
    """Decode one ``live-halt-order-decision`` control payload safely."""
    try:
        data = json.loads(payload or "")
    except ValueError:
        logger.warning("Ignoring malformed live-halt-order-decision payload")
        return None
    if not isinstance(data, dict):
        return None
    target_id = data.get("target_command_public_id")
    client_id = data.get("client_order_id")
    decision = data.get("decision")
    reason = data.get("reason")
    if (
        not isinstance(target_id, str)
        or not target_id
        or not isinstance(client_id, str)
        or decision not in ("keep", "cancel", "wait")
        or not isinstance(reason, str)
    ):
        return None
    raw_wait = data.get("wait_since")
    wait_since: datetime | None = None
    if raw_wait is not None:
        if not isinstance(raw_wait, str):
            return None
        try:
            wait_since = datetime.fromisoformat(raw_wait)
        except ValueError:
            return None
        if wait_since.utcoffset() is None:
            return None
    return StoredOrderDecision(
        target_command_public_id=target_id,
        client_order_id=client_id,
        decision=typing_cast(OrderKeepDecision, decision),
        reason=reason,
        wait_since=wait_since,
        decided_at=timestamp,
    )
