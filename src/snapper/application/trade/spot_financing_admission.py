"""Fail-closed cash/margin financing admission for live Kraken Spot shards.

Kraken Spot keeps cash inventory and margin positions in separate exchange
pools, while Snapper nets one live shard per ``(wallet, instrument)``. Mixing
cash and leveraged fills on the same open pool forces reconciliation quarantine
after a fill has already landed on the venue. This module blocks any order that
would conflict with the shard's open position pool, unproven or conflicted pool
financing, or already-open orders on the same shard before the command is
committed and again right before the venue send.
"""

import math
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Final
from typing import Literal
from typing import NoReturn

from loguru import logger
from sqlalchemy import and_
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio.cash_fill_log import CashFillLog
from snapper.application.portfolio.cash_fill_log import CashFillTerms
from snapper.application.portfolio.cash_fill_log import place_cash_fill
from snapper.application.portfolio.fill_booking import FLAT_POSITION_TOLERANCE
from snapper.application.portfolio.fill_booking import AmbiguousSpotFinancingError
from snapper.application.portfolio.fill_booking import SpotFillFinancing
from snapper.application.portfolio.fill_booking import SpotPoolFinancing
from snapper.application.portfolio.fill_booking import booked_signed_quantity
from snapper.application.portfolio.fill_booking import fill_window
from snapper.application.portfolio.fill_booking import native_base_asset
from snapper.application.portfolio.fill_booking import next_spot_pool_financing
from snapper.application.portfolio.fill_booking import resolve_effective_signed_quantity
from snapper.application.portfolio.fill_booking import resolve_position_quantity_unit
from snapper.application.portfolio.fill_booking import spot_pool_before_fill
from snapper.application.portfolio.fill_booking import validate_spot_pool_financing
from snapper.application.trade.command_request import parse_shard_key
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.core.live_halt_risk import PositionProduct
from snapper.core.live_halt_risk import ReductionEvidence
from snapper.core.live_halt_risk import reduction_verdict
from snapper.core.live_wallet_risk import LIVE_SPOT_FINANCING_CONFLICT
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import WalletReservation
from snapper.core.types import ExchangeEnum
from snapper.data.live_halt_store import TERMINAL_COMMAND_STATUSES
from snapper.data.live_halt_store import SiblingScope
from snapper.data.live_halt_store import committed_same_side_quantity
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import Position
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import TradeProjectionCheckpoint
from snapper.data.models import VenueEvent
from snapper.data.models import where_current_revision

type _FinancingState = Literal["spot", "margin", "unknown", "conflict"]
type _PoolState = Literal["flat", "spot", "margin", "unknown", "conflict"]
type _FillScope = tuple[str, str, str, str]

_FILL_EVENT: Final[str] = "fill_observed"
_OPEN_COMMAND_TYPES: Final[tuple[str, ...]] = ("create", "submit", "replace")
_WITNESS_COMMAND_TYPES: Final[tuple[str, ...]] = ("create", "submit")
_TERMINAL_ORDER_STATUSES: Final[frozenset[str]] = frozenset(
    {"closed", "canceled", "expired", "filled"}
)


@dataclass(frozen=True, slots=True)
class SpotFinancingContext:
    """Wallet reservations and venue open-order evidence read under the wallet fence.

    Attributes:
        reservations: Active, contradicted, and unconfirmed sibling reservations.
        evidence: Account snapshot evidence including open venue orders.
        contradicted_ids: Client order IDs whose zero-fill terminal reports were
            contradicted by durable fill events.
    """

    reservations: Sequence[WalletReservation]
    evidence: WalletEvidence
    contradicted_ids: frozenset[str] = frozenset()


@dataclass(frozen=True, slots=True)
class _FillWitness:
    """Durable financing witness loaded from a current Order or TradeCommand."""

    client_order_id: str | None
    command_public_id: str | None
    wallet_public_id: str
    exchange: str | None
    instrument: str | None
    mode: str
    leverage: int | None


@dataclass(frozen=True, slots=True)
class _ProjectionSnapshot:
    """One durable position or checkpoint projection with its fill watermark."""

    quantity: float
    watermark: int


@dataclass(frozen=True, slots=True)
class _PoolSnapshot:
    """Resolved financing state and signed quantity of the shard's open pool."""

    state: _PoolState
    quantity: Decimal


async def require_spot_financing_admission(
    store: LiveWalletStore,
    client_id: str,
    terms: WalletOrderTerms,
    context: SpotFinancingContext,
) -> None:
    """Refuse Kraken Spot orders that conflict with shard pool or open-order financing.

    Pure reductions of a proven, matching-financing pool (a cash sell within the
    proven cash long, or a ``reduce_only`` leveraged order within the proven
    margin position after already-claimed exits) remain admitted even when an
    unrelated opposite-financing order is open on the pair. New or flipping
    exposure keeps the full pool-and-sibling check, and an ``unknown`` or
    conflicting pool refuses every order including exits.

    Args:
        store: Fenced live wallet store owning the admission transaction.
        client_id: Client order ID of the order being admitted or claimed.
        terms: Exact order terms including native symbol and optional leverage.
        context: Sibling wallet reservations and venue open-order snapshot.

    Raises:
        LiveSubmitRefusalError: With ``live_spot_financing_conflict`` when the
            order mixes cash and margin on the shard or the shard's pool
            financing is unknown or conflicting, or
            ``live_wallet_exposure_unverifiable`` when the Kraken instrument
            identity is missing or ambiguous.
    """
    requested = _order_financing(terms.leverage)
    if requested == "conflict":
        raise LiveSubmitRefusalError(LIVE_SPOT_FINANCING_CONFLICT)

    native_symbol = terms.instrument
    instrument_id = await _resolve_kraken_instrument_id(store.session, native_symbol)
    pool = _pool_before_order(
        await _shard_pool_state(store.session, store.wallet_id, instrument_id, native_symbol),
        requested,
    )
    if pool.state in ("unknown", "conflict") or (pool.state != "flat" and pool.state != requested):
        _refuse(requested, client_id, native_symbol, [pool.state])
    if pool.state == requested and await _is_proven_pool_reduction(
        store, client_id, terms, context, pool
    ):
        return

    constraints: set[_FinancingState] = set()
    if pool.state != "flat":
        constraints.add(pool.state)
    constraints.update(_reservation_states(context, native_symbol, client_id))
    constraints.update(_venue_order_states(context.evidence, native_symbol, client_id))
    constraints.update(
        await _open_db_order_states(
            store.session, store.wallet_id, instrument_id, native_symbol, client_id
        )
    )
    if constraints and constraints != {requested}:
        _refuse(requested, client_id, native_symbol, sorted(constraints))


def _pool_before_order(pool: _PoolSnapshot, requested: Literal["spot", "margin"]) -> _PoolSnapshot:
    """Treat dust that the order's own fill would supersede as a flat pool.

    Admission must agree with fill booking: a remainder of one venue step does
    not block the other proven financing, because the resulting fill starts a
    new cycle from flat.

    Args:
        pool: Resolved pool of the shard.
        requested: Financing of the order being admitted.

    Returns:
        A flat pool when the order's fill would supersede the remainder,
        otherwise ``pool`` unchanged.
    """
    if pool.state != "spot" and pool.state != "margin":
        return pool
    _, financing = spot_pool_before_fill(
        ExchangeEnum.KRAKEN, float(pool.quantity), pool.state, requested
    )
    return pool if financing is not None else _PoolSnapshot("flat", Decimal(0))


def _refuse(
    requested: Literal["spot", "margin"],
    client_id: str,
    native_symbol: str,
    constraints: list[str],
) -> NoReturn:
    """Log the financing conflict context and raise the stable refusal error."""
    logger.warning(
        "Refusing Kraken Spot {} order {} on {}: shard financing constraints={}",
        requested,
        client_id,
        native_symbol,
        constraints,
    )
    raise LiveSubmitRefusalError(LIVE_SPOT_FINANCING_CONFLICT)


async def _is_proven_pool_reduction(
    store: LiveWalletStore,
    client_id: str,
    terms: WalletOrderTerms,
    context: SpotFinancingContext,
    pool: _PoolSnapshot,
) -> bool:
    """Return whether ``terms`` strictly reduces a proven matching-financing pool."""
    if pool.state == "spot":
        if terms.side != "sell":
            return False
        product: PositionProduct = "cash"
    else:
        if not terms.reduce_only:
            return False
        product = "margin"
    claimed = await _claimed_same_side_exits(store, client_id, terms, context, product)
    evidence = ReductionEvidence(
        position=pool.quantity,
        product=product,
        committed_same_side=claimed,
    )
    return reduction_verdict(terms.side, terms.quantity, product, evidence) == "reduces"


async def _claimed_same_side_exits(
    store: LiveWalletStore,
    client_id: str,
    terms: WalletOrderTerms,
    context: SpotFinancingContext,
    product: PositionProduct,
) -> Decimal:
    """Sum same-side exit quantities already claimed by siblings and unreserved venue orders."""
    scope = SiblingScope(
        store.wallet_id,
        (ExchangeEnum.KRAKEN.value, terms.instrument),
        terms.side,
        client_id,
        product=product,
    )
    committed = await committed_same_side_quantity(store.session, scope)
    expected_financing: Literal["spot", "margin"] = "spot" if product == "cash" else "margin"
    unreserved_venue = sum(
        (
            max(Decimal(0), order.terms.quantity - order.filled)
            for order in context.evidence.orders
            if order.client_id != client_id
            and order.terms.instrument == terms.instrument
            and order.terms.side == terms.side
            and _order_financing(order.terms.leverage) == expected_financing
            and not any(res.holds(order) for res in context.reservations)
        ),
        Decimal(0),
    )
    return committed + unreserved_venue


def _order_financing(leverage: int | None) -> Literal["spot", "margin", "conflict"]:
    """Classify an order's financing mode from its explicit leverage field."""
    if leverage is None:
        return "spot"
    if type(leverage) is int and leverage > 0:
        return "margin"
    return "conflict"


async def _resolve_kraken_instrument_id(session: AsyncSession, native_symbol: str) -> str:
    """Resolve the unique active Kraken instrument public ID for ``native_symbol``."""
    rows = (
        await session.scalars(
            select(Instrument.public_id)
            .join(
                Symbol,
                and_(
                    Instrument.symbol_public_id == Symbol.public_id,
                    where_current_revision(Symbol.known_to),
                ),
            )
            .where(
                Instrument.exchange == ExchangeEnum.KRAKEN.value,
                Symbol.native_symbol == native_symbol,
                where_current_revision(Instrument.known_to),
            )
        )
    ).all()
    if len(rows) != 1:
        raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE)
    return str(rows[0])


def _reservation_states(
    context: SpotFinancingContext,
    native_symbol: str,
    exclude_client_id: str,
) -> set[_FinancingState]:
    """Collect financing modes of sibling reservations that can still affect the shard."""
    states: set[_FinancingState] = set()
    for item in context.reservations:
        if item.client_id == exclude_client_id or item.terms.instrument != native_symbol:
            continue
        if (
            item.terminal is not None
            and item.terminal.filled == 0
            and item.client_id not in context.contradicted_ids
        ):
            continue
        states.add(_order_financing(item.terms.leverage))
    return states


def _venue_order_states(
    evidence: WalletEvidence,
    native_symbol: str,
    exclude_client_id: str,
) -> set[_FinancingState]:
    """Collect financing modes of open venue orders on the same native pair."""
    return {
        _order_financing(order.terms.leverage)
        for order in evidence.orders
        if order.terms.instrument == native_symbol and order.client_id != exclude_client_id
    }


async def _open_db_order_states(
    session: AsyncSession,
    wallet_id: str,
    instrument_id: str,
    native_symbol: str,
    exclude_client_id: str,
) -> set[_FinancingState]:
    """Collect financing modes of open live commands and orders persisted on the shard."""
    cmd_leverages = (
        await session.scalars(
            select(TradeCommand.leverage).where(
                TradeCommand.wallet_public_id == wallet_id,
                TradeCommand.exchange == ExchangeEnum.KRAKEN.value,
                TradeCommand.instrument == native_symbol,
                TradeCommand.mode == "live",
                TradeCommand.origin == "live",
                TradeCommand.command_type.in_(_OPEN_COMMAND_TYPES),
                TradeCommand.status.notin_(TERMINAL_COMMAND_STATUSES),
                TradeCommand.client_order_id != exclude_client_id,
                where_current_revision(TradeCommand.known_to),
            )
        )
    ).all()
    order_leverages = (
        await session.scalars(
            select(Order.leverage).where(
                Order.wallet_public_id == wallet_id,
                Order.instrument_public_id == instrument_id,
                Order.mode == "live",
                Order.status.notin_(_TERMINAL_ORDER_STATUSES),
                or_(Order.client_order_id.is_(None), Order.client_order_id != exclude_client_id),
                where_current_revision(Order.known_to),
            )
        )
    ).all()
    return {_order_financing(leverage) for leverage in (*cmd_leverages, *order_leverages)}


async def shard_pool_financing_state(
    session: AsyncSession,
    wallet_id: str,
    instrument_id: str,
    native_symbol: str,
) -> tuple[_PoolState, Decimal]:
    """Return the active Kraken Spot pool financing state and signed quantity.

    Args:
        session: Caller-owned session inside the wallet admission transaction.
        wallet_id: Canonical live wallet public ID.
        instrument_id: Active Kraken instrument public ID.
        native_symbol: Canonical native ``BASE-QUOTE`` symbol.

    Returns:
        Tuple of resolved pool state (``flat``, ``spot``, ``margin``,
        ``unknown``, or ``conflict``) and signed replayed quantity.
    """
    pool = await _shard_pool_state(session, wallet_id, instrument_id, native_symbol)
    return pool.state, pool.quantity


async def _shard_pool_state(
    session: AsyncSession,
    wallet_id: str,
    instrument_id: str,
    native_symbol: str,
) -> _PoolSnapshot:
    """Resolve the active financing state and signed quantity of the shard's open pool."""
    fills = (
        await session.scalars(
            select(VenueEvent)
            .where(
                VenueEvent.wallet_public_id == wallet_id,
                VenueEvent.exchange == ExchangeEnum.KRAKEN.value,
                VenueEvent.instrument == native_symbol,
                VenueEvent.mode == "live",
                VenueEvent.event_type == _FILL_EVENT,
                where_current_revision(VenueEvent.known_to),
            )
            .order_by(VenueEvent.id)
        )
    ).all()
    projections = await _load_projections(session, wallet_id, instrument_id, native_symbol)
    if projections is None:
        return _PoolSnapshot("conflict", Decimal(0))
    if not fills:
        return _pool_state_without_fills(projections)
    witnesses = await _load_fill_witnesses(
        session,
        {fill.client_order_id for fill in fills if fill.client_order_id},
        {fill.command_public_id for fill in fills if fill.command_public_id},
    )
    scope: _FillScope = (wallet_id, ExchangeEnum.KRAKEN.value, native_symbol, "live")
    replayed_qty, replayed_state = _replay_fills(fills, witnesses, scope)
    if replayed_state == "conflict":
        return _PoolSnapshot("conflict", Decimal(0))
    reconciled = _reconcile_fills_with_projections(
        replayed_qty, replayed_state, fills[-1].id, projections
    )
    quantity = Decimal(str(replayed_qty)) if reconciled in ("spot", "margin") else Decimal(0)
    return _PoolSnapshot(reconciled, quantity)


def _checkpoint_matches_shard(shard_key: str, native_symbol: str) -> bool:
    """Return whether a persisted shard key targets this live Kraken Spot pair."""
    parsed = parse_shard_key(shard_key)
    return parsed is not None and parsed[:3] == (
        ExchangeEnum.KRAKEN.value,
        native_symbol,
        "live",
    )


async def _load_projections(
    session: AsyncSession,
    wallet_id: str,
    instrument_id: str,
    native_symbol: str,
) -> list[_ProjectionSnapshot] | None:
    """Load current Position and TradeProjectionCheckpoint snapshots, or None on fault."""
    positions = (
        await session.scalars(
            select(Position).where(
                Position.wallet_public_id == wallet_id,
                Position.instrument_public_id == instrument_id,
                Position.mode == "live",
                where_current_revision(Position.known_to),
            )
        )
    ).all()
    wallet_checkpoints = (
        await session.scalars(
            select(TradeProjectionCheckpoint).where(
                TradeProjectionCheckpoint.wallet_public_id == wallet_id,
                where_current_revision(TradeProjectionCheckpoint.known_to),
            )
        )
    ).all()
    checkpoints = [
        cp for cp in wallet_checkpoints if _checkpoint_matches_shard(cp.shard_key, native_symbol)
    ]
    if len(positions) > 1 or len(checkpoints) > 1:
        return None
    snapshots: list[_ProjectionSnapshot] = []
    if positions:
        qty = float(positions[0].quantity)
        if not math.isfinite(qty):
            return None
        snapshots.append(_ProjectionSnapshot(qty, positions[0].source_venue_event_id or 0))
    if checkpoints:
        qty = float(checkpoints[0].position_qty)
        if not math.isfinite(qty):
            return None
        snapshots.append(_ProjectionSnapshot(qty, checkpoints[0].last_venue_event_id or 0))
    return snapshots


def _pool_state_without_fills(projections: Sequence[_ProjectionSnapshot]) -> _PoolSnapshot:
    """Infer pool state when no durable fill events exist on the shard."""
    non_flat = [
        snap.quantity for snap in projections if abs(snap.quantity) >= FLAT_POSITION_TOLERANCE
    ]
    if not non_flat:
        return _PoolSnapshot("flat", Decimal(0))
    if len(non_flat) != len(projections) or len({qty > 0.0 for qty in non_flat}) > 1:
        return _PoolSnapshot("conflict", Decimal(0))
    if non_flat[0] <= -FLAT_POSITION_TOLERANCE:
        return _PoolSnapshot("margin", Decimal(str(non_flat[0])))
    return _PoolSnapshot("unknown", Decimal(0))


def _reconcile_fills_with_projections(
    replayed_qty: float,
    replayed_state: _PoolState,
    max_fill_id: int,
    projections: Sequence[_ProjectionSnapshot],
) -> _PoolState:
    """Fail closed when an up-to-date projection contradicts the durable fill replay."""
    for snap in projections:
        if snap.watermark < max_fill_id or abs(snap.quantity) < FLAT_POSITION_TOLERANCE:
            continue
        if replayed_state == "flat" or (snap.quantity > 0.0) != (replayed_qty > 0.0):
            return "conflict"
    return replayed_state


async def _load_fill_witnesses(
    session: AsyncSession,
    client_ids: set[str],
    command_ids: set[str],
) -> list[_FillWitness]:
    """Load current Order and TradeCommand financing witnesses for fill events."""
    if not client_ids and not command_ids:
        return []
    commands = await _load_command_witnesses(session, client_ids, command_ids)
    derived_client_ids = {
        item.client_order_id
        for item in commands
        if item.client_order_id and item.client_order_id not in client_ids
    }
    all_client_ids = client_ids | derived_client_ids
    if derived_client_ids:
        commands = await _load_command_witnesses(session, all_client_ids, command_ids)
    orders = await _load_order_witnesses(session, all_client_ids)
    return [*orders, *commands]


async def _load_command_witnesses(
    session: AsyncSession,
    client_ids: set[str],
    command_ids: set[str],
) -> list[_FillWitness]:
    """Load active order-creation TradeCommand rows matching client or command IDs."""
    predicates = []
    if client_ids:
        predicates.append(TradeCommand.client_order_id.in_(client_ids))
    if command_ids:
        predicates.append(TradeCommand.public_id.in_(command_ids))
    rows = (
        await session.scalars(
            select(TradeCommand).where(
                or_(*predicates),
                TradeCommand.command_type.in_(_WITNESS_COMMAND_TYPES),
                where_current_revision(TradeCommand.known_to),
            )
        )
    ).all()
    return [
        _FillWitness(
            client_order_id=row.client_order_id,
            command_public_id=row.public_id,
            wallet_public_id=row.wallet_public_id,
            exchange=row.exchange,
            instrument=row.instrument,
            mode=row.mode,
            leverage=row.leverage,
        )
        for row in rows
    ]


async def _load_order_witnesses(
    session: AsyncSession,
    client_ids: set[str],
) -> list[_FillWitness]:
    """Load active Order rows with their venue and native symbol for client IDs."""
    if not client_ids:
        return []
    rows = (
        await session.execute(
            select(Order, Instrument.exchange, Symbol.native_symbol)
            .outerjoin(
                Instrument,
                and_(
                    Instrument.public_id == Order.instrument_public_id,
                    where_current_revision(Instrument.known_to),
                ),
            )
            .outerjoin(
                Symbol,
                and_(
                    Symbol.public_id == Instrument.symbol_public_id,
                    where_current_revision(Symbol.known_to),
                ),
            )
            .where(
                Order.client_order_id.in_(client_ids),
                where_current_revision(Order.known_to),
            )
        )
    ).all()
    return [
        _FillWitness(
            client_order_id=order.client_order_id,
            command_public_id=None,
            wallet_public_id=order.wallet_public_id,
            exchange=exchange,
            instrument=native_symbol,
            mode=order.mode,
            leverage=order.leverage,
        )
        for order, exchange, native_symbol in rows
    ]


def _resolve_fill_client_id(
    fill: VenueEvent,
    witnesses: Sequence[_FillWitness],
) -> tuple[Literal["ok", "unknown", "conflict"], str | None]:
    """Resolve the explicit or command-derived client order ID for one fill."""
    if fill.client_order_id:
        return "ok", fill.client_order_id
    if not fill.command_public_id:
        return "unknown", None
    matches = [item for item in witnesses if item.command_public_id == fill.command_public_id]
    if not matches:
        return "unknown", None
    if len(matches) != 1 or not matches[0].client_order_id:
        return "conflict", None
    return "ok", matches[0].client_order_id


def _classify_fill(
    fill: VenueEvent,
    witnesses: Sequence[_FillWitness],
    scope: _FillScope,
) -> SpotFillFinancing:
    """Require all matching witnesses for one fill to agree on scope and exact leverage."""
    status, client_id = _resolve_fill_client_id(fill, witnesses)
    if status != "ok":
        return status
    command_id = fill.command_public_id
    matches = [
        item
        for item in witnesses
        if item.client_order_id == client_id
        or (command_id is not None and item.command_public_id == command_id)
    ]
    if not matches:
        return "unknown"
    if not all(_witness_matches_scope(item, client_id, command_id, scope) for item in matches):
        return "conflict"
    command_ids = {item.command_public_id for item in matches if item.command_public_id}
    if len(command_ids) > 1 or (command_id is not None and not command_ids):
        return "conflict"
    leverages = {item.leverage for item in matches}
    if len(leverages) != 1:
        return "conflict"
    return _order_financing(next(iter(leverages)))


def _witness_matches_scope(
    witness: _FillWitness,
    client_id: str | None,
    command_id: str | None,
    scope: _FillScope,
) -> bool:
    """Return whether one witness belongs to the exact live shard scope and order identity."""
    return (
        (witness.wallet_public_id, witness.exchange, witness.instrument, witness.mode) == scope
        and witness.client_order_id == client_id
        and (
            command_id is None
            or witness.command_public_id is None
            or witness.command_public_id == command_id
        )
    )


def _dedup_fills(fills: Sequence[VenueEvent]) -> list[VenueEvent]:
    """Drop redelivered fill events after checking their time witnesses."""
    seen: set[str] = set()
    witnesses: dict[str, tuple[bool, datetime]] = {}
    booked: list[VenueEvent] = []
    for fill in fills:
        keys = tuple(key for key in (fill.exec_id, fill.trade_id) if key) or (
            f"fallback-{fill.client_order_id}-{fill.fill_size}-{fill.fill_price}",
        )
        witness = fill_window(
            fill.client_order_id,
            (fill.exec_id, fill.trade_id),
            fill.payload_json,
            fill.venue_timestamp,
        ).time_witness
        if any(witnesses.setdefault(key, witness) != witness for key in keys):
            raise AmbiguousSpotFinancingError("Cash fill observations disagree on execution time")
        if any(key in seen for key in keys):
            continue
        seen.update(keys)
        booked.append(fill)
    return booked


def _replay_fills(
    fills: Sequence[VenueEvent],
    witnesses: Sequence[_FillWitness],
    scope: _FillScope,
) -> tuple[float, _PoolState]:
    """Fold deduplicated Kraken Spot fills into net quantity and active pool financing."""
    qty = 0.0
    pool: SpotPoolFinancing | None = None
    log = CashFillLog()
    base_asset = native_base_asset(scope[2])
    quantity_unit = resolve_position_quantity_unit(ExchangeEnum.KRAKEN)
    try:
        booked = _dedup_fills(fills)
    except AmbiguousSpotFinancingError:
        return 0.0, "conflict"
    for fill in booked:
        side = (fill.side or "").lower()
        size = fill.fill_size
        fee = 0.0 if fill.fee is None else fill.fee
        if (
            side not in ("buy", "sell")
            or size is None
            or not math.isfinite(size)
            or size < 0.0
            or not math.isfinite(fee)
            or fee < 0.0
        ):
            return 0.0, "conflict"
        fill_financing = _classify_fill(fill, witnesses, scope)
        raw_delta = booked_signed_quantity(
            side, size, fee, fill.fee_asset, base_asset, quantity_unit
        )
        terms = CashFillTerms(
            ExchangeEnum.KRAKEN,
            fill_financing,
            raw_delta,
            fill.fill_price or 0.0,
            fill_window(
                fill.client_order_id,
                (fill.exec_id, fill.trade_id),
                fill.payload_json,
                fill.venue_timestamp,
            ),
            fill.client_order_id,
        )
        try:
            qty, pool = spot_pool_before_fill(ExchangeEnum.KRAKEN, qty, pool, fill_financing)
            validate_spot_pool_financing(ExchangeEnum.KRAKEN, qty, pool, fill_financing)
            placed = place_cash_fill(log, qty, None, terms)
            effective = resolve_effective_signed_quantity(
                ExchangeEnum.KRAKEN,
                qty,
                raw_delta,
                spot_financing=fill_financing,
            )
        except AmbiguousSpotFinancingError:
            return 0.0, "conflict"
        log = placed.log
        new_qty = qty + effective if placed.position is None else placed.position.quantity
        if abs(new_qty) < FLAT_POSITION_TOLERANCE:
            new_qty = 0.0
        pool = next_spot_pool_financing(ExchangeEnum.KRAKEN, new_qty, pool, fill_financing)
        qty = new_qty
    if pool is None:
        return 0.0, "flat"
    return qty, pool
