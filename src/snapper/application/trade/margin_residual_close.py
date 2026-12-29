"""Fenced verification and durable incident tracking for below-minimum Kraken margin closes.

This module bridges the pure policy in :mod:`snapper.core.live_margin_residual`
with durable database evidence inside a live wallet's fenced transaction:

- Reads pair minimum sizing limits from active ``InstrumentSpec`` and
  ``InstrumentOrderCapability`` rows.
- Verifies exclusive local wallet, financing, and strategy ownership of every
  venue ``OpenPositions`` row on the pair.
- Checks for open venue orders, unreadable venue orders, sibling wallet
  reservations, contradicted orders, and unresolved order-resolution guards.
- Persists immutable, visible ``control`` incident rows when no safe automatic
  below-minimum reduction is available or when Kraken rejects the close.
"""

import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from decimal import InvalidOperation
from typing import Final
from typing import Literal
from uuid import UUID
from uuid import uuid7

from loguru import logger
from sqlalchemy import and_
from sqlalchemy import func
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.spot_financing_admission import shard_pool_financing_state
from snapper.core.candle_price import candle_mark
from snapper.core.candle_price import mark_is_stale
from snapper.core.json_types import JsonObject
from snapper.core.live_margin_residual import LIVE_MARGIN_RESIDUAL_REFUSAL_CODES
from snapper.core.live_margin_residual import LIVE_MARGIN_RESIDUAL_VENUE_REJECTED
from snapper.core.live_margin_residual import MarginOpenPosition
from snapper.core.live_margin_residual import MarginResidualDecision
from snapper.core.live_margin_residual import MarginResidualLimits
from snapper.core.live_margin_residual import MarginResidualOrderRequest
from snapper.core.live_margin_residual import MarginResidualOwnership
from snapper.core.live_margin_residual import MarginResidualSafetyState
from snapper.core.live_margin_residual import evaluate_below_min_margin_close
from snapper.core.live_margin_residual import is_below_min_margin_close_applicable
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import WalletReservation
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.core.types import ExchangeEnum
from snapper.data.models import Candle
from snapper.data.models import Control
from snapper.data.models import Instrument
from snapper.data.models import InstrumentOrderCapability
from snapper.data.models import InstrumentSpec
from snapper.data.models import Order
from snapper.data.models import Position
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.models import where_current_revision
from snapper.data.order_resolution_store import GuardKey
from snapper.data.order_resolution_store import has_other_open_guard
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.messaging.infrastructure.publisher import SequenceTracker

MARGIN_RESIDUAL_INCIDENT_CONTROL_TYPE: Final[str] = "margin-residual-close-incident"
_SNAPSHOT_MAX_AGE: Final[timedelta] = timedelta(seconds=90)
_CREATE_COMMAND_TYPES: Final[tuple[str, ...]] = ("create", "submit")
_FILL_EVENT: Final[str] = "fill_observed"

type IncidentOutcome = Literal["refused", "venue_rejected"]


@dataclass(frozen=True, slots=True)
class MarginResidualCheckInput:
    """Fenced inputs for below-minimum Kraken margin close verification.

    Attributes:
        wallet_id: Canonical live wallet public ID.
        client_id: Client order ID of the candidate closing order.
        terms: Exact order terms being reserved or sent.
        snapshot: Account snapshot read under the wallet fence.
        sibling_reservations: All active, contradicted, and unconfirmed
            reservations for this wallet excluding ``client_id``.
        contradicted_ids: Client order IDs carrying contradicted terminal reports.
        expected_account_id: Account ID that ``snapshot`` must match when known.
        expected_strategy_id: Strategy ID that must exclusively own the position.
        expected_opening_ordertxid: Sole opening order ID pinned at reservation.
        expected_owner_strategy: Exact 1-tuple ``(strategy_id_or_None,)`` pinned
            at reservation so claim cannot silently switch owner attribution.
        explicit_below_min: True when below-minimum close was already reserved or
            explicitly requested.
        mark_price: Optional fresh quote mark price override for market-order
            ``min_notional`` applicability checks.
        venue_volume_zero_supported: True only when the venue client supports both
            per-position ``OpenPositions`` capture and sending ``volume="0"``.
        now: Optional evaluation instant (defaults to current UTC time).
    """

    wallet_id: str
    client_id: str
    terms: WalletOrderTerms
    snapshot: WalletSnapshot
    sibling_reservations: Sequence[WalletReservation]
    contradicted_ids: frozenset[str] = frozenset()
    expected_account_id: str | None = None
    expected_strategy_id: str | None = None
    expected_opening_ordertxid: str | None = None
    expected_owner_strategy: tuple[str | None] | None = None
    explicit_below_min: bool = False
    mark_price: Decimal | None = None
    venue_volume_zero_supported: bool = True
    now: datetime | None = None


@dataclass(frozen=True, slots=True)
class MarginResidualIncident:
    """Durable, visible incident recorded when a below-minimum close cannot proceed.

    Attributes:
        wallet_public_id: Live wallet holding the below-minimum margin residual.
        exchange: Execution venue (``kraken``).
        instrument: Canonical native pair (e.g. ``BTC-EUR``).
        side: Requested closing side (``buy`` or ``sell``).
        requested_quantity: Exact decimal text of the requested close size.
        reason: Stable machine-readable refusal or venue rejection code.
        detail: Human-readable explanation of why automatic reduction failed.
        outcome: ``refused`` for local safety refusal or ``venue_rejected``.
        client_order_id: Client order ID associated with the failed close attempt.
        recorded_at: UTC instant when the incident was created.
        control_public_id: Stable ``Control.public_id`` of the durable audit row.
    """

    wallet_public_id: str
    exchange: str
    instrument: str
    side: Literal["buy", "sell"]
    requested_quantity: str
    reason: str
    detail: str
    outcome: IncidentOutcome
    client_order_id: str | None = None
    recorded_at: datetime | None = None
    control_public_id: str | None = None

    def payload(self) -> JsonObject:
        """Build the canonical JSON audit payload stored in ``control``.

        Returns:
            JSON-compatible audit document persisted on ``Control.payload``.
        """
        return {
            "wallet_public_id": self.wallet_public_id,
            "exchange": self.exchange,
            "instrument": self.instrument,
            "side": self.side,
            "requested_quantity": self.requested_quantity,
            "reason": self.reason,
            "detail": self.detail,
            "client_order_id": self.client_order_id,
            "recovery_action": (
                "Resolve blocking orders/positions and retry, or close on Kraken and "
                "reconcile with an audited external close."
            ),
        }


def _positive_decimal(value: object) -> Decimal | None:
    """Parse a positive finite decimal from a float/numeric catalog column."""
    if value is None or isinstance(value, bool):
        return None
    try:
        parsed = Decimal(str(value))
    except InvalidOperation:
        return None
    return parsed if parsed.is_finite() and parsed > 0 else None


async def _resolve_kraken_instrument_id(session: AsyncSession, native_symbol: str) -> str | None:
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
        return None
    return str(rows[0])


async def load_margin_residual_limits(
    session: AsyncSession, instrument_id: str
) -> MarginResidualLimits | None:
    """Load active Kraken pair minimum order size, notional, and step from catalog.

    Args:
        session: Caller-owned database session.
        instrument_id: Active Kraken instrument public ID.

    Returns:
        :class:`MarginResidualLimits` when a positive ``min_order_size`` is
        stored, otherwise None.
    """
    spec = (
        await session.scalars(
            select(InstrumentSpec).where(
                InstrumentSpec.instrument_public_id == instrument_id,
                where_current_revision(InstrumentSpec.known_to),
            )
        )
    ).first()
    if spec is None:
        return None
    min_order_size = _positive_decimal(spec.min_order_size)
    if min_order_size is None:
        return None
    quantity_step = _positive_decimal(spec.lot_size)
    capability = (
        await session.scalars(
            select(InstrumentOrderCapability).where(
                InstrumentOrderCapability.instrument_public_id == instrument_id,
                InstrumentOrderCapability.exchange == ExchangeEnum.KRAKEN.value,
                where_current_revision(InstrumentOrderCapability.known_to),
            )
        )
    ).first()
    min_notional = None if capability is None else _positive_decimal(capability.min_notional)
    return MarginResidualLimits(
        min_order_size=min_order_size,
        min_notional=min_notional,
        quantity_step=quantity_step,
    )


async def _load_owned_margin_orders(
    session: AsyncSession,
    wallet_id: str,
    instrument_id: str,
    native_symbol: str,
    venue_order_ids: frozenset[str],
) -> tuple[frozenset[str], frozenset[str | None]]:
    """Verify which venue order IDs belong exclusively to this wallet's live margin orders."""
    if not venue_order_ids:
        return frozenset(), frozenset()
    orders = (
        await session.scalars(
            select(Order).where(
                Order.exchange_order_id.in_(venue_order_ids),
                Order.mode == "live",
                where_current_revision(Order.known_to),
            )
        )
    ).all()
    order_cids = {row.client_order_id for row in orders if row.client_order_id}
    predicates = [TradeCommand.exchange_order_id.in_(venue_order_ids)]
    if order_cids:
        predicates.append(TradeCommand.client_order_id.in_(order_cids))
    commands = (
        await session.scalars(
            select(TradeCommand).where(
                or_(*predicates),
                TradeCommand.mode == "live",
                TradeCommand.origin == "live",
                TradeCommand.command_type.in_(_CREATE_COMMAND_TYPES),
                where_current_revision(TradeCommand.known_to),
            )
        )
    ).all()
    owned: set[str] = set()
    strategies: set[str | None] = set()
    for txid in venue_order_ids:
        matched_orders = [row for row in orders if row.exchange_order_id == txid]
        if len(matched_orders) != 1:
            continue
        order = matched_orders[0]
        if (
            order.wallet_public_id != wallet_id
            or order.instrument_public_id != instrument_id
            or order.leverage is None
            or order.leverage <= 0
            or not order.client_order_id
        ):
            continue
        txid_cmds = [cmd for cmd in commands if cmd.exchange_order_id == txid]
        cid_cmds = [cmd for cmd in commands if cmd.client_order_id == order.client_order_id]
        if len(cid_cmds) != 1 or any(
            cmd.client_order_id != order.client_order_id for cmd in txid_cmds
        ):
            continue
        cmd = cid_cmds[0]
        if (
            cmd.wallet_public_id != wallet_id
            or cmd.exchange != ExchangeEnum.KRAKEN.value
            or cmd.instrument != native_symbol
            or cmd.leverage != order.leverage
            or (cmd.exchange_order_id is not None and cmd.exchange_order_id != txid)
        ):
            continue
        owned.add(txid)
        strategies.add(cmd.strategy_id)
    return frozenset(owned), frozenset(strategies)


async def load_margin_residual_ownership(
    session: AsyncSession,
    wallet_id: str,
    instrument_id: str,
    native_symbol: str,
    venue_positions: Sequence[MarginOpenPosition],
) -> MarginResidualOwnership:
    """Load local position projection, fill freshness, pool financing, and order ownership.

    Args:
        session: Caller-owned fenced database session.
        wallet_id: Canonical live wallet public ID.
        instrument_id: Active Kraken instrument public ID.
        native_symbol: Canonical native ``BASE-QUOTE`` symbol.
        venue_positions: Captured venue ``OpenPositions`` entries.

    Returns:
        :class:`MarginResidualOwnership` describing durable local state.
    """
    position = (
        await session.scalars(
            select(Position).where(
                Position.wallet_public_id == wallet_id,
                Position.instrument_public_id == instrument_id,
                Position.mode == "live",
                where_current_revision(Position.known_to),
            )
        )
    ).first()
    newest_fill = await session.scalar(
        select(func.max(VenueEvent.id)).where(
            VenueEvent.wallet_public_id == wallet_id,
            VenueEvent.exchange == ExchangeEnum.KRAKEN.value,
            VenueEvent.instrument == native_symbol,
            VenueEvent.mode == "live",
            VenueEvent.event_type == _FILL_EVENT,
            where_current_revision(VenueEvent.known_to),
        )
    )
    consumed = position.source_venue_event_id or 0 if position is not None else 0
    local_position = Decimal(str(position.quantity)) if position is not None else Decimal(0)
    pool_state, _ = await shard_pool_financing_state(
        session, wallet_id, instrument_id, native_symbol
    )
    pair_order_ids = frozenset(
        pos.ordertxid for pos in venue_positions if pos.instrument == native_symbol
    )
    owned_ids, strategies = await _load_owned_margin_orders(
        session, wallet_id, instrument_id, native_symbol, pair_order_ids
    )
    return MarginResidualOwnership(
        owned_order_ids=owned_ids,
        owner_strategies=strategies,
        local_position=local_position,
        local_pool_financing=pool_state,
        local_position_behind_fills=(newest_fill or 0) > consumed,
    )


def _pair_barriers(
    check: MarginResidualCheckInput,
) -> tuple[bool, bool, bool, bool]:
    """Inspect snapshot open orders, unreadable orders, sibling reservations, and contradictions."""
    native_symbol = check.terms.instrument
    evidence = check.snapshot.evidence
    has_open_orders = any(
        order.terms.instrument == native_symbol and order.client_id != check.client_id
        for order in evidence.orders
    )
    has_unreadable = any(
        item.may_claim((native_symbol, "long")) or item.may_claim((native_symbol, "short"))
        for item in evidence.unreadable_orders
    )
    has_sibling_res = any(
        res.client_id != check.client_id and res.terms.instrument == native_symbol
        for res in check.sibling_reservations
    )
    has_contradicted = any(
        res.client_id in check.contradicted_ids
        and res.client_id != check.client_id
        and res.terms.instrument == native_symbol
        for res in check.sibling_reservations
    )
    return has_open_orders, has_unreadable, has_sibling_res, has_contradicted


async def _load_fresh_mark_price(
    session: AsyncSession,
    instrument_id: str,
    now: datetime,
) -> Decimal | None:
    """Read the newest fresh 1m candle close in quote units for min-notional evaluation."""
    row = (
        await session.execute(
            select(Candle.close, Candle.open_at)
            .where(
                Candle.instrument_public_id == instrument_id,
                Candle.timeframe == "1m",
                where_current_revision(Candle.known_to),
            )
            .order_by(Candle.open_at.desc(), Candle.id.desc())
            .limit(1)
        )
    ).first()
    if row is None:
        return None
    mark = candle_mark(row[0], row[1], now)
    if mark is None or mark_is_stale(mark[1], now):
        return None
    return Decimal(str(mark[0]))


async def verify_below_min_margin_close(
    session: AsyncSession,
    check: MarginResidualCheckInput,
) -> MarginResidualDecision:
    """Evaluate a live Kraken order for verified below-minimum margin residual closing.

    Prefilters above-minimum orders using pair limits and fresh mark price before
    running guard lookups or shard financing replays under the wallet fence.

    Args:
        session: Caller-owned fenced wallet transaction session.
        check: Candidate order, fresh snapshot, sibling reservations, and context.

    Returns:
        :class:`MarginResidualDecision` indicating pass-through, approved
        ``volume="0"``, or fail-closed refusal.
    """
    terms = check.terms
    side: Literal["buy", "sell"] = "buy" if terms.side == "buy" else "sell"
    order = MarginResidualOrderRequest(
        instrument=terms.instrument,
        side=side,
        order_type=terms.order_type,
        quantity=terms.quantity,
        price=terms.price,
        leverage=terms.leverage,
        reduce_only=terms.reduce_only,
        post_only=terms.post_only,
        expected_strategy_id=check.expected_strategy_id,
        expected_opening_ordertxid=check.expected_opening_ordertxid,
        expected_owner_strategy=check.expected_owner_strategy,
        explicit_below_min=check.explicit_below_min,
    )
    if terms.leverage is None or terms.leverage <= 0 or not terms.reduce_only:
        early = is_below_min_margin_close_applicable(order, None, None)
        assert early is not None
        return early
    instrument_id = await _resolve_kraken_instrument_id(session, terms.instrument)
    limits = (
        None if instrument_id is None else await load_margin_residual_limits(session, instrument_id)
    )
    now = check.now or datetime.now(UTC)
    mark_price = check.mark_price
    if (
        mark_price is None
        and instrument_id is not None
        and limits is not None
        and limits.min_notional is not None
        and terms.order_type != "limit"
    ):
        mark_price = await _load_fresh_mark_price(session, instrument_id, now)
    early = is_below_min_margin_close_applicable(order, limits, mark_price)
    if early is not None:
        return early
    snapshot = check.snapshot
    snapshot_fresh = (
        bool(snapshot.account_id)
        and timedelta(0) <= now - snapshot.requested_at <= _SNAPSHOT_MAX_AGE
    )
    account_matches = (
        check.expected_account_id is None or snapshot.account_id == check.expected_account_id
    )
    venue_positions = snapshot.evidence.margin_positions
    open_orders, unreadable, sibling_res, contradicted = _pair_barriers(check)
    unresolved_guards = await has_other_open_guard(
        session,
        GuardKey(check.wallet_id, ExchangeEnum.KRAKEN.value, check.client_id),
        terms.instrument,
    )
    ownership = (
        MarginResidualOwnership(frozenset(), frozenset(), Decimal(0), "unknown", True)
        if instrument_id is None
        else await load_margin_residual_ownership(
            session,
            check.wallet_id,
            instrument_id,
            terms.instrument,
            venue_positions or (),
        )
    )
    state = MarginResidualSafetyState(
        snapshot_fresh=snapshot_fresh,
        snapshot_account_matches=account_matches,
        venue_positions_available=venue_positions is not None,
        venue_positions=venue_positions or (),
        has_open_venue_orders_on_pair=open_orders,
        has_unreadable_venue_orders_on_pair=unreadable,
        has_sibling_reservations_on_pair=sibling_res,
        has_unresolved_order_guards_on_pair=unresolved_guards,
        has_contradicted_orders_on_pair=contradicted,
        limits=limits,
        mark_price=mark_price,
        venue_volume_zero_supported=check.venue_volume_zero_supported,
    )
    return evaluate_below_min_margin_close(order, ownership, state)


def incident_from_decision(
    check: MarginResidualCheckInput,
    decision: MarginResidualDecision,
) -> MarginResidualIncident:
    """Build a durable incident from a refused below-minimum close decision.

    Args:
        check: Candidate close input.
        decision: Refused verification outcome.

    Returns:
        :class:`MarginResidualIncident` ready for durable persistence and paging.
    """
    side: Literal["buy", "sell"] = "buy" if check.terms.side == "buy" else "sell"
    return MarginResidualIncident(
        wallet_public_id=check.wallet_id,
        exchange=ExchangeEnum.KRAKEN.value,
        instrument=check.terms.instrument,
        side=side,
        requested_quantity=str(check.terms.quantity),
        reason=decision.reason or LIVE_MARGIN_RESIDUAL_VENUE_REJECTED,
        detail=decision.detail,
        outcome="refused",
        client_order_id=check.client_id,
        recorded_at=check.now or datetime.now(UTC),
    )


def record_margin_residual_incident(
    session: AsyncSession, incident: MarginResidualIncident
) -> Control:
    """Stage one immutable ``control`` incident row inside ``session``.

    Args:
        session: Caller-owned transaction that will commit the incident.
        incident: Verified refusal or venue-rejection incident details.

    Returns:
        The staged :class:`Control` ORM row.
    """
    tracker = SequenceTracker()
    row = Control(
        public_id=incident.control_public_id or str(uuid7()),
        transport="system",
        direction="internal",
        message_type=MARGIN_RESIDUAL_INCIDENT_CONTROL_TYPE,
        outcome=incident.outcome,
        detail=incident.reason,
        payload=json.dumps(incident.payload(), sort_keys=True, separators=(",", ":")),
        client_session_id=None,
        client_public_id=None,
        session_id=tracker.session_id,
        sequence_id=tracker.next_sequence("system.control"),
        timestamp=incident.recorded_at or datetime.now(UTC),
    )
    session.add(row)
    return row


async def persist_margin_residual_incident(
    repository: SQLAlchemyRepository, incident: MarginResidualIncident
) -> str | None:
    """Commit one durable incident in its own transaction, logging failures safely.

    Used when an order reservation rolls back or Kraken rejects a close so the
    incident survives transaction rollback and process restarts.

    Args:
        repository: Durable repository used to commit the ``control`` row.
        incident: Incident details to persist.

    Returns:
        Stable ``Control.public_id`` of the committed incident row, or None on error.
    """
    try:
        async with repository.session() as session:
            row = record_margin_residual_incident(session, incident)
            await session.commit()
            return row.public_id
    except Exception as exc:
        logger.warning(
            "Could not persist below-minimum margin close incident for {} on {}: {!r}",
            incident.wallet_public_id,
            incident.instrument,
            exc,
        )
        return None


async def persist_margin_residual_refusal_if_applicable(
    repository: Repository,
    row: TradeCommandInsertRow,
    exc: LiveSubmitRefusalError,
) -> str | None:
    """Persist a durable incident after transaction rollback on any residual close refusal.

    Args:
        repository: Durable repository used to write the ``control`` row.
        row: Refused trade command insert payload.
        exc: Live submission refusal raised during wallet admission.

    Returns:
        Stable ``Control.public_id`` when persisted, otherwise None.
    """
    if (
        exc.refusal_reason not in LIVE_MARGIN_RESIDUAL_REFUSAL_CODES
        or not isinstance(repository, SQLAlchemyRepository)
        or not row.get("wallet_public_id")
        or row.get("side") not in ("buy", "sell")
    ):
        return None
    return await persist_margin_residual_incident(
        repository,
        MarginResidualIncident(
            wallet_public_id=str(UUID(row["wallet_public_id"])),
            exchange=ExchangeEnum.KRAKEN.value,
            instrument=row["instrument"],
            side="buy" if row["side"] == "buy" else "sell",
            requested_quantity=str(row["quantity"]),
            reason=exc.refusal_reason,
            detail=exc.detail or exc.refusal_reason,
            outcome="refused",
            client_order_id=row["client_order_id"],
        ),
    )


async def list_margin_residual_incidents(
    session: AsyncSession,
    wallet_id: str,
    *,
    instrument: str | None = None,
) -> list[JsonObject]:
    """List durable below-minimum margin close incidents for one wallet.

    Args:
        session: Caller-owned database session.
        wallet_id: Canonical live wallet public ID.
        instrument: Optional native pair filter.

    Returns:
        Chronological list of decoded incident audit documents.
    """
    rows = (
        await session.scalars(
            select(Control)
            .where(
                Control.message_type == MARGIN_RESIDUAL_INCIDENT_CONTROL_TYPE,
                where_current_revision(Control.known_to),
            )
            .order_by(Control.id)
        )
    ).all()
    incidents: list[JsonObject] = []
    for row in rows:
        if not row.payload:
            continue
        try:
            decoded = json.loads(row.payload)
        except ValueError:
            continue
        if not isinstance(decoded, dict):
            continue
        if decoded.get("wallet_public_id") != wallet_id:
            continue
        if instrument is not None and decoded.get("instrument") != instrument:
            continue
        incidents.append(
            {
                **decoded,
                "control_public_id": row.public_id,
                "outcome": row.outcome,
                "recorded_at": row.timestamp.isoformat(),
            }
        )
    return incidents
