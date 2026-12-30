"""Trading engine service module.

This module provides the core trading execution logic through TradingEngineService.
Each engine instance manages a single instrument, executing strategy entry and exit
signals, calculating fees, and publishing orders to ZMQ.
"""

import datetime as dt
import time
from collections import OrderedDict
from collections.abc import Awaitable
from collections.abc import Callable
from dataclasses import dataclass
from dataclasses import replace
from decimal import Context
from decimal import Decimal
from decimal import localcontext
from functools import cached_property
from math import isclose
from math import isfinite
from typing import Final
from typing import TypedDict
from typing import Unpack
from uuid import uuid7

import zmq
from loguru import logger
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.engine.config import EngineConfigModel
from snapper.application.oneshot_roundtrip import workflow
from snapper.application.oneshot_roundtrip.constants import projection_matches
from snapper.application.oneshot_roundtrip.evidence import claimed_buy_limit
from snapper.application.oneshot_roundtrip.records import AdmissionRequest
from snapper.application.oneshot_roundtrip.records import AdmissionResult
from snapper.application.oneshot_roundtrip.records import CommandIdentity
from snapper.application.oneshot_roundtrip.records import RoundtripStoreError
from snapper.application.oneshot_roundtrip.records import SignalRefusal
from snapper.application.portfolio.average_cost import weighted_average_price
from snapper.application.portfolio.cash_fill_log import CashFillLog
from snapper.application.portfolio.cash_fill_log import CashFillTerms
from snapper.application.portfolio.cash_fill_log import place_cash_fill
from snapper.application.portfolio.fill_booking import ConflictingFillError
from snapper.application.portfolio.fill_booking import FillBookingInput
from snapper.application.portfolio.fill_booking import FillEconomicFingerprint
from snapper.application.portfolio.fill_booking import FillUsabilityContext
from snapper.application.portfolio.fill_booking import SpotFillFinancing
from snapper.application.portfolio.fill_booking import SpotPoolFinancing
from snapper.application.portfolio.fill_booking import UnusableFillAmountError
from snapper.application.portfolio.fill_booking import fill_amounts_are_usable
from snapper.application.portfolio.fill_booking import fill_window
from snapper.application.portfolio.fill_booking import linear_contract_size
from snapper.application.portfolio.fill_booking import next_spot_pool_financing
from snapper.application.portfolio.fill_booking import normalize_fill_economic_fingerprint
from snapper.application.portfolio.fill_booking import resolve_effective_signed_quantity
from snapper.application.portfolio.fill_booking import resolve_fill_booking
from snapper.application.portfolio.fill_booking import spot_pool_before_fill
from snapper.application.portfolio.fill_booking import validate_spot_pool_financing
from snapper.application.portfolio.models import PortfolioTracker
from snapper.application.risk.models import RiskConfigModel
from snapper.application.risk.models import RiskEvaluator
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.trade.caps_enforcer import mark_cap_exemption_audited
from snapper.application.trade.caps_enforcer import pending_cap_exemption
from snapper.application.trade.execution_modifiers import venue_supports_reduce_only
from snapper.application.trade.execution_products import product_execution_refusal
from snapper.application.trade.live_cap_exemption import PendingCapExemption
from snapper.application.trade.live_cap_exemption import prove_reduction_exemption
from snapper.application.trade.live_cap_exemption import read_reduction_cap_exemption
from snapper.application.trade.live_halt_admission import LiveHaltOrder
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_wallet_admission import wallet_command_admission
from snapper.application.trade.margin_residual_close import (
    persist_margin_residual_refusal_if_applicable,
)
from snapper.application.trade.order_resolution import GuardScope
from snapper.application.trade.order_resolution import OrderResolutionGuard
from snapper.application.trade.outbox import OutboxDispatcher
from snapper.application.trade.submission import TradeCommandSubmission
from snapper.config.settings import get_bootstrap_settings
from snapper.core.engine_orders import ENGINE_BUY_ID
from snapper.core.engine_orders import ENGINE_SELL_ID
from snapper.core.live_halt_risk import LIVE_HALT_RETRYABLE_CODES
from snapper.core.live_halt_risk import within_close_noise
from snapper.core.live_order_risk import LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
from snapper.core.live_order_risk import LIVE_SUBMIT_REFUSAL_CODES
from snapper.core.numeric import covers_fill_quantity
from snapper.core.numeric import is_positive_finite
from snapper.core.partitioning import ShardOwnership
from snapper.core.partitioning import ShardOwnershipError
from snapper.core.partitioning import compute_shard_key
from snapper.core.strategy_order_cap import CloseInventoryOwner
from snapper.core.strategy_order_cap import LiveStrategyOrderPolicy
from snapper.core.strategy_order_cap import parse_positive_decimal
from snapper.core.types import TERMINAL_FILL_TIMEOUT_SECONDS
from snapper.core.types import TERMINAL_REVIEW_SECONDS
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import FillStatusEnum
from snapper.core.types import FrameOrigin
from snapper.core.types import OrderCommandEnum
from snapper.core.types import OrderExchange
from snapper.core.types import OrderTypeEnum
from snapper.core.types import TradeCommandStatusEnum
from snapper.core.types import TradeSideEnum
from snapper.data.order_resolution_admission import OrderResolutionRefusalError
from snapper.data.order_resolution_admission import guard_row_for_command
from snapper.data.order_resolution_admission import is_live_create
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.interface.websocket.schemas import ExecutionMode
from snapper.interface.websocket.schemas import TradeSide
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import OrderRequestData
from snapper.messaging.topics.builders import order_command_topic

__all__ = [
    "InstrumentSpec",
    "InstrumentSpecMissingError",
    "PreparedStrategyOrder",
    "StrategySignalOrderOptions",
    "TradingEngineService",
    "compute_shard_key",
]


@dataclass
class _PendingIntent:
    """One working order or confirmed terminal still awaiting booked fills."""

    since: float
    unknown: bool = False
    terminal_quantity: float | None = None
    review_until: float | None = None


@dataclass(frozen=True)
class _OrderDispatch:
    """Result of a durable order dispatch.

    Carries both ids the coordinator needs for a paired-execution leg:
    ``client_order_id`` (the venue-facing id, also the engine's in-flight
    key) and ``command_public_id`` (the durable ``TradeCommand`` row id the
    paired-execution leg binds to, so the outbox arming gate can match the
    leg to its command). The two are distinct: the command's ``public_id`` is
    generated by the DB insert, not the venue-facing ``client_order_id``.
    """

    client_order_id: str
    command_public_id: str


@dataclass(frozen=True)
class _StrategyOrderProvenance:
    """Signal lineage and frame provenance for a strategy order.

    Attributes:
        signal_public_id: Durable identity of the signal that fired the
            order.
        origin: Provenance of the triggering frame.
        replay_window_start: Replay window start when ``origin`` is replay.
        replay_window_end: Replay window end when ``origin`` is replay.
    """

    signal_public_id: str | None = None
    origin: FrameOrigin = "live"
    replay_window_start: dt.datetime | None = None
    replay_window_end: dt.datetime | None = None
    signal_side: str | None = None
    signal_strength: float | None = None


@dataclass(frozen=True)
class _LiveQuantity:
    """One admitted live size in venue units, its float representation, and base quantity."""

    exact: Decimal
    serialized: float
    base_qty: Decimal | None = None
    requires_order_qty: bool = True
    over_cap: bool = False

    @property
    def base_amount(self) -> Decimal:
        """Return the base-asset quantity used for cap evaluation."""
        return self.exact if self.base_qty is None else self.base_qty


@dataclass(frozen=True)
class _ResolvedLiveSpec:
    """Validated live sizing parameters in exact Decimal arithmetic."""

    is_contracts: bool
    lot: Decimal
    contract_size: Decimal


@dataclass(frozen=True)
class PreparedStrategyOrder:
    """Sized order with the engine state against which it was prepared."""

    side: TradeSide
    quantity: float | _LiveQuantity
    reduce_only: bool
    position_qty: float
    pending_client_order_id: str | None
    peak_equity: float


class _OrderOptions(TypedDict, total=False):
    """Modifiers, attribution and policy for one strategy submit."""

    leverage: int | None
    reduce_only: bool
    ai_review_public_id: str | None
    ai_review_dispatch_version: int | None
    grouped_correlation_id: str | None
    provenance: _StrategyOrderProvenance | None
    policy: LiveStrategyOrderPolicy | None
    cap_exemption: PendingCapExemption | None


@dataclass(frozen=True, slots=True)
class _StrategyAdmissionContext:
    """Wallet admission modifiers carried into a strategy command insert."""

    close_inventory_owner: CloseInventoryOwner | None = None
    cap_exemption: PendingCapExemption | None = None


def _merge_cap_exemptions(
    first: PendingCapExemption | None, second: PendingCapExemption | None
) -> PendingCapExemption | None:
    """Combine deferred strategy and guard cap exemptions into one audit record."""
    if first is None:
        return second
    if second is None:
        return first
    return second.merged(
        first.caps,
        client_order_id=first.order.client_order_id,
        user_public_id=first.user_public_id,
        plan_public_id=first.plan_public_id,
    )


class StrategySignalOrderOptions(TypedDict, total=False):
    """Signal provenance and optional pre-admitted order for execution."""

    ai_review_public_id: str | None
    ai_review_dispatch_version: int | None
    grouped_correlation_id: str | None
    signal_public_id: str | None
    origin: FrameOrigin
    replay_window_start: dt.datetime | None
    replay_window_end: dt.datetime | None
    signal_side: str | None
    signal_strength: float | None
    policy: LiveStrategyOrderPolicy | None
    prepared: PreparedStrategyOrder | None


@dataclass(frozen=True)
class _OrderIntent:
    """Validated order operands and provenance shared by dispatch surfaces."""

    side: TradeSide
    quantity: float
    reason: str
    reference_price: float | None
    signaled_at: dt.datetime | None
    operator_public_id: str | None
    options: _OrderOptions
    provenance: _StrategyOrderProvenance


@dataclass(frozen=True)
class _OrderIdentity:
    """Allocated order identity and sequence for an admitted submission."""

    client_order_id: str
    timestamp: dt.datetime
    session_id: str
    sequence_id: int


_LIVE_DECIMAL_CONTEXT = Context(prec=650)
"""Enough precision to add and subtract any two finite Float operands exactly."""


def _snap_live_quantity(quantity: Decimal, lot: Decimal) -> Decimal:
    """Floor a base-asset quantity to whole lots with exact decimal arithmetic."""
    with localcontext(_LIVE_DECIMAL_CONTEXT):
        return (quantity // lot) * lot


def _split_live_delta(exact_position: Decimal, delta: Decimal) -> tuple[Decimal, Decimal]:
    """Split a Decimal position delta into unsigned closing and opening portions."""
    closing = min(abs(exact_position), abs(delta)) if exact_position * delta < 0 else Decimal(0)
    return closing, abs(delta) - closing


_OVER_STRATEGY_CAP: Final = "quantity exceeds live strategy cap"
"""Refusal of a quantity above ``max_order_base_qty``."""


def _live_limit_excess(qty: Decimal, cap: Decimal, order_qty: Decimal | None) -> str | None:
    """Return the refusal for a quantity above its applicable live limits."""
    if qty > cap:
        return _OVER_STRATEGY_CAP
    if order_qty is not None and qty > order_qty:
        return "quantity exceeds live strategy order_base_qty"
    return None


def _coerce_finite_decimal(value: float | Decimal) -> Decimal | None:
    """Convert a finite float or Decimal target to an exact Decimal without float rounding."""
    if isinstance(value, Decimal):
        return value if value.is_finite() else None
    return Decimal(str(value)) if isfinite(value) else None


class InstrumentSpec(TypedDict, total=False):
    """Per-instrument lookup row carrying lot/tick sizing plus identity.

    All fields optional via ``total=False`` so existing
    ``instrument_specs`` constructions that only stamp
    ``tick_size`` and ``lot_size`` keep typechecking. The
    ``public_id`` key is populated by
    :meth:`TraderCoordinator._resolve_instrument_specs` whenever
    the upstream lookup succeeds; it is the UUID7 identity used
    by the AI-attribution gate to evaluate per-instrument quantity
    and notional caps. ``source_exchange`` is the live venue that a paper
    instrument stands for. It decides the simulated fee.
    """

    public_id: str
    source_exchange: str | None
    tick_size: float
    lot_size: float
    quantity_unit: str | None
    native_order_quantity_unit: str | None
    contract_size: Decimal | int | float | None
    contract_payoff_model: str | None


class InstrumentSpecMissingError(RuntimeError):
    """Raised when a money calculation lacks required instrument metadata.

    The strategy hot-path's AI gate
    (:meth:`TradingCapsEnforcer.guard_with_ai_review_attribution`)
    requires a real ``instrument_public_id`` on the submission so the
    notional and per-instrument quantity caps can evaluate. When the
    spec lookup returns no ``public_id`` for an AI-attributed emit the
    engine raises this loud, operator-actionable error before invoking
    the guard. Non-AI strategy emits remain tolerant of a missing
    ``public_id``.

    Futures cash and equity require a verified linear contract multiplier.
    """


class _CommandInsertOptions(TypedDict, total=False):
    """Optional keyword arguments of ``insert_trade_command`` used by strategy emits."""

    wallet_admission: Callable[[AsyncSession], Awaitable[None]]


def _command_insert_options(
    admission: Callable[[AsyncSession], Awaitable[None]] | None,
) -> _CommandInsertOptions:
    """Pass only the optional insert arguments that apply to this command."""
    options: _CommandInsertOptions = {}
    if admission is not None:
        options["wallet_admission"] = admission
    return options


class TradingEngineService:
    """Trading engine for executing trades on a single instrument.

    Manages the complete trading lifecycle for one symbol including:
    - Position tracking (entry price, quantity)
    - Risk-based position sizing
    - Order publishing to ZMQ execution topic
    - Mark-to-market equity calculation

    Each TraderCoordinator creates one TradingEngineService per active symbol.
    The engine consumes strategy signals and translates them into concrete
    order requests. Each strategy owns its exit decisions. The engine places no
    protective stop.

    Attributes:
        instrument: Symbol being traded (e.g., "BTC-USD").
        execution_socket: ZMQ publisher for sending order requests.
        exchange: Target exchange for order execution.
        cfg: Engine configuration (initial cash, fees).
        portfolio: Tracks cash and positions.
        risk: Risk evaluator for position sizing.
        position_qty: Current position size.
        peak_equity: Highest equity reached (for drawdown calculation).
        entry_price: Price at which current position was opened.
        instrument_specs: Lot size and tick size specifications.
    """

    IN_FLIGHT_TIMEOUT: float = 60.0
    TERMINAL_FILL_TIMEOUT: float = TERMINAL_FILL_TIMEOUT_SECONDS

    instrument: str
    execution_socket: MessagePublisher
    exchange: OrderExchange
    cfg: EngineConfigModel
    portfolio: PortfolioTracker
    risk: RiskEvaluator
    position_qty: float
    peak_equity: float
    entry_price: float | None
    instrument_specs: dict[str, InstrumentSpec]
    order_in_flight: bool
    last_sizing_refusal_reason: str | None = None
    terminal_fill_release_listener: Callable[[str, float], None] | None = None
    seen_exec_ids: OrderedDict[str, None]
    seen_exec_fingerprints: dict[str, FillEconomicFingerprint]

    def __init__(
        self,
        instrument: str,
        execution_socket: MessagePublisher,
        risk: RiskEvaluator | None = None,
        cfg: EngineConfigModel | None = None,
        *,
        instrument_specs: dict[str, InstrumentSpec] | None = None,
        exchange: OrderExchange = ExchangeEnum.PAPER,
        repository: SQLAlchemyRepository | None = None,
        outbox: OutboxDispatcher | None = None,
        strategy_tag: str | None = None,
        wallet_public_id: str = "",
        operator_public_id: str = "",
        ownership: ShardOwnership | None = None,
        caps_enforcer: TradingCapsEnforcer | None = None,
    ) -> None:
        """Initialize trading engine for a specific instrument.

        Args:
            instrument: Symbol to trade (e.g., "BTC-USD").
            execution_socket: Message publisher for order requests.
            risk: Risk evaluator instance. Defaults to standard RiskEvaluator.
            cfg: Engine configuration. Defaults to EngineConfigModel defaults.
            instrument_specs: Dict mapping symbol to lot_size/tick_size specs.
            exchange: Target exchange. Defaults to "paper" for simulation.
            repository: Optional DB repository for writing TradeCommand.
            outbox: Optional outbox dispatcher to notify after DB write.
            strategy_tag: Strategy discriminator for paper mode sharding.
                Paper engines with different tags get isolated shard_keys.
                Ignored for live mode (one consolidated position per instrument).
            wallet_public_id: Wallet that owns positions and credentials for
                this engine instance. The ``""`` default exists for test
                fixtures; the trade-command wallet columns are NOT NULL,
                and production call sites always pass a real wallet id.
            operator_public_id: Trading-identity operator that initiated the
                strategy this engine serves. Stored on the engine for audit
                propagation onto every TradeCommand and OrderRequestData
                this engine emits.
            ownership: partitioning — the coordinator's
                :class:`ShardOwnership` view, forwarded to
                :meth:`Repository.insert_trade_command` as a
                defense-in-depth guard against operational misconfig
                ``None`` bypasses the guard (test fixtures,
                CLI tools, and single-instance deployments).
            caps_enforcer: enforcer — when present
                ``_send_order`` wraps the insert with
                :meth:`TradingCapsEnforcer.guard_service_principal`
                so cap enforcement logic is exercised even on the
                strategy hot path (bypass is explicit at the call
                site). ``None`` preserves the
                direct-insert path (test fixtures that construct
                the engine without DI).
        """
        self.instrument = instrument
        self.execution_socket = execution_socket
        self.exchange = exchange
        self.cfg = cfg or EngineConfigModel()
        self.portfolio = PortfolioTracker(cash=self.cfg.initial_cash)
        self.risk = risk or RiskEvaluator(RiskConfigModel())
        self.position_qty = 0.0
        self.pool_spot_financing: SpotPoolFinancing | None = None
        self.cash_fill_log = CashFillLog()
        self.peak_equity = self.cfg.initial_cash
        self.entry_price: float | None = None
        self.instrument_specs = instrument_specs or {}
        self.order_in_flight = False
        self.last_sizing_refusal_reason = None
        self.booked_by_order: OrderedDict[str, Decimal] = OrderedDict()
        self.pending_coid_listener: Callable[[str | None, str | None], None] | None = None
        self._order_resolution: OrderResolutionGuard | None = None
        self.seen_exec_ids: OrderedDict[str, None] = OrderedDict()
        self.seen_exec_fingerprints: dict[str, FillEconomicFingerprint] = {}
        self._repository = repository
        self._outbox = outbox
        self._strategy_tag = strategy_tag
        self.wallet_public_id = wallet_public_id
        self.operator_public_id = operator_public_id
        self._ownership = ownership
        self._caps_enforcer = caps_enforcer
        self._shard_key = compute_shard_key(
            instrument=instrument,
            exchange=exchange,
            mode=self.mode,
            wallet_public_id=wallet_public_id,
            strategy_tag=strategy_tag,
        )

    @cached_property
    def _released_terminal_starts(self) -> OrderedDict[str, float]:
        """Retain the original time budget across release and stronger reports.

        Returns:
            First guard start times for the most recent ten thousand terminal orders.
        """
        return OrderedDict()

    @cached_property
    def pending_intents(self) -> dict[str, _PendingIntent]:
        """Keep independent guards when restart finds several orders on one engine.

        Returns:
            Working orders and terminal fills awaiting booking, keyed by client id.
        """
        return {}

    @property
    def pending_client_order_id(self) -> str | None:
        """Identify the latest outstanding order for diagnostics and dispatch checks.

        Returns:
            The last registered client id still guarded, or None when idle.
        """
        return next(reversed(self.pending_intents), None)

    @pending_client_order_id.setter
    def pending_client_order_id(self, value: str | None) -> None:
        """Replace the current submission and update the coordinator's routing index.

        Args:
            value: New client order id, or None to clear the current submission.
        """
        previous = self.pending_client_order_id
        if previous == value:
            return
        if previous is not None:
            self.clear_pending_intent(previous)
        if value is not None:
            self.track_pending_intent(value)

    @property
    def _in_flight_since(self) -> float | None:
        """Return the start timestamp of the latest guarded order, when present.

        Returns:
            Monotonic start timestamp of the latest guarded order, or ``None``.
        """
        cid = self.pending_client_order_id
        return None if cid is None else self.pending_intents[cid].since

    @_in_flight_since.setter
    def _in_flight_since(self, value: float | None) -> None:
        """Adjust the latest guarded order's start timestamp for timeout checks.

        Args:
            value: Monotonic timestamp to assign, or ``None`` for a no-op.
        """
        cid = self.pending_client_order_id
        if cid is not None and value is not None:
            self.pending_intents[cid].since = value

    @property
    def _pending_unknown(self) -> bool:
        """Return whether any guarded order has an unresolved UNKNOWN submit state.

        Returns:
            ``True`` if at least one pending intent is marked unknown.
        """
        return any(intent.unknown for intent in self.pending_intents.values())

    def _notify_pending_change(self, previous: str | None, value: str | None) -> None:
        """Update the coordinator's exact client-id route for a single order."""
        listener = getattr(self, "pending_coid_listener", None)
        if listener is not None:
            listener(previous, value)

    def track_pending_intent(self, client_order_id: str) -> None:
        """Track an order without displacing other guards on this engine.

        Args:
            client_order_id: Submitted or recovered order's client id.
        """
        if client_order_id not in self.pending_intents:
            self.pending_intents[client_order_id] = _PendingIntent(time.monotonic())
            self._notify_pending_change(None, client_order_id)
        self.order_in_flight = True

    def _build_strategy_insert_row(
        self, intent: _OrderIntent, identity: _OrderIdentity
    ) -> TradeCommandInsertRow:
        """Build the durable submit from the admitted quantity and lineage."""
        options = intent.options
        provenance = intent.provenance
        group_id = options.get("grouped_correlation_id")
        return {
            "command_type": OrderCommandEnum.SUBMIT,
            "shard_key": self._shard_key,
            "exchange": self.exchange,
            "instrument": self.instrument,
            "mode": self.mode,
            "strategy_id": intent.reason,
            "client_order_id": identity.client_order_id,
            "venue_client_id": identity.client_order_id,
            "side": intent.side,
            "order_type": "market",
            "quantity": intent.quantity,
            "price": intent.reference_price,
            "leverage": options.get("leverage"),
            "reduce_only": options.get("reduce_only", False),
            "status": TradeCommandStatusEnum.CREATED,
            "created_at": identity.timestamp,
            "correlation_id": group_id if group_id is not None else identity.client_order_id,
            "session_id": identity.session_id,
            "sequence_id": identity.sequence_id,
            "timestamp": identity.timestamp,
            "wallet_public_id": self.wallet_public_id or "",
            "operator_public_id": intent.operator_public_id,
            "source_surface": "strategy",
            "signal_public_id": provenance.signal_public_id,
            "ai_review_public_id": options.get("ai_review_public_id"),
            "origin": provenance.origin,
            "replay_window_start": provenance.replay_window_start,
            "replay_window_end": provenance.replay_window_end,
        }

    def _check_in_flight_timeout(self) -> None:
        """Expire each guard independently, preserving unknown submissions."""
        now = time.monotonic()
        for client_id, intent in tuple(self.pending_intents.items()):
            if intent.review_until is not None and now >= intent.review_until:
                self.clear_pending_intent(client_id)
                continue
            elapsed = now - intent.since
            quantity = intent.terminal_quantity
            timeout = self.IN_FLIGHT_TIMEOUT if quantity is None else self.TERMINAL_FILL_TIMEOUT
            if elapsed < timeout:
                continue
            if quantity is not None:
                logger.error(
                    "Terminal fill booking timed out for {} on {} after {:.1f}s "
                    "(booked {}, venue reported {}), releasing this guard with a potentially stale position",
                    client_id,
                    self.instrument,
                    elapsed,
                    self.booked_by_order.get(client_id, Decimal(0)),
                    quantity,
                )
            elif intent.unknown:
                logger.error(
                    f"Order {client_id} in-flight timeout after {elapsed:.1f}s for "
                    f"{self.instrument} but submit state is UNKNOWN — holding guard "
                    f"(no re-emission until venue verification resolves)"
                )
                continue
            else:
                logger.warning(
                    f"Order {client_id} in-flight timeout after {elapsed:.1f}s "
                    f"for {self.instrument}, clearing guard"
                )
            self.clear_pending_intent(client_id)

    def mark_pending_unknown(self, client_order_id: str) -> bool:
        """Flag the current pending order as having an UNKNOWN submit outcome.

        Only acts when the given client_order_id matches the current
        pending order (mirrors ``clear_pending_intent`` matching) so a
        stale event cannot freeze the guard for a newer order.

        Args:
            client_order_id: Order ID from the unknown event.

        Returns:
            True if the flag was set, False if ID did not match.
        """
        intent = self.pending_intents.get(client_order_id)
        if intent is None:
            return False
        intent.unknown = True
        return True

    def clear_pending_unknown(self, client_order_id: str) -> bool:
        """Resolve a previously UNKNOWN submit back to a known state.

        Called when a late ACCEPTED event arrives for the order: the
        in-flight guard stays held (the order is live, awaiting fills)
        but the timeout safety valve behaves normally again.

        Args:
            client_order_id: Order ID from the resolving event.

        Returns:
            True only when the order matched AND was actually flagged
            UNKNOWN (so callers can log the resolution without firing
            on every ordinary acceptance).
        """
        intent = self.pending_intents.get(client_order_id)
        if intent is None or not intent.unknown:
            return False
        intent.unknown = False
        return True

    def _close_superseded_spot_dust(self) -> None:
        """Reset the engine and portfolio after fill validation proves a pool change."""
        self.position_qty = 0.0
        self.entry_price = None
        self.pool_spot_financing = None
        held = self.portfolio.positions.get(self.instrument)
        if held is not None:
            held.quantity = 0.0
            held.average_price = 0.0

    @staticmethod
    def _preview_engine_position(
        old_qty: float,
        old_entry: float | None,
        position_delta: float,
        fill_price: float,
    ) -> tuple[float, float | None]:
        """Compute proposed engine position quantity and entry price without mutating."""
        new_qty = old_qty + position_delta
        if abs(new_qty) < 1e-12:
            return 0.0, None
        if old_qty <= 0 < new_qty or old_qty >= 0 > new_qty:
            return new_qty, fill_price
        same_side = (old_qty > 0.0 and position_delta > 0.0) or (
            old_qty < 0.0 and position_delta < 0.0
        )
        if old_entry is not None and same_side:
            return new_qty, weighted_average_price(
                abs(old_qty), old_entry, abs(position_delta), fill_price
            )
        return new_qty, old_entry

    def apply_fill(
        self,
        fill: ExecutionData,
        *,
        contract_size: Decimal | None = None,
        spot_financing: SpotFillFinancing | None = None,
        leverage: int | None = None,
        venue_payload: str | None = None,
    ) -> bool:
        """Apply a confirmed execution fill to engine state.

        Uses delta fields (last_size/last_price) for booking. Duplicate
        fills are detected by exec_id/trade_id and silently dropped.
        Clears the matching order's guard on a complete fill or when
        booked deltas cover the venue's reported terminal quantity.

        Args:
            fill: Execution event with delta fill data.
            contract_size: Linear multiplier verified at the fill's venue time, if supplied.
            spot_financing: Durable scoped financing classification resolved by
                the coordinator (``"spot"``, ``"margin"``, or ``"unknown"``).
            leverage: Direct in-memory order margin leverage when ``spot_financing``
                is omitted.
            venue_payload: Payload of the durable fill event, which tells whether
                the fill's time covers its whole quantity.

        Returns:
            True if fill was applied, False if duplicate.

        Raises:
            UnusableFillAmountError: The size, price, fee or proposed post-fill
                state cannot be booked cleanly. Nothing has changed.
        """
        if not fill_amounts_are_usable(
            fill.last_size,
            fill.last_price,
            fill.fee,
            context=FillUsabilityContext(
                instrument=self.instrument,
                exchange=self.exchange,
                side=fill.side,
                fee_asset=fill.fee_asset,
                multiplier=self._preliminary_fill_multiplier(contract_size),
            ),
        ):
            raise UnusableFillAmountError(f"unusable fill amounts for {fill.client_order_id}")
        guard_key = (
            fill.trade_id or f"fallback-{fill.client_order_id}-{fill.last_size}-{fill.last_price}"
        )
        fingerprint = self._execution_fingerprint(fill)
        if self._check_duplicate_fill(guard_key, fingerprint):
            return False
        multiplier = self._resolve_fill_multiplier(contract_size)
        fill_input = FillBookingInput(
            instrument=self.instrument,
            exchange=self.exchange,
            side=fill.side,
            fill_size=fill.last_size,
            fill_price=fill.last_price,
            fee=fill.fee,
            fee_asset=fill.fee_asset,
        )
        booking = resolve_fill_booking(fill_input)
        start_qty, start_financing = spot_pool_before_fill(
            self.exchange, self.position_qty, self.pool_spot_financing, spot_financing
        )
        reset_dust = not isclose(start_qty, self.position_qty, rel_tol=0.0, abs_tol=0.0)
        validate_spot_pool_financing(
            self.exchange,
            0.0 if reset_dust else self.position_qty,
            None if reset_dust else start_financing,
            spot_financing,
        )
        placed = place_cash_fill(
            self.cash_fill_log,
            0.0 if reset_dust else self.position_qty,
            None if reset_dust else self.entry_price,
            CashFillTerms(
                self.exchange,
                spot_financing,
                booking.signed_quantity,
                fill.last_price,
                fill_window(
                    fill.client_order_id, (fill.trade_id,), venue_payload, fill.executed_at
                ),
                fill.client_order_id,
            ),
        )
        raw_delta = booking.signed_quantity if placed.position is None else 0.0
        position_delta = resolve_effective_signed_quantity(
            self.exchange,
            0.0 if reset_dust else self.position_qty,
            raw_delta,
            spot_financing=spot_financing,
            leverage=leverage,
        )
        portfolio_pos = self.portfolio.positions.get(self.instrument)
        portfolio_qty = (
            0.0 if reset_dust else (portfolio_pos.quantity if portfolio_pos is not None else 0.0)
        )
        portfolio_delta = resolve_effective_signed_quantity(
            self.exchange,
            portfolio_qty,
            raw_delta,
            spot_financing=spot_financing,
            leverage=leverage,
        )
        new_qty, new_entry = self._preview_engine_position(
            0.0 if reset_dust else self.position_qty,
            None if reset_dust else self.entry_price,
            position_delta,
            fill.last_price,
        )
        if placed.position is not None:
            new_qty, new_entry = placed.position.quantity, placed.position.entry_price
        portfolio_booking = replace(
            booking,
            signed_quantity=portfolio_delta,
            realized_fee=booking.realized_fee - placed.realized_pnl,
        )
        if not (
            isfinite(position_delta)
            and isfinite(new_qty)
            and (new_entry is None or isfinite(new_entry))
            and self.portfolio.can_apply_fill(
                fill_input,
                portfolio_booking,
                multiplier=multiplier,
                reset_position=reset_dust,
            )
        ):
            raise UnusableFillAmountError(f"unusable post-fill state for {fill.client_order_id}")
        if multiplier is not None:
            self.portfolio.set_contract_multiplier(self.instrument, multiplier)
        if reset_dust:
            self._close_superseded_spot_dust()
        self._record_seen_execution(guard_key, fingerprint)
        self.portfolio.update_fill(
            self.instrument,
            fill.side,
            fill.last_size,
            fill.last_price,
            fill.fee,
            booking=portfolio_booking,
        )
        self.position_qty = new_qty
        self.entry_price = new_entry
        if placed.position is not None:
            held = self.portfolio.positions[self.instrument]
            held.quantity = new_qty
            held.average_price = new_entry or 0.0
        self.cash_fill_log = placed.log
        self.pool_spot_financing = next_spot_pool_financing(
            self.exchange,
            self.position_qty,
            self.pool_spot_financing,
            spot_financing,
        )
        self._count_booked_quantity(fill)
        if intent := self.pending_intents.get(fill.client_order_id):
            self._settle_pending_fill(fill, intent)
        return True

    @staticmethod
    def _execution_fingerprint(fill: ExecutionData) -> FillEconomicFingerprint:
        """Build the canonical economic fingerprint for one execution frame."""
        return normalize_fill_economic_fingerprint(
            FillEconomicFingerprint(
                client_order_id=fill.client_order_id,
                exchange_order_id=fill.exchange_order_id,
                side=fill.side,
                fill_size=fill.last_size,
                fill_price=fill.last_price,
                fee=fill.fee,
                fee_asset=fill.fee_asset,
            )
        )

    def _check_duplicate_fill(self, guard_key: str, fingerprint: FillEconomicFingerprint) -> bool:
        """Return True for an identical duplicate fill or raise on conflict."""
        if guard_key not in self.seen_exec_ids:
            return False
        recorded = self.seen_exec_fingerprints.get(guard_key)
        if recorded is not None and recorded != fingerprint:
            raise ConflictingFillError(
                f"conflicting duplicate execution {guard_key} for {self.instrument}"
            )
        logger.info(f"Duplicate execution {guard_key} ignored for {self.instrument}")
        return True

    def _record_seen_execution(self, guard_key: str, fingerprint: FillEconomicFingerprint) -> None:
        """Record a booked execution ID and its economic fingerprint within capacity."""
        self.seen_exec_ids[guard_key] = None
        self.seen_exec_fingerprints[guard_key] = fingerprint
        if len(self.seen_exec_ids) > 10_000:
            evicted, _ = self.seen_exec_ids.popitem(last=False)
            self.seen_exec_fingerprints.pop(evicted, None)

    def _count_booked_quantity(self, fill: ExecutionData) -> None:
        """Remember the gross quantity booked for each live order.

        The count outlives the in-flight guard: an order can be released
        and adopted again, and its terminal then still reports the fills
        booked before. The oldest orders are dropped beyond 10,000.
        """
        if self.exchange == ExchangeEnum.PAPER or not is_positive_finite(fill.last_size):
            return
        booked = self.booked_by_order.pop(fill.client_order_id, Decimal(0))
        self.booked_by_order[fill.client_order_id] = booked + Decimal(str(fill.last_size))
        if len(self.booked_by_order) > 10_000:
            self.booked_by_order.popitem(last=False)

    def _settle_pending_fill(self, fill: ExecutionData, intent: _PendingIntent) -> None:
        """Review a booked terminal before allowing sizing against the new position."""
        if intent.terminal_quantity is None:
            if fill.status == FillStatusEnum.FILLED:
                self.clear_pending_intent(fill.client_order_id)
            return
        self._review_terminal_fill(fill.client_order_id, intent)

    def _review_terminal_fill(self, client_id: str, intent: _PendingIntent) -> None:
        """Review each covered target once, within the original recovery budget."""
        booked = float(self.booked_by_order.get(client_id, Decimal(0)))
        if not covers_fill_quantity(booked, intent.terminal_quantity or 0.0):
            intent.review_until = None
        elif intent.review_until is None:
            intent.review_until = min(
                time.monotonic() + TERMINAL_REVIEW_SECONDS,
                intent.since + self.TERMINAL_FILL_TIMEOUT,
            )

    def hold_terminal_fill(self, client_order_id: str, reported_quantity: float | None) -> bool:
        """Hold positive terminal reports through booking and a bounded review.

        A resting order can outlive its submission guard. The coordinator
        verifies ownership before handing us a terminal. The wire carries
        no source count, so even a covered positive report gets one review
        interval. A stronger target can use only the remaining time.

        Args:
            client_order_id: Terminal order's client id.
            reported_quantity: Gross terminal quantity in venue units, when known.

        Returns:
            Whether the guard still protects an unbooked or provisional quantity.
        """
        intent = self.pending_intents.get(client_order_id)
        previous = intent.terminal_quantity if intent is not None else None
        quantity = max(previous or 0.0, reported_quantity or 0.0)
        if not is_positive_finite(quantity):
            return False
        now = time.monotonic()
        since = (
            intent.since
            if intent is not None and previous is not None
            else self._released_terminal_starts.get(client_order_id, now)
        )
        if now - since >= self.TERMINAL_FILL_TIMEOUT:
            self.clear_pending_intent(client_order_id)
            return False
        if intent is None:
            self.track_pending_intent(client_order_id)
            intent = self.pending_intents[client_order_id]
        if previous is None:
            intent.since = since
            logger.warning(
                "Holding signal admission for terminal order {} on {} through fill review "
                "(booked {}, venue reported {})",
                client_order_id,
                self.instrument,
                self.booked_by_order.get(client_order_id, Decimal(0)),
                quantity,
            )
        intent.terminal_quantity = quantity
        intent.unknown = False
        self._review_terminal_fill(client_order_id, intent)
        return True

    def clear_pending_intent(self, client_order_id: str) -> bool:
        """Clear in-flight state for a rejected or cancelled order.

        Only clears if the given client_order_id matches the current
        pending order, preventing stale events from clearing newer orders.

        Args:
            client_order_id: Order ID from the reject/cancel event.

        Returns:
            True if intent was cleared, False if ID did not match.
        """
        intent = self.pending_intents.pop(client_order_id, None)
        if intent is None:
            return False
        self.order_in_flight = bool(self.pending_intents)
        self._notify_pending_change(client_order_id, None)
        if intent.terminal_quantity is not None:
            self._released_terminal_starts[client_order_id] = intent.since
            if len(self._released_terminal_starts) > 10_000:
                self._released_terminal_starts.popitem(last=False)
            if self.terminal_fill_release_listener is not None:
                self.terminal_fill_release_listener(client_order_id, intent.terminal_quantity)
        return True

    def rearm_pending_intent(self, client_order_id: str) -> bool:
        """Refresh an adopted working order without replacing another order's guard.

        Args:
            client_order_id: The adopted order's client id.

        Returns:
            Whether the guard was armed or refreshed.
        """
        if self.order_in_flight:
            intent = self.pending_intents.get(client_order_id)
            if intent is None or intent.terminal_quantity is not None:
                return False
            intent.since = time.monotonic()
            return True
        self.track_pending_intent(client_order_id)
        return True

    @property
    def mode(self) -> ExecutionMode:
        """Get execution mode based on exchange type.

        Returns:
            "paper" for paper trading, "live" for real exchanges.
        """
        return (
            ExecutionModeEnum.PAPER
            if self.exchange == ExchangeEnum.PAPER
            else ExecutionModeEnum.LIVE
        )

    def _preliminary_fill_multiplier(self, contract_size: Decimal | None = None) -> Decimal | None:
        """Return the known linear contract multiplier without failing on a missing spec."""
        if self.exchange != ExchangeEnum.KRAKEN_FUTURES:
            return None
        if contract_size is not None:
            return contract_size
        spec = self.instrument_specs.get(self.instrument, InstrumentSpec())
        return linear_contract_size(
            spec.get("quantity_unit"),
            spec.get("contract_payoff_model"),
            spec.get("contract_size"),
        )

    def _resolve_fill_multiplier(self, contract_size: Decimal | None = None) -> Decimal | None:
        """Resolve the positive linear contract multiplier for futures instruments."""
        if self.exchange != ExchangeEnum.KRAKEN_FUTURES:
            return None
        multiplier = self._preliminary_fill_multiplier(contract_size)
        if multiplier is None:
            raise InstrumentSpecMissingError(f"Missing linear contract terms for {self.instrument}")
        return multiplier

    def _sync_portfolio_multiplier(self, contract_size: Decimal | None = None) -> float:
        """Synchronize and return the contract multiplier for monetary calculations."""
        multiplier = self._resolve_fill_multiplier(contract_size)
        if multiplier is None:
            return 1.0
        resolved = float(multiplier)
        self.portfolio.set_contract_multiplier(self.instrument, resolved)
        return resolved

    def _mark_to_market(self, last_close: float) -> float:
        """Calculate current equity and update peak equity.

        Computes total portfolio value as cash plus position value
        at current market price. Updates peak equity for drawdown tracking.

        Args:
            last_close: Current market price of the instrument.

        Returns:
            Current total equity value.
        """
        multiplier = self._sync_portfolio_multiplier()
        equity = self.portfolio.cash + self.position_qty * multiplier * last_close
        self.peak_equity = max(self.peak_equity, equity)
        logger.debug({"equity": equity, "peak": self.peak_equity})
        return equity

    async def _insert_strategy_trade_command(
        self,
        submission: TradeCommandSubmission,
        insert_row: TradeCommandInsertRow,
        *,
        ai_review_public_id: str | None,
        ai_review_dispatch_version: int | None,
        admission: _StrategyAdmissionContext | None = None,
    ) -> str:
        """Route the strategy emit through the appropriate caps gate.

        Returns the inserted command's durable ``public_id`` (the value a
        paired-execution leg binds to via ``command_public_id``), discarded
        by non-grouped callers.

        Three-way selection:
            1. ``ai_review_public_id`` set → AI-attribution guard
               (resolves user from cited row, runs caps). The yielded
               guard's ATTRIBUTED ``user_public_id`` and admission
               ``submitted_notional_usd`` are stamped onto the row —
               without the user stamp, AI-approved strategy commands
               would evade the rolling-notional and open-order
               history on every subsequent cap evaluation.
            2. caps_enforcer wired but no AI attribution →
               ``guard_service_principal`` (applies the live wallet
               order cap and snapshots the best-effort USD admission
               notional).
            3. No caps enforcer → direct insert for paper only.

        Args:
            submission: The constructed
                :class:`TradeCommandSubmission` (already carries
                attribution kwargs when present).
            insert_row: The pre-built
                :class:`TradeCommandInsertRow` for the SQL insert.
            ai_review_public_id: Optional citation from the
                ``SignalData`` envelope, threaded down through
                :meth:`execute_desired_units` → :meth:`_send_order`.
            ai_review_dispatch_version: Companion to the citation
                (transport-only).
            admission: Inventory owner and deferred cap exemption carried into
                the command's write transaction.
        """
        repository = self._repository
        if repository is None:
            raise RuntimeError("TradingEngineService repository not initialized")
        close_inventory_owner = admission.close_inventory_owner if admission is not None else None
        strategy_exemption = admission.cap_exemption if admission is not None else None
        if self._caps_enforcer is not None and ai_review_public_id is not None:
            async with self._caps_enforcer.guard_with_ai_review_attribution(
                submission,
                ai_review_public_id=ai_review_public_id,
                ai_review_dispatch_version=ai_review_dispatch_version,
            ) as guard:
                insert_row["user_public_id"] = guard.submission.user_public_id
                insert_row["submitted_notional_usd"] = guard.submitted_notional_usd
                command_public_id = await self._insert_owned_wallet_command(
                    repository,
                    insert_row,
                    close_inventory_owner,
                    cap_exemption=_merge_cap_exemptions(
                        strategy_exemption, pending_cap_exemption(guard)
                    ),
                )
                mark_cap_exemption_audited(guard)
            return command_public_id
        if self._caps_enforcer is not None:
            async with self._caps_enforcer.guard_service_principal(submission) as guard:
                insert_row["submitted_notional_usd"] = guard.submitted_notional_usd
                command_public_id = await self._insert_owned_wallet_command(
                    repository,
                    insert_row,
                    close_inventory_owner,
                    cap_exemption=_merge_cap_exemptions(
                        strategy_exemption, pending_cap_exemption(guard)
                    ),
                )
                mark_cap_exemption_audited(guard)
            return command_public_id
        if self.exchange != ExchangeEnum.PAPER:
            raise CapsViolationError(
                LIVE_ORDER_NOTIONAL_CAP_EXCEEDED, detail="Live caps enforcer unavailable"
            )
        _, command_public_id = await repository.insert_trade_command(
            insert_row, ownership=self._ownership
        )
        return command_public_id

    async def _insert_owned_wallet_command(
        self,
        repository: SQLAlchemyRepository,
        row: TradeCommandInsertRow,
        close_inventory_owner: CloseInventoryOwner | None = None,
        *,
        cap_exemption: PendingCapExemption | None = None,
    ) -> str:
        """Insert a strategy command with its ownership and wallet admission.

        The repository's central admission commits a live order's guard row in
        the command's transaction, or refuses the order; the guard is mirrored
        once the insert returns, so no live command exists unguarded.
        """
        admission = (
            wallet_command_admission(
                repository,
                row,
                close_inventory_owner=close_inventory_owner,
            )
            if cap_exemption is None
            else wallet_command_admission(
                repository,
                row,
                close_inventory_owner=close_inventory_owner,
                cap_exemption=cap_exemption,
            )
        )
        try:
            _, public_id = await repository.insert_trade_command(
                row, ownership=self._ownership, **_command_insert_options(admission)
            )
        except LiveSubmitRefusalError as exc:
            await persist_margin_residual_refusal_if_applicable(repository, row, exc)
            raise CapsViolationError(exc.refusal_reason) from exc
        except OrderResolutionRefusalError as exc:
            raise CapsViolationError(exc.refusal_reason, detail=exc.detail) from exc
        guard = self.order_resolution
        if guard is not None and is_live_create(row):
            guard.track(guard_row_for_command(row))
        return public_id

    @property
    def resolution_scope(self) -> GuardScope:
        """Return the wallet, exchange and instrument this engine's guards cover.

        Returns:
            The (wallet, exchange, instrument) scope of the engine's guards.
        """
        return (self.wallet_public_id or "", str(self.exchange), self.instrument)

    @property
    def order_resolution(self) -> OrderResolutionGuard | None:
        """Return the coordinator's resolution guard for a live engine, else None.

        Returns:
            The guard, or None for paper engines and engines built without one.
        """
        guard = getattr(self, "_order_resolution", None)
        return guard if self.mode == ExecutionModeEnum.LIVE else None

    @order_resolution.setter
    def order_resolution(self, guard: OrderResolutionGuard | None) -> None:
        """Attach the coordinator's resolution guard.

        Args:
            guard: The coordinator's guard, or None to detach it.
        """
        self._order_resolution = guard

    def _is_futures_contract_mode(self, spec: InstrumentSpec) -> bool:
        """Return whether the engine uses linear Kraken Futures contract sizing."""
        return (
            self.exchange == ExchangeEnum.KRAKEN_FUTURES
            and spec.get("quantity_unit") == "contract_count"
            and spec.get("native_order_quantity_unit") == "contract_count"
            and spec.get("contract_payoff_model") == "linear"
        )

    def _futures_submit_not_enabled(self) -> bool:
        """Return whether Kraken Futures order submission is disabled by the product gate."""
        return (
            self.exchange == ExchangeEnum.KRAKEN_FUTURES
            and product_execution_refusal(self.instrument, self.exchange) is not None
        )

    def _refuse_disabled_futures_submit(
        self, base_qty: Decimal, policy: LiveStrategyOrderPolicy | None
    ) -> bool:
        """Record and log a refusal when Kraken Futures order submission is disabled."""
        if not self._futures_submit_not_enabled():
            return False
        self.last_sizing_refusal_reason = "futures_execution_not_enabled"
        self._log_live_refusal(policy, base_qty, "futures_execution_not_enabled")
        return True

    def _resolve_live_spec(self) -> tuple[_ResolvedLiveSpec | None, str, str]:
        """Validate live instrument metadata for base-asset or Kraken Futures contract lots."""
        spec = self.instrument_specs.get(self.instrument, InstrumentSpec())
        lot = parse_positive_decimal(spec.get("lot_size"))
        if not spec.get("public_id") or lot is None:
            return None, "instrument-spec", "missing or unsupported live instrument specs"
        if (
            self.exchange != ExchangeEnum.KRAKEN_FUTURES
            and spec.get("quantity_unit") == "base_asset"
            and spec.get("native_order_quantity_unit") == "base_asset"
        ):
            return _ResolvedLiveSpec(False, lot, Decimal(1)), "", ""
        if self._is_futures_contract_mode(spec) and lot == lot.to_integral_value():
            multiplier = parse_positive_decimal(spec.get("contract_size"))
            if multiplier is None:
                return None, "contract-multiplier", "missing or invalid contract multiplier"
            return _ResolvedLiveSpec(True, lot, multiplier), "", ""
        return None, "instrument-spec", "missing or unsupported live instrument specs"

    def _live_lot(self) -> Decimal | None:
        """Return a real positive base-asset lot for a supported live venue operand."""
        resolved, _, _ = self._resolve_live_spec()
        if resolved is None:
            return None
        with localcontext(_LIVE_DECIMAL_CONTEXT):
            return resolved.lot * resolved.contract_size

    def _log_live_refusal(
        self, policy: LiveStrategyOrderPolicy | None, qty: Decimal, reason: str
    ) -> None:
        """Record the sizing decision and full strategy wallet context."""
        logger.error(
            "Live strategy order refused: strategy={} instrument={} qty={} order_base_qty={} cap={} wallet={} reason={}",
            policy.strategy_name if policy else self._strategy_tag or "unknown",
            self.instrument,
            qty,
            policy.order_base_qty if policy else None,
            policy.max_order_base_qty if policy else None,
            self.wallet_public_id,
            reason,
        )

    def _live_policy_limits(
        self,
        policy: LiveStrategyOrderPolicy | None,
        *,
        requires_order_qty: bool = True,
    ) -> tuple[Decimal, Decimal | None] | str:
        """Validate live strategy policy caps and return (max_cap, order_base_qty) or refusal."""
        if policy is None or policy.wallet_public_id != self.wallet_public_id:
            return "missing or mismatched live strategy policy"
        raw_cap: object = policy.max_order_base_qty
        if raw_cap is None:
            return "missing live strategy max_order_base_qty"
        cap = parse_positive_decimal(raw_cap)
        if cap is None:
            return "invalid live strategy cap"
        return self._resolve_policy_order_qty(policy, cap, requires_order_qty=requires_order_qty)

    def _resolve_policy_order_qty(
        self,
        policy: LiveStrategyOrderPolicy,
        cap: Decimal,
        *,
        requires_order_qty: bool = True,
    ) -> tuple[Decimal, Decimal | None] | str:
        """Validate policy.order_base_qty against max_order_base_qty and backend state."""
        raw_order_qty: object = policy.order_base_qty
        if raw_order_qty is None:
            if requires_order_qty and policy.registry_name != "oneshot_roundtrip":
                return "missing live strategy order_base_qty"
            order_qty: Decimal | None = None
        else:
            order_qty = parse_positive_decimal(raw_order_qty)
            if order_qty is None:
                return "invalid live strategy order_base_qty"
            if order_qty > cap:
                return "order_base_qty exceeds live strategy cap"
        if self._repository is None or self._outbox is None:
            return "live strategy orders require a repository and outbox"
        return cap, order_qty

    def _live_refusal_reason(
        self,
        qty: Decimal,
        policy: LiveStrategyOrderPolicy | None,
        *,
        requires_order_qty: bool = True,
    ) -> str | None:
        """Check the same live admission conditions before assembly and submit."""
        limits = self._live_policy_limits(policy, requires_order_qty=requires_order_qty)
        if isinstance(limits, str):
            return limits
        cap, order_qty = limits
        return _live_limit_excess(qty, cap, order_qty if requires_order_qty else None)

    def _admit_serialized_live_quantity(
        self,
        venue_qty: Decimal,
        base_qty: Decimal,
        policy: LiveStrategyOrderPolicy | None,
        *,
        requires_order_qty: bool = True,
        allow_over_cap_close: bool = False,
    ) -> _LiveQuantity | None:
        """Check policy caps on base_qty and verify lossless Float serialization of venue_qty."""
        reason = self._live_refusal_reason(base_qty, policy, requires_order_qty=requires_order_qty)
        over_cap = allow_over_cap_close and reason == _OVER_STRATEGY_CAP and not requires_order_qty
        if reason is not None and not over_cap:
            self.last_sizing_refusal_reason = reason
            self._log_live_refusal(policy, base_qty, reason)
            return None
        serialized = float(venue_qty)
        if Decimal(str(serialized)) != venue_qty:
            self.last_sizing_refusal_reason = "float-roundtrip"
            self._log_live_refusal(policy, base_qty, "quantity cannot round-trip through Float")
            return None
        return _LiveQuantity(venue_qty, serialized, base_qty, requires_order_qty, over_cap)

    def _prepare_futures_contract_quantity(
        self,
        quantity: Decimal,
        resolved: _ResolvedLiveSpec,
        policy: LiveStrategyOrderPolicy | None,
        *,
        requires_order_qty: bool = True,
        allow_over_cap_close: bool = False,
    ) -> _LiveQuantity | None:
        """Convert a base-asset quantity to whole Kraken Futures contracts in Decimal."""
        with localcontext(_LIVE_DECIMAL_CONTEXT):
            raw_contracts = quantity / resolved.contract_size
            if raw_contracts < Decimal(1) or (raw_contracts // resolved.lot) <= 0:
                self.last_sizing_refusal_reason = "contract-zero"
                self._log_live_refusal(policy, quantity, "contract count rounds to zero")
                return None
            integral_contracts = raw_contracts.to_integral_value()
            if raw_contracts != integral_contracts or (integral_contracts % resolved.lot) != 0:
                self.last_sizing_refusal_reason = "fractional-contracts"
                self._log_live_refusal(
                    policy, quantity, "quantity is not a whole number of contracts"
                )
                return None
            base_qty = integral_contracts * resolved.contract_size
        return self._admit_serialized_live_quantity(
            integral_contracts,
            base_qty,
            policy,
            requires_order_qty=requires_order_qty,
            allow_over_cap_close=allow_over_cap_close,
        )

    def _prepare_live_quantity(
        self,
        quantity: Decimal,
        policy: LiveStrategyOrderPolicy | None,
        *,
        requires_order_qty: bool = True,
        allow_over_cap_close: bool = False,
        floor_contracts: bool = False,
    ) -> _LiveQuantity | None:
        """Snap or convert once and admit the exact quantity that will be serialized."""
        resolved, code, message = self._resolve_live_spec()
        if resolved is None:
            self.last_sizing_refusal_reason = code
            self._log_live_refusal(policy, quantity, message)
            return None
        if resolved.is_contracts:
            if floor_contracts:
                quantity = _snap_live_quantity(quantity, resolved.lot * resolved.contract_size)
            return self._prepare_futures_contract_quantity(
                quantity,
                resolved,
                policy,
                requires_order_qty=requires_order_qty,
                allow_over_cap_close=allow_over_cap_close,
            )
        snapped = _snap_live_quantity(quantity, resolved.lot)
        if snapped <= 0:
            self.last_sizing_refusal_reason = "lot-zero"
            self._log_live_refusal(policy, quantity, "quantity rounds to zero lots")
            return None
        return self._admit_serialized_live_quantity(
            snapped,
            snapped,
            policy,
            requires_order_qty=requires_order_qty,
            allow_over_cap_close=allow_over_cap_close,
        )

    def _send_quantity(
        self, size: float | Decimal | _LiveQuantity, policy: LiveStrategyOrderPolicy | None
    ) -> float | None:
        """Recheck live admission before allocating any order identity."""
        self.last_sizing_refusal_reason = None
        if self.exchange == ExchangeEnum.PAPER:
            if isinstance(size, _LiveQuantity):
                raise TypeError("Paper orders require a paper quantity")
            return float(size)
        if not isinstance(size, _LiveQuantity):
            quantity = Decimal(str(size))
            if not quantity.is_finite() or quantity <= 0:
                self.last_sizing_refusal_reason = "invalid-quantity"
                self._log_live_refusal(policy, quantity, "invalid live order quantity")
                return None
            prepared = self._prepare_live_quantity(quantity, policy)
            if prepared is None or self._refuse_disabled_futures_submit(
                prepared.base_amount, policy
            ):
                return None
            return prepared.serialized
        reason = self._live_refusal_reason(
            size.base_amount, policy, requires_order_qty=size.requires_order_qty
        )
        if reason is not None and not (size.over_cap and reason == _OVER_STRATEGY_CAP):
            self.last_sizing_refusal_reason = reason
            self._log_live_refusal(policy, size.base_amount, reason)
            return None
        if self._refuse_disabled_futures_submit(size.base_amount, policy):
            return None
        return size.serialized

    async def refuse_claimed_oneshot_signal(
        self,
        policy: LiveStrategyOrderPolicy | None,
        signal_public_id: str | None,
        reason: str,
    ) -> bool:
        """Close an unclaimed one-shot leg as an incident after a live refusal.

        Args:
            policy: Resolved live policy identifying a one-shot strategy.
            signal_public_id: Claimed signal identifier from the signal envelope.
            reason: Concise incident reason written to the journal.

        Returns:
            True when an unclaimed active leg transitioned to an incident.
        """
        if (
            policy is None
            or policy.registry_name != "oneshot_roundtrip"
            or not signal_public_id
            or self._repository is None
            or not self.wallet_public_id
        ):
            return False

        refusal = SignalRefusal(
            strategy_name=policy.strategy_name,
            signal_public_id=signal_public_id,
            wallet_public_id=self.wallet_public_id,
            exchange=str(self.exchange),
            instrument=self.instrument,
            shard_key=self._shard_key,
            reason=reason,
            ownership=self._ownership,
        )
        try:
            return await workflow.refuse_oneshot_signal(self._repository, refusal)
        except ShardOwnershipError, RoundtripStoreError:
            return False

    async def _prove_over_cap_close_exemption(
        self, side: TradeSide, size: float | Decimal | _LiveQuantity, options: _OrderOptions
    ) -> tuple[bool, PendingCapExemption | None]:
        """Prove a pure close above the strategy cap without writing an orphan audit row.

        Sizing cannot read the database, so it marks such a close and this
        check verifies the reduction proof before returning a deferred
        :class:`PendingCapExemption` to stage inside the order's write transaction.
        """
        if not isinstance(size, _LiveQuantity) or not size.over_cap:
            return True, None
        assert self._repository is not None, "Live sizing requires a repository"
        order = LiveHaltOrder(
            exchange=str(self.exchange),
            wallet_public_id=self.wallet_public_id,
            side=side,
            quantity=size.serialized,
            native_instrument=self.instrument,
            leverage=options.get("leverage"),
            reduce_only=options.get("reduce_only", False),
        )
        try:
            await prove_reduction_exemption(
                self._repository,
                order,
                LiveSubmitRefusalError(_OVER_STRATEGY_CAP),
            )
        except LiveSubmitRefusalError as refusal:
            self.last_sizing_refusal_reason = refusal.refusal_reason
            self._log_live_refusal(options.get("policy"), size.base_amount, refusal.refusal_reason)
            return False, None
        return True, PendingCapExemption(order=order, caps=(_OVER_STRATEGY_CAP,))

    async def _send_order(
        self,
        side: TradeSide,
        size: float | Decimal | _LiveQuantity,
        price: float,
        reason: str,
        signaled_at: float | None = None,
        **options: Unpack[_OrderOptions],
    ) -> _OrderDispatch | None:
        """Admit and dispatch a market order, returning no ids on refusal."""
        policy = options.get("policy")
        quantity = self._send_quantity(size, policy)
        allowed, cap_exemption = (
            (False, None)
            if quantity is None
            else await self._prove_over_cap_close_exemption(side, size, options)
        )
        if quantity is None or not allowed:
            provenance = options.get("provenance")
            signal_id = provenance.signal_public_id if provenance is not None else None
            await self.refuse_claimed_oneshot_signal(
                policy, signal_id, self.last_sizing_refusal_reason or "live-quantity"
            )
            return None
        if cap_exemption is not None:
            options = {**options, "cap_exemption": cap_exemption}
        if policy is not None and policy.registry_name == "oneshot_roundtrip":
            return await self._dispatch_oneshot_order(side, quantity, price, options)
        instrument_public_id = self.instrument_specs.get(self.instrument, {}).get("public_id")
        if options.get("ai_review_public_id") is not None and instrument_public_id is None:
            raise InstrumentSpecMissingError(
                f"AI-attributed strategy emit for {self.instrument!r} requires a resolved spec id"
            )
        intent = _OrderIntent(
            side=side,
            quantity=quantity,
            reason=reason,
            reference_price=price if self.exchange == ExchangeEnum.PAPER else None,
            signaled_at=(
                dt.datetime.fromtimestamp(signaled_at, tz=dt.UTC)
                if signaled_at is not None
                else None
            ),
            operator_public_id=(
                policy.operator_public_id if policy else self.operator_public_id or None
            ),
            options=options,
            provenance=options.get("provenance") or _StrategyOrderProvenance(),
        )
        topic = order_command_topic(self.exchange, self.instrument, OrderCommandEnum.SUBMIT)
        tracker = self.execution_socket.tracker
        identity = _OrderIdentity(
            str(uuid7()), dt.datetime.now(dt.UTC), tracker.session_id, tracker.next_sequence(topic)
        )
        command_public_id = identity.client_order_id
        if self._repository is not None:
            command_public_id = await self._persist_strategy_order(
                intent, identity, instrument_public_id
            )
        if self._outbox is not None:
            self._outbox.notify()
            logger.debug(f"Durable command written, outbox notified: {identity.client_order_id}")
        else:
            await self._publish_paper_order(intent, identity, topic)
        return _OrderDispatch(identity.client_order_id, command_public_id)

    async def _dispatch_oneshot_order(
        self,
        side: TradeSide,
        quantity: float,
        price: float,
        options: _OrderOptions,
    ) -> _OrderDispatch | None:
        """Admit one journaled round-trip command and notify the outbox after commit.

        Args:
            side: Prepared order side.
            quantity: Exact final base quantity that passed the live cap.
            price: Reference price used only to quote notional.
            options: Signal provenance and the trusted live policy.

        Returns:
            The dispatch ids when the journal inserted a command, otherwise None.
        """
        policy = options.get("policy")
        provenance = options.get("provenance") or _StrategyOrderProvenance()
        if policy is None or self._repository is None or not self.wallet_public_id:
            self._log_live_refusal(policy, Decimal(str(quantity)), "one-shot order is unavailable")
            await self.refuse_claimed_oneshot_signal(
                policy, provenance.signal_public_id, "oneshot-unavailable"
            )
            return None
        try:
            limit_price = None
            if self._caps_enforcer is not None and side == TradeSideEnum.BUY:
                limit_price = await claimed_buy_limit(
                    self._repository, policy.strategy_name, provenance.signal_public_id
                )
                if limit_price is None:
                    await self.refuse_claimed_oneshot_signal(
                        policy, provenance.signal_public_id, "price-evidence"
                    )
                    return None
            notional = await self._quote_oneshot_notional(side, quantity, policy, limit_price)
        except CapsViolationError as exc:
            reason = exc.cap_type if exc.cap_type in LIVE_SUBMIT_REFUSAL_CODES else "caps-violation"
            await self.refuse_claimed_oneshot_signal(
                policy,
                provenance.signal_public_id,
                reason,
            )
            if side == TradeSideEnum.SELL and reason in LIVE_HALT_RETRYABLE_CODES:
                self.last_sizing_refusal_reason = reason
                return None
            raise
        result = await self._admit_oneshot_order(side, quantity, price, options, notional)
        if result is None or not result.handled or result.client_order_id is None:
            return None
        if result.command_public_id is None:
            return None
        self._track_oneshot_guard(result.client_order_id, side, quantity)
        if self._outbox is not None:
            self._outbox.notify()
        return _OrderDispatch(result.client_order_id, result.command_public_id)

    def _track_oneshot_guard(self, client_order_id: str, side: TradeSide, quantity: float) -> None:
        """Mirror the guard that the one-shot journal committed with its command.

        The guard row is written in the journal's transaction, so a one-shot
        command never exists, and the outbox is never notified, without it.
        """
        guard = self.order_resolution
        if guard is None:
            return
        guard.track(
            {
                "wallet_public_id": self.wallet_public_id,
                "exchange": str(self.exchange),
                "client_order_id": client_order_id,
                "instrument": self.instrument,
                "side": str(side),
                "quantity": quantity,
                "opened_at": dt.datetime.now(dt.UTC),
            }
        )

    async def _quote_oneshot_notional(
        self,
        side: TradeSide,
        quantity: float,
        policy: LiveStrategyOrderPolicy,
        limit_price: float | None = None,
    ) -> float | None:
        """Quote admission notional before the journal transaction starts.

        Args:
            side: Prepared order side.
            quantity: Exact final base quantity.
            policy: Trusted live policy.
            limit_price: Durable price ceiling for a bounded BUY.

        Returns:
            The quoted notional, or None when no enforcer is configured.
        """
        if self._caps_enforcer is None or (side == TradeSideEnum.BUY and limit_price is None):
            return None
        submission = TradeCommandSubmission(
            user_public_id=None,
            operator_public_id=policy.operator_public_id,
            wallet_public_id=self.wallet_public_id or None,
            instrument_public_id=self.instrument_specs.get(self.instrument, {}).get("public_id"),
            command_type=OrderCommandEnum.SUBMIT,
            side=side,
            order_type="limit" if limit_price is not None else "market",
            quantity=Decimal(str(quantity)),
            price=None if limit_price is None else Decimal(str(limit_price)),
            source_surface="strategy",
            idempotency_key=None,
            execution_exchange=self.exchange,
            ai_review_public_id=None,
            ai_review_dispatch_version=None,
        )
        async with self._caps_enforcer.guard_service_principal(submission) as guard:
            mark_cap_exemption_audited(guard)
            return guard.submitted_notional_usd

    async def _admit_oneshot_order(
        self,
        side: TradeSide,
        quantity: float,
        price: float,
        options: _OrderOptions,
        notional: float | None,
    ) -> AdmissionResult | None:
        """Lock the journal and insert the matching command, or refuse the order.

        Args:
            side: Prepared order side.
            quantity: Exact final base quantity.
            price: Reference price carried into the admission proof.
            options: Signal provenance and the trusted live policy.
            notional: Quoted USD notional, when an enforcer is configured.

        Returns:
            The admission result, or None when the store or shard check fails.
        """
        policy = options.get("policy")
        provenance = options.get("provenance") or _StrategyOrderProvenance()
        if policy is None or self._repository is None:
            return None
        strength = provenance.signal_strength
        if strength is None:
            strength = float("nan")
        request = AdmissionRequest(
            strategy_name=policy.strategy_name,
            signal_public_id=provenance.signal_public_id or "",
            exchange=str(self.exchange),
            instrument=self.instrument,
            wallet_public_id=self.wallet_public_id,
            operator_public_id=policy.operator_public_id,
            side=provenance.signal_side or "",
            strength=strength,
            origin=provenance.origin,
            quantity=Decimal(str(quantity)),
            cap=policy.max_order_base_qty,
            now=dt.datetime.now(dt.UTC),
            shard_key=self._shard_key,
            engine_position_qty=self.position_qty,
            engine_in_flight=self.order_in_flight,
            engine_pending=self.pending_client_order_id,
            command_side="buy" if side == TradeSideEnum.BUY else "sell",
            reference_price=price,
            leverage=None,
            reduce_only=False,
            submitted_notional_usd=notional,
            ownership=self._ownership,
            identity_factory=self._oneshot_command_identity,
            exempted_caps=(
                cap_exemption.caps
                if (cap_exemption := options.get("cap_exemption")) is not None
                else ()
            ),
        )
        try:
            return await workflow.admit_oneshot(self._repository, request)
        except (ShardOwnershipError, RoundtripStoreError) as error:
            self._log_live_refusal(policy, Decimal(str(quantity)), "one-shot admission failed")
            if isinstance(error, RoundtripStoreError):
                await self.refuse_claimed_oneshot_signal(
                    policy, provenance.signal_public_id, "admission-store"
                )
            return None

    def _oneshot_command_identity(self) -> CommandIdentity:
        """Allocate command identity only after the journal accepts the leg.

        Returns:
            The identity consumed by the admission insert.
        """
        topic = order_command_topic(self.exchange, self.instrument, OrderCommandEnum.SUBMIT)
        tracker = self.execution_socket.tracker
        client_order_id = str(uuid7())
        return CommandIdentity(
            client_order_id=client_order_id,
            command_public_id=str(uuid7()),
            session_id=tracker.session_id,
            sequence_id=tracker.next_sequence(topic),
            created_at=dt.datetime.now(dt.UTC),
        )

    async def _persist_strategy_order(
        self, intent: _OrderIntent, identity: _OrderIdentity, instrument_public_id: str | None
    ) -> str:
        """Insert one admitted order through its existing attribution guard."""
        ai_review_public_id = intent.options.get("ai_review_public_id")
        ai_review_dispatch_version = intent.options.get("ai_review_dispatch_version")
        policy = intent.options.get("policy")
        submission = TradeCommandSubmission(
            user_public_id=None,
            operator_public_id=intent.operator_public_id,
            wallet_public_id=self.wallet_public_id or None,
            instrument_public_id=instrument_public_id,
            command_type=OrderCommandEnum.SUBMIT,
            side=intent.side,
            order_type="market",
            quantity=Decimal(str(intent.quantity)),
            price=None,
            source_surface="strategy",
            idempotency_key=None,
            execution_exchange=self.exchange,
            leverage=intent.options.get("leverage"),
            reduce_only=intent.options.get("reduce_only", False),
            ai_review_public_id=ai_review_public_id,
            ai_review_dispatch_version=ai_review_dispatch_version,
            client_order_id=identity.client_order_id,
        )
        return await self._insert_strategy_trade_command(
            submission,
            self._build_strategy_insert_row(intent, identity),
            ai_review_public_id=ai_review_public_id,
            ai_review_dispatch_version=ai_review_dispatch_version,
            admission=_StrategyAdmissionContext(
                close_inventory_owner=policy.close_inventory_owner if policy else None,
                cap_exemption=intent.options.get("cap_exemption"),
            ),
        )

    async def _publish_paper_order(
        self, intent: _OrderIntent, identity: _OrderIdentity, topic: str
    ) -> None:
        """Preserve the paper direct-publish path when no outbox is configured."""
        provenance = intent.provenance
        order = OrderRequestData(
            public_id=identity.client_order_id,
            timestamp=identity.timestamp,
            session_id=identity.session_id,
            sequence_id=identity.sequence_id,
            strategy_id=intent.reason,
            instrument=self.instrument,
            mode=self.mode,
            side=intent.side,
            order_type=OrderTypeEnum.MARKET,
            quantity=intent.quantity,
            price=intent.reference_price,
            client_order_id=identity.client_order_id,
            exchange=self.exchange,
            strategy_tag=self._strategy_tag,
            signaled_at=intent.signaled_at,
            leverage=intent.options.get("leverage"),
            reduce_only=intent.options.get("reduce_only", False),
            wallet_public_id=self.wallet_public_id,
            operator_public_id=intent.operator_public_id,
            origin=provenance.origin,
            replay_window_start=provenance.replay_window_start,
            replay_window_end=provenance.replay_window_end,
        )
        await self.execution_socket.send(topic, order, flags=zmq.NOBLOCK)
        if self._repository is not None:
            await self._repository.update_trade_command_status(
                public_id=identity.client_order_id,
                new_status=TradeCommandStatusEnum.DIRECT_DISPATCHED,
                bus_time=identity.timestamp,
                session_id=identity.session_id,
                sequence_id=identity.sequence_id,
                dispatched_at=identity.timestamp,
                attempt_count=1,
            )
        logger.debug(f"Published order command (direct): {identity.client_order_id}")

    def _cap_opening_size(
        self, opening_qty: float, current_price: float, closing_proceeds: float = 0.0
    ) -> float:
        """Apply leverage, cash, and lot-size constraints to the opening portion.

        For flip transitions, closing_proceeds estimates the cash freed by
        closing the existing position so the opening cap reflects post-close state.
        A paper flip pays fees on both portions. Keep the existing sizing
        reserve as a floor even when simulated fees are disabled.

        Args:
            opening_qty: Unsigned quantity for the new direction.
            current_price: Current market price.
            closing_proceeds: Estimated cash from closing the existing position.

        Returns:
            Capped and rounded opening quantity (unsigned).
        """
        self._sync_portfolio_multiplier()
        fee_rate = self.cfg.fee_bps / 10_000.0
        exposure = self.portfolio.notional_exposure(self.instrument, current_price)
        base_cash = (
            self.portfolio.cash - exposure
            if self.position_qty < 0
            else self.portfolio.cash + closing_proceeds
        )
        specs = self.instrument_specs.get(self.instrument, InstrumentSpec())
        if self.exchange == ExchangeEnum.PAPER:
            paper_rate = get_bootstrap_settings().paper_fee_rate(specs.get("source_exchange"))
            base_cash -= closing_proceeds * paper_rate
            fee_rate = max(fee_rate, paper_rate)
        reserve = max(0.01, base_cash * 1e-3)
        cash_avail = max(base_cash - reserve, 0.0)
        effective_cash = cash_avail / (1.0 + fee_rate)
        post_close_exposure = max(exposure - closing_proceeds, 0.0)
        opening_qty = self.risk.cap_size_by_leverage(
            post_close_exposure, effective_cash, current_price, opening_qty
        )
        max_size_by_cash = effective_cash / current_price if current_price > 0 else 0.0
        opening_qty = max(min(opening_qty, max_size_by_cash), 0.0)
        if self.exchange != ExchangeEnum.PAPER:
            return opening_qty
        lot = float(specs.get("lot_size", 0.0))
        tick = float(specs.get("tick_size", 0.0))
        return self.risk.round_size(opening_qty, lot, current_price, tick)

    def _classify_delta(self, desired_units: float, abs_delta: float) -> tuple[float, float]:
        """Split position delta into closing and opening portions.

        For flip transitions the closing portion is unconstrained, while
        the opening portion will be subject to cash and leverage caps.

        Args:
            desired_units: Target position size.
            abs_delta: Absolute size of the position change.

        Returns:
            Tuple of (closing_qty, opening_qty), both unsigned.
        """
        crosses_zero = (self.position_qty > 0 and desired_units < 0) or (
            self.position_qty < 0 and desired_units > 0
        )
        is_opening = (self.position_qty <= 0 and desired_units > 0) or (
            self.position_qty >= 0 and desired_units < 0
        )
        if crosses_zero:
            closing = abs(self.position_qty)
            return closing, abs_delta - closing
        if is_opening:
            return 0.0, abs_delta
        is_reducing = abs(desired_units) < abs(self.position_qty)
        if is_reducing:
            return abs_delta, 0.0
        return 0.0, abs_delta

    def prepare_desired_units(
        self,
        desired_units: float | Decimal,
        current_price: float,
        policy: LiveStrategyOrderPolicy | None = None,
        *,
        allow_over_cap_close: bool = False,
        max_close_base_qty: Decimal | None = None,
    ) -> PreparedStrategyOrder | None:
        """Size a strategy order and check live admission before group creation.

        Args:
            desired_units: Signed target position.
            current_price: Reference price for risk sizing.
            policy: Persisted live strategy cap and identity, when applicable.
            allow_over_cap_close: Whether to defer the strategy cap to durable proof.
            max_close_base_qty: Maximum base quantity for a live long close.
                Paper accepts and ignores it.

        Returns:
            A prepared order if the target warrants an eligible submission.
        """
        self.last_sizing_refusal_reason = None
        if self.order_in_flight:
            self.last_sizing_refusal_reason = "order-in-flight"
            logger.warning(
                f"Order {self.pending_client_order_id} still in flight for "
                f"{self.instrument}, dropping signal"
            )
            return None
        if self.exchange == ExchangeEnum.PAPER:
            return self._prepare_paper_order(float(desired_units), current_price)
        return self._prepare_live_order(
            desired_units, current_price, policy, allow_over_cap_close, max_close_base_qty
        )

    def _prepare_paper_order(
        self, desired_units: float, current_price: float
    ) -> PreparedStrategyOrder | None:
        """Keep paper sizing and peak-equity updates on their existing path."""
        delta = desired_units - self.position_qty
        if abs(delta) < 1e-12:
            return None
        equity = self._mark_to_market(current_price)
        side = TradeSideEnum.BUY if delta > 0 else TradeSideEnum.SELL
        closing, opening = self._classify_delta(desired_units, abs(delta))
        if opening > 0:
            if self.risk.can_open_new_trade(equity, self.peak_equity):
                proceeds = closing * current_price if closing > 0 else 0.0
                opening = self._cap_opening_size(opening, current_price, proceeds)
            else:
                opening = 0.0
        specs = self.instrument_specs.get(self.instrument, InstrumentSpec())
        size = self.risk.round_down_to_step(closing + opening, float(specs.get("lot_size", 0.0)))
        if size <= 0:
            return None
        return PreparedStrategyOrder(
            side,
            size,
            closing > 0 and opening <= 0,
            self.position_qty,
            self.pending_client_order_id,
            self.peak_equity,
        )

    def _live_opening_qty(
        self,
        opening: Decimal,
        closing: Decimal,
        current_price: float,
        policy: LiveStrategyOrderPolicy | None,
    ) -> Decimal:
        """Apply synthetic cash caps to opening size except for live one-shot BUYs."""
        if opening <= 0:
            return opening
        if policy is not None and policy.registry_name == "oneshot_roundtrip":
            return opening
        allowed = self._cap_opening_size(
            float("inf"), current_price, float(closing) * current_price
        )
        return min(opening, Decimal(str(allowed)))

    def _admit_live_opening(
        self,
        target_qty: Decimal,
        closing: Decimal,
        opening: Decimal,
        policy: LiveStrategyOrderPolicy | None,
    ) -> Decimal | None:
        """Validate opening policy and defer reversals that exceed the order target."""
        if opening <= 0:
            return opening
        limits = self._live_policy_limits(policy)
        if isinstance(limits, str):
            reason: str | None = limits
        else:
            cap, order_qty = limits
            if closing > 0 and order_qty is not None and closing + opening > order_qty:
                logger.info(
                    "reversal_open_leg_deferred: instrument={} wallet={} closing_base_qty={} "
                    "deferred_open_base_qty={} order_base_qty={}",
                    self.instrument,
                    self.wallet_public_id,
                    closing,
                    opening,
                    order_qty,
                )
                return Decimal(0)
            reason = _live_limit_excess(target_qty, cap, order_qty)
        if reason is None:
            return opening
        self.last_sizing_refusal_reason = reason
        self._log_live_refusal(policy, target_qty, reason)
        return None

    def _apply_live_drawdown_gate(
        self,
        opening: Decimal,
        closing: Decimal,
        equity: float,
        policy: LiveStrategyOrderPolicy | None,
    ) -> Decimal | None:
        """Block new opening risk during drawdown while preserving pure closes."""
        peak = max(self.peak_equity, equity)
        if opening <= 0 or self.risk.can_open_new_trade(equity, peak):
            return opening
        if closing <= 0:
            self.last_sizing_refusal_reason = "drawdown"
            self._log_live_refusal(policy, opening, "drawdown limit reached")
            return None
        return Decimal(0)

    def _live_reduce_only(self, closing: Decimal, opening: Decimal) -> bool:
        """Return whether a live order is a pure close on a reduce-only-capable venue."""
        return (
            closing > 0
            and opening <= 0
            and venue_supports_reduce_only(self.exchange, leverage=self.cfg.leverage)
        )

    def _live_position_in_base(
        self, position: float, desired_decimal: Decimal, policy: LiveStrategyOrderPolicy | None
    ) -> Decimal | None:
        """Resolve the current engine position in base-asset units."""
        if self.exchange != ExchangeEnum.KRAKEN_FUTURES:
            return self._live_sizing_position(Decimal(str(position)), desired_decimal, policy)
        resolved, code, message = self._resolve_live_spec()
        if resolved is None:
            self.last_sizing_refusal_reason = code
            self._log_live_refusal(policy, abs(desired_decimal), message)
            return None
        self.portfolio.set_contract_multiplier(self.instrument, float(resolved.contract_size))
        return self._live_sizing_position(
            Decimal(str(position)) * resolved.contract_size, desired_decimal, policy
        )

    def _resolve_live_target_decimal(
        self,
        desired_units: float | Decimal,
        current_price: float,
        policy: LiveStrategyOrderPolicy | None,
    ) -> Decimal | None:
        """Validate live sizing operands and return the exact Decimal target."""
        desired_decimal = _coerce_finite_decimal(desired_units)
        if desired_decimal is not None and isfinite(self.position_qty) and isfinite(current_price):
            return desired_decimal
        self.last_sizing_refusal_reason = "invalid-sizing"
        self._log_live_refusal(policy, Decimal("NaN"), "invalid live sizing inputs")
        return None

    def _bound_live_close(
        self,
        closing: Decimal,
        target: Decimal,
        maximum: Decimal | None,
        policy: LiveStrategyOrderPolicy | None,
    ) -> Decimal | None:
        """Apply a valid ceiling to a long flatten or report invalid use."""
        if maximum is None:
            return closing
        if target != 0:
            reason = "close-maximum-requires-flat-target"
        elif self.position_qty < 0:
            reason = "close-maximum-requires-long"
        elif not maximum.is_finite() or maximum <= 0:
            reason = "invalid-close-maximum"
        else:
            return min(closing, maximum)
        self.last_sizing_refusal_reason = reason
        self._log_live_refusal(policy, maximum, reason)
        return None

    def _prepare_live_order(
        self,
        desired_units: float | Decimal,
        current_price: float,
        policy: LiveStrategyOrderPolicy | None,
        allow_over_cap_close: bool,
        max_close_base_qty: Decimal | None,
    ) -> PreparedStrategyOrder | None:
        """Combine the closing and cash-limited opening quantities before lot snapping."""
        desired_decimal = self._resolve_live_target_decimal(desired_units, current_price, policy)
        if desired_decimal is None:
            return None
        position = self.position_qty
        with localcontext(_LIVE_DECIMAL_CONTEXT):
            exact_position = self._live_position_in_base(position, desired_decimal, policy)
            if exact_position is None:
                return None
            equity = self.portfolio.cash + float(exact_position) * current_price
            peak = max(self.peak_equity, equity)
            delta = desired_decimal - exact_position
            requested_close, opening = _split_live_delta(exact_position, delta)
            closing = self._bound_live_close(
                requested_close, desired_decimal, max_close_base_qty, policy
            )
            if closing is None:
                return None
            if abs(delta) < Decimal("1e-12"):
                self.last_sizing_refusal_reason = "target-reached"
                return None
            admitted_opening = self._admit_live_opening(
                abs(desired_decimal), closing, opening, policy
            )
            if admitted_opening is None:
                return None
            gated_opening = self._apply_live_drawdown_gate(
                admitted_opening, closing, equity, policy
            )
            if gated_opening is None:
                return None
            opening = self._live_opening_qty(gated_opening, closing, current_price, policy)
            size = self._prepare_live_quantity(
                closing + opening,
                policy,
                requires_order_qty=opening > 0,
                allow_over_cap_close=allow_over_cap_close,
                floor_contracts=max_close_base_qty is not None,
            )
        if size is None or self._refuse_disabled_futures_submit(size.base_amount, policy):
            return None
        side = TradeSideEnum.BUY if delta > 0 else TradeSideEnum.SELL
        return PreparedStrategyOrder(
            side,
            size,
            self._live_reduce_only(closing, opening),
            position,
            self.pending_client_order_id,
            peak,
        )

    def _live_sizing_position(
        self,
        projected: Decimal,
        desired_decimal: Decimal,
        policy: LiveStrategyOrderPolicy | None,
    ) -> Decimal:
        """Recover whole venue lots from float noise when sizing a live close.

        The projection is a float sum of fills. One bit below a whole lot would
        floor the close one lot short and leave dust, or refuse a futures close
        as fractional. Only a difference of a few units in the last place of
        the float counts as noise, so a real remainder, such as one left by a
        base-asset fee, is never rounded up. A one-shot close may differ by
        more, because its journal then checks the size against proven fills.

        Args:
            projected: Projected position in base-asset units.
            desired_decimal: Signed target position.
            policy: Policy of the strategy that closes, when known.

        Returns:
            The whole-lot position for a flat target, otherwise the projection.
        """
        if desired_decimal != 0:
            return projected
        lot = self._live_lot()
        if lot is None:
            return projected
        nearest = (projected / lot).to_integral_value() * lot
        if policy is not None and policy.registry_name == "oneshot_roundtrip":
            return nearest if projection_matches(projected, nearest) else projected
        return nearest if within_close_noise(projected, nearest) else projected

    async def execute_desired_units(
        self,
        desired_units: float | Decimal,
        current_price: float,
        signaled_at: float | None = None,
        **options: Unpack[StrategySignalOrderOptions],
    ) -> str | None:
        """Execute a desired position change using the admitted quantity.

        Args:
            desired_units: Signed target position.
            current_price: Reference price for sizing and paper fills.
            signaled_at: Unix time when the strategy emitted the signal.
            **options: Signal lineage, persisted policy and any prepared order.

        Returns:
            The durable command ID when the order is accepted, or None.
        """
        prepared = options.get("prepared")
        policy = options.get("policy")
        signal_public_id = options.get("signal_public_id")
        if prepared is None:
            self._check_in_flight_timeout()
            prepared = await prepare_configured_strategy_order(
                self, desired_units, current_price, policy
            )
            if prepared is None:
                await self.refuse_claimed_oneshot_signal(
                    policy, signal_public_id, self.last_sizing_refusal_reason or "sizing"
                )
                return None
        if not self._prepared_order_is_current(prepared, policy):
            await self.refuse_claimed_oneshot_signal(policy, signal_public_id, "stale-prepared")
            return None
        reason = ENGINE_BUY_ID if prepared.side == TradeSideEnum.BUY else ENGINE_SELL_ID
        dispatch = await self._send_order(
            side=prepared.side,
            size=prepared.quantity,
            price=current_price,
            reason=reason,
            signaled_at=signaled_at,
            leverage=self.cfg.leverage,
            reduce_only=prepared.reduce_only,
            ai_review_public_id=options.get("ai_review_public_id"),
            ai_review_dispatch_version=options.get("ai_review_dispatch_version"),
            grouped_correlation_id=options.get("grouped_correlation_id"),
            provenance=_StrategyOrderProvenance(
                signal_public_id=signal_public_id,
                origin=options.get("origin", "live"),
                replay_window_start=options.get("replay_window_start"),
                replay_window_end=options.get("replay_window_end"),
                signal_side=options.get("signal_side"),
                signal_strength=options.get("signal_strength"),
            ),
            policy=policy,
        )
        if dispatch is None:
            return None
        self.peak_equity = max(self.peak_equity, prepared.peak_equity)
        self._record_order_dispatch(dispatch)
        return dispatch.command_public_id

    def _prepared_order_is_current(
        self, prepared: PreparedStrategyOrder, policy: LiveStrategyOrderPolicy | None
    ) -> bool:
        """Refuse to send a stale size after awaiting paired-group creation."""
        if (
            not self.order_in_flight
            and self.position_qty == prepared.position_qty
            and self.pending_client_order_id == prepared.pending_client_order_id
        ):
            return True
        if isinstance(prepared.quantity, _LiveQuantity):
            self._log_live_refusal(
                policy, prepared.quantity.exact, "position or pending intent changed"
            )
        return False

    def _record_order_dispatch(self, dispatch: _OrderDispatch) -> None:
        """Track accepted intent only after the send succeeds."""
        self.track_pending_intent(dispatch.client_order_id)


async def prepare_configured_strategy_order(
    engine: TradingEngineService,
    desired_units: float | Decimal,
    current_price: float,
    policy: LiveStrategyOrderPolicy | None,
    max_close_base_qty: Decimal | None = None,
) -> PreparedStrategyOrder | None:
    """Reconsider a strategy cap refusal only under the current durable opt-in."""
    prepared = engine.prepare_desired_units(
        desired_units, current_price, policy, max_close_base_qty=max_close_base_qty
    )
    if (
        prepared is None
        and engine.last_sizing_refusal_reason == _OVER_STRATEGY_CAP
        and engine._repository is not None
        and await read_reduction_cap_exemption(engine._repository)
    ):
        return engine.prepare_desired_units(
            desired_units,
            current_price,
            policy,
            allow_over_cap_close=True,
            max_close_base_qty=max_close_base_qty,
        )
    return prepared
