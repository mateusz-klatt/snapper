"""Market data, trading event, and system message schemas for ZMQ messaging.

This module defines Pydantic models representing all entities that flow through
the ZMQ messaging bus. Each entity inherits StrictDataSchema which provides id
(UUID7), type (Literal discriminator), and timestamp (bus creation time).

These schemas serve as the single source of truth for both ZMQ transport and
REST API responses. Domain-specific timestamps (open_at, fired_at, executed_at,
created_at) are separate from the bus timestamp.

Market data classes:
    TickData: Real-time bid/ask/last price snapshot.
    CandleData: OHLCV candle data for a specific timeframe.
    TradeData: Individual trade execution data.

Trading event classes:
    SignalData: Trading signal with direction and strength.
    ExecutionData: Order fill/execution details.
    OrderData: Current order state and fill progress.
    PositionData: Portfolio position snapshot.

Order command classes:
    OrderRequestData: Order submission request.
    OrderCancelData: Order cancellation request.
    OrderReplaceData: Order modification request.
    OrderEventData: Lightweight order lifecycle event.

System message classes:
    HeartbeatData: Component health heartbeat.
    SettingChangedData: Configuration change notification.
    SymbolAliasUpdateData: Symbol alias cache invalidation.
    ReplayStartData: Historical data replay start marker.
    ReplayEndData: Historical data replay end marker.
"""

import json
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from decimal import InvalidOperation
from typing import Literal
from typing import Protocol
from typing import Self
from typing import TypedDict
from typing import Unpack
from typing import cast

from pydantic import Field
from pydantic import GetJsonSchemaHandler
from pydantic import PrivateAttr
from pydantic import ValidationInfo
from pydantic import field_validator
from pydantic import model_validator
from pydantic.config import ExtraValues
from pydantic.config import JsonDict
from pydantic.json_schema import JsonSchemaValue
from pydantic_core import CoreSchema

from snapper.api.schemas.base import StrictBody
from snapper.api.schemas.base import StrictDataSchema
from snapper.api.schemas.portfolio import PortfolioReconciliationView
from snapper.application.trade.execution_modifiers import inert_flags as ignored_order_flags
from snapper.core.json_types import JsonObject
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import FrameOrigin
from snapper.core.types import MarketDataExchange
from snapper.core.types import OrderEventType
from snapper.core.types import OrderExchange
from snapper.core.types import PairedExecutionPolicy
from snapper.core.types import PositionFinancing
from snapper.infrastructure.network.egress_models import EgressPoolStatusSnapshot
from snapper.infrastructure.network.egress_models import EgressTransferInterfaceSnapshot
from snapper.interface.websocket.schemas import ExecutionMode
from snapper.interface.websocket.schemas import FillStatus
from snapper.interface.websocket.schemas import HealthStatus
from snapper.interface.websocket.schemas import OrderType
from snapper.interface.websocket.schemas import TradeSide


def _omit_json_schema_default(schema: JsonDict) -> None:
    """Drop a runtime default so generated clients can omit the field."""
    schema.pop("default", None)


class TickData(StrictDataSchema[Literal["tick"]]):
    """Real-time price tick snapshot from an exchange.

    Represents a point-in-time snapshot of bid/ask prices and last trade.
    Used for real-time price monitoring and spread calculations.

    Attributes:
        instrument: Trading pair symbol (e.g., 'BTC-USD').
        exchange: Source exchange producing this tick data.
        volume: Trading volume for the current period.
        bid: Best bid price (highest buy order).
        ask: Best ask price (lowest sell order).
        last: The venue's best available estimate of the executable price at
            that instant, from the evidence that venue actually delivers: the
            venue's own trade print where the feed delivers prints; the
            midpoint of the venue's two-sided top-of-book quote where the feed
            delivers a book and no usable print. Never an externally-sourced
            reference rate, an index, a mark price, or a previous-session
            close. Where a venue publishes a reference or index alongside the
            book it belongs in its own named field, never here.
        is_delayed: Whether the feed delivers ticks with an exchange-mandated
            delay (Kraken FCM / TradFi index futures = ~10 min). Strategies
            must gate on this flag before treating the price as current.
        is_extended_hours: Whether the tick occurred during extended trading
            hours (TradFi overnight session). ``None`` means the feed does
            not distinguish extended-hours ticks.
        source_at: Venue time of the tick. Absent when the feed did not
            provide one. Strategies that age a tick use this field and not
            the bus receipt time.
    """

    type: Literal["tick"] = "tick"
    instrument: str
    exchange: MarketDataExchange
    volume: float
    bid: float | None = None
    ask: float | None = None
    last: float | None = None
    is_delayed: bool = False
    is_extended_hours: bool | None = None
    origin: FrameOrigin = "live"
    replay_window_start: datetime | None = None
    replay_window_end: datetime | None = None
    source_at: datetime | None = None


class CandleData(StrictDataSchema[Literal["candle"]]):
    """OHLCV candlestick data for technical analysis.

    Represents aggregated price action over a specific timeframe.
    Used by strategies for pattern recognition and indicator calculation.

    Attributes:
        instrument: Trading pair symbol (e.g., 'BTC-USD').
        exchange: Source exchange producing this candle data.
        timeframe: Candle duration (e.g., '1m', '1h', '1d').
        open_at: Exchange-provided candle interval start time.
        open: Opening price of the candle.
        high: Highest price during the candle.
        low: Lowest price during the candle.
        close: Closing price of the candle — the venue's best available
            estimate of the executable price at the bar boundary, from the
            evidence that venue actually delivers: trade prints where the feed
            delivers prints, otherwise the midpoint of the venue's two-sided
            top-of-book quote. Never an externally-sourced reference rate, an
            index, a mark price, or a previous-session close, and never mixed
            with a different convention across the bar's other price columns.
        volume: Total traded volume during the candle.
        vwap: Volume-weighted average price (optional).
        trades: Number of trades in the candle (optional).
        complete: Whether this bar's window has closed. False marks a
            provisional intra-minute update of a still-forming bar (the
            "living" candle a UI redraws in place); True marks the final bar
            for its window. Defaults True so existing producers (warmup
            projections, backtest replay) are unaffected.
    """

    type: Literal["candle"] = "candle"
    instrument: str
    exchange: MarketDataExchange
    timeframe: str
    open_at: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float
    vwap: float | None = None
    trades: int | None = None
    complete: bool = True
    origin: FrameOrigin = "live"
    replay_window_start: datetime | None = None
    replay_window_end: datetime | None = None


class TradeData(StrictDataSchema[Literal["trade"]]):
    """Individual trade execution from the market.

    Represents a single trade that occurred on the exchange.
    Used for trade tape analysis and market activity monitoring.

    Attributes:
        instrument: Trading pair symbol (e.g., 'BTC-USD').
        exchange: Source exchange where the trade occurred.
        executed_at: Exchange-provided trade execution timestamp.
        price: Execution price of the trade.
        volume: Size of the trade.
        side: Trade direction ('buy'/'sell') if available.
        trade_id: Exchange-provided trade identifier for deduplication.
    """

    type: Literal["trade"] = "trade"
    instrument: str
    exchange: MarketDataExchange
    executed_at: datetime | None = None
    price: float
    volume: float
    side: str | None = None
    trade_id: str | None = None
    origin: FrameOrigin = "live"
    replay_window_start: datetime | None = None
    replay_window_end: datetime | None = None


@dataclass(frozen=True)
class _WireStrengthContext:
    """Validation context carrying the exact Decimal strength parsed from JSON text."""

    exact: Decimal


class _SignalJsonValidateOptions(TypedDict, total=False):
    """Keyword options forwarded to BaseModel.model_validate_json."""

    strict: bool | None
    extra: ExtraValues | None
    context: object
    by_alias: bool | None
    by_name: bool | None


def _extract_wire_strength(json_data: str | bytes | bytearray) -> Decimal | None:
    """Extract the exact Decimal strength token from a raw JSON signal frame."""
    try:
        text = json_data.decode("utf-8") if isinstance(json_data, (bytes, bytearray)) else json_data
        parsed: object = json.loads(text, parse_float=Decimal, parse_int=Decimal)
    except (UnicodeDecodeError, ValueError):
        return None
    if not isinstance(parsed, dict):
        return None
    raw_strength: object = parsed.get("strength")
    return raw_strength if isinstance(raw_strength, Decimal) else None


class SignalData(StrictDataSchema[Literal["signal"]]):
    """Trading signal generated by a strategy.

    Represents a recommendation to enter or exit a position.
    Signals are published to the messaging bus for execution.

    Attributes:
        instrument: Target trading pair symbol.
        exchange: Target exchange for execution.
        side: Recommended direction ('buy' or 'sell').
        strength: Signal confidence in [0.0, 1.0] for paper/non-live frames,
            or non-negative target base quantity on live exchanges.
        max_close_base_qty: Optional exact ceiling for a live flat target's
            long close. Serialized as a decimal string. Paper accepts and ignores it.
        reason: Human-readable explanation for the signal.
        price: Suggested entry/exit price (optional).
        strategy_name: Name of the generating strategy (optional).
        fired_at: Domain timestamp when the signal was generated.
        ai_review_public_id: Optional citation for an AI delegate
            CONSULT outcome. Populated by the strategy primitive
            after a successful ``create_ai_review_and_await``;
            threaded end-to-end into the trader-coordinator's
            attribution-aware caps gate so caps violations on the
            approved trade fan out under the AI delegate's identity.
        ai_review_dispatch_version: Companion to ``ai_review_public_id``
            for the bridge dedup contract. Carried end-to-end as
            transport-only — the strategy citation validator does
            not compare it; the bus publisher reads dispatch_version
            from the cited row at publish time. The carried value
            exists so a future enhancement can enable comparison.
    """

    type: Literal["signal"] = "signal"
    instrument: str
    exchange: OrderExchange
    side: TradeSide
    strength: float = Field(ge=0.0, allow_inf_nan=False)
    max_close_base_qty: Decimal | None = Field(
        default=None, gt=0, allow_inf_nan=False, exclude_if=lambda quantity: quantity is None
    )
    reason: str
    price: float | None = None
    strategy_name: str | None = None
    fired_at: datetime
    wallet_public_id: str = ""
    operator_public_id: str | None = None
    user_public_id: str | None = None
    ai_review_public_id: str | None = None
    ai_review_dispatch_version: int | None = None
    paired_group_id: str | None = None
    paired_group_size: int | None = None
    paired_group_index: int | None = None
    paired_group_policy: PairedExecutionPolicy | None = None
    paired_group_key: str | None = None
    origin: FrameOrigin = "live"
    replay_window_start: datetime | None = None
    replay_window_end: datetime | None = None
    _wire_strength: Decimal | None = PrivateAttr(default=None)

    @property
    def strength_decimal(self) -> Decimal:
        """Return the exact Decimal signal strength preserved from wire parsing.

        Returns:
            Exact wire Decimal strength when available, or Decimal from strength.
        """
        return (
            self._wire_strength if self._wire_strength is not None else Decimal(str(self.strength))
        )

    @classmethod
    def model_validate_json(
        cls,
        json_data: str | bytes | bytearray,
        **options: Unpack[_SignalJsonValidateOptions],
    ) -> Self:
        """Deserialize a raw JSON signal frame while preserving exact Decimal strength.

        Args:
            json_data: Raw JSON string or UTF-8 bytes from the wire.
            **options: Standard Pydantic JSON validation keyword options.

        Returns:
            Validated SignalData instance with exact strength_decimal preserved.
        """
        wire_strength = _extract_wire_strength(json_data)
        if wire_strength is not None and options.get("context") is None:
            options["context"] = _WireStrengthContext(wire_strength)
        return super().model_validate_json(json_data, **options)

    @field_validator("max_close_base_qty", mode="before", json_schema_input_type=str | None)
    @classmethod
    def _require_exact_close_maximum(cls, value: object, info: ValidationInfo) -> object:
        """Require a decimal string on the wire to avoid rounding a JSON number."""
        if info.mode != "json" or value is None:
            return value
        if not isinstance(value, str):
            raise ValueError("max_close_base_qty must be a decimal string")
        try:
            return Decimal(value)
        except InvalidOperation as exc:
            raise ValueError("max_close_base_qty must be a decimal string") from exc

    @model_validator(mode="after")
    def _validate_signal_strength_bounds(self, info: ValidationInfo) -> Self:
        """Preserve wire Decimal strength and enforce the 1.0 ceiling on non-live signals."""
        ctx = info.context
        exact = ctx.exact if isinstance(ctx, _WireStrengthContext) else Decimal(str(self.strength))
        if exact < Decimal(0):
            raise ValueError("Signal strength must be non-negative")
        if (self.exchange == ExchangeEnum.PAPER or self.origin != "live") and exact > Decimal(1):
            raise ValueError("Paper and non-live signals require strength <= 1.0")
        self._wire_strength = exact
        return self

    @model_validator(mode="after")
    def _paper_requires_strategy_name(self) -> Self:
        """Paper signals require strategy_name for topic derivation."""
        if self.exchange == ExchangeEnum.PAPER and not self.strategy_name:
            raise ValueError(
                "Paper signals require strategy_name to be set "
                "for topic derivation (signals.paper.{instrument}.{strategy_name})"
            )
        return self

    @model_validator(mode="after")
    def _paired_group_fields_consistent(self) -> Self:
        """A grouped signal carries a full, consistent paired-group descriptor.

        Either every paired-group field is unset (a standalone signal) or
        all are set together with ``paired_group_size >= 2``,
        ``0 <= paired_group_index < paired_group_size`` and a non-empty
        ``paired_group_key``. This is the fail-closed origination check for
        the paired-execution guard; the descriptor is carried transport-only
        on the downstream schemas. ``paired_group_key`` is the canonical
        sorted ``{exchange}:{instrument}:{mode}`` leg-set key that lets the
        arming barrier validate a group's full leg set from any single leg.
        """
        if self.paired_group_id is None:
            if (
                self.paired_group_size is not None
                or self.paired_group_index is not None
                or self.paired_group_policy is not None
                or self.paired_group_key is not None
            ):
                raise ValueError(
                    "paired_group_size, paired_group_index, paired_group_policy "
                    "and paired_group_key require paired_group_id to be set"
                )
            return self
        size = self.paired_group_size
        index = self.paired_group_index
        if (
            size is None
            or index is None
            or self.paired_group_policy is None
            or self.paired_group_key is None
        ):
            raise ValueError(
                "a paired group requires paired_group_size, paired_group_index, "
                "paired_group_policy and paired_group_key alongside paired_group_id"
            )
        if not self.paired_group_id.strip():
            raise ValueError("paired_group_id must be a non-empty group identifier")
        if not self.paired_group_key.strip():
            raise ValueError("paired_group_key must be a non-empty group key")
        if size < 2:
            raise ValueError("paired_group_size must be >= 2 for a paired group")
        if not 0 <= index < size:
            raise ValueError("paired_group_index must satisfy 0 <= index < paired_group_size")
        return self


class ExecutionData(StrictDataSchema[Literal["execution"]]):
    """Order fill/execution details from an exchange.

    Represents a completed or partial fill of an order.
    Contains all information needed for trade tracking and P&L calculation.

    Attributes:
        trade_id: Unique fill/trade ID from exchange (e.g., Kraken exec_id).
            May be None for exchanges that don't provide it.
        exchange_order_id: Exchange-assigned order ID (e.g., Kraken txid).
            May be None if exchange hasn't assigned an ID yet.
        client_order_id: Our generated order ID (e.g., 'signal-a1b2c3d4').
        instrument: Trading pair symbol.
        exchange: Exchange where the fill occurred.
        side: Trade direction ('buy' or 'sell').
        size: Cumulative filled quantity across all fills for the order.
        price: Cumulative average execution price across all fills.
        last_size: Incremental quantity filled by this execution event (delta).
        last_price: Price of the incremental fill (delta).
        fee: Transaction fee charged.
        fee_asset: Currency of the fee (e.g., 'USD', 'BTC').
        status: Fill status ('filled', 'partial', etc.).
        executed_at: Timestamp of the fill.
    """

    type: Literal["execution"] = "execution"
    trade_id: str | None = None
    exchange_order_id: str | None = None
    client_order_id: str
    instrument: str
    exchange: OrderExchange
    side: TradeSide
    size: float
    price: float
    last_size: float
    last_price: float
    fee: float
    fee_asset: str
    status: FillStatus
    executed_at: datetime
    wallet_public_id: str = ""
    operator_public_id: str | None = None
    user_public_id: str | None = None
    liquidity_role: str = "unknown"
    paired_group_id: str | None = None
    paired_group_size: int | None = None
    paired_group_index: int | None = None
    paired_group_policy: PairedExecutionPolicy | None = None


ORDER_TERM_FIELDS = frozenset({"post_only", "inert_flags"})
"""Additional order fields that strict web clients must opt into during rollout."""


class OrderData(StrictDataSchema[Literal["order"]]):
    """Current state of an order.

    Used for both ZMQ event publishing and REST API responses.
    Published on orders.events.{exchange}.{instrument}.{status} topics.

    INVARIANT: The 'status' field MUST match the topic suffix.

    Attributes:
        exchange_order_id: Exchange-assigned order ID (e.g., Kraken txid).
            May be None before exchange ACK (e.g., for 'submitted' event).
        client_order_id: Our generated order ID (e.g., 'signal-a1b2c3d4').
        instrument: Trading pair symbol.
        exchange: Exchange where the order is placed.
        side: Order direction ('buy' or 'sell').
        status: Event type matching topic suffix (OrderEventType, excludes 'execution').
        order_type: Type of order ('market', 'limit', etc.).
        size: Total order size.
        filled_size: Amount filled so far.
        price: Limit price (for limit orders).
        average_price: Average fill price (for partial fills).
        reason: Optional rejection/failure reason (for 'rejected' status).
        time_in_force: Order time-in-force setting.
        error: Error message if order failed.
        created_at: Order creation timestamp.
        updated_at: Last status update timestamp.
        leverage: Requested margin leverage, absent for cash orders.
        reduce_only: Whether the caller requested a position reduction only.
        post_only: Whether the caller requested maker-only execution.
        inert_flags: Requested terms ignored by paper execution. These are
            derived from the execution venue and persisted order terms.
        idempotency_key: The idempotency key the caller sent when creating the
            parent plan. Set only on ``GET /api/orders`` rows and only for the
            plan's creator, so a mobile client can settle a create whose
            outcome was unknown. Always None on published order events.
    """

    type: Literal["order"] = "order"
    exchange_order_id: str | None = None
    client_order_id: str
    instrument: str
    exchange: OrderExchange
    mode: ExecutionMode = ExecutionModeEnum.LIVE
    side: TradeSide
    status: str
    order_type: OrderType
    size: float
    filled_size: float
    price: float | None = None
    average_price: float | None = None
    reason: str | None = None
    time_in_force: str | None = None
    error: str | None = None
    created_at: datetime
    updated_at: datetime | None = None
    leverage: int | None = None
    reduce_only: bool = False
    wallet_public_id: str = ""
    operator_public_id: str | None = None
    user_public_id: str | None = None
    plan_public_id: str | None = None
    paired_group_id: str | None = None
    paired_group_size: int | None = None
    paired_group_index: int | None = None
    paired_group_policy: PairedExecutionPolicy | None = None
    idempotency_key: str | None = None
    post_only: bool = Field(default_factory=bool)
    inert_flags: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def _disclose_paper_terms(self) -> Self:
        """Report paper terms consistently for stored orders and status events."""
        self.inert_flags = []
        if self.exchange == ExchangeEnum.PAPER or self.mode == ExecutionModeEnum.PAPER:
            self.inert_flags = list(
                ignored_order_flags(
                    ExchangeEnum.PAPER,
                    leverage=self.leverage,
                    post_only=self.post_only,
                    reduce_only=self.reduce_only,
                )
            )
        return self


_POSITION_DISPLAY_FIELD_NAMES = frozenset({"is_dust", "quantity_decimals", "price_decimals"})


class PositionDisplayFields(StrictBody):
    """Dust flag and display precision shared by position payloads.

    Position and open-cycle payloads stay flat JSON objects. Their JSON
    schemas reference this component with ``allOf`` so generated clients
    declare the three fields once.
    """

    is_dust: bool = Field(
        default=False,
        json_schema_extra=_omit_json_schema_default,
        description=(
            "True when a non-zero quantity lot-rounds to zero, the "
            "lot-rounded absolute quantity is below the venue minimum "
            "order size, or the USD notional is below "
            "POSITION_DUST_NOTIONAL_THRESHOLD. An exact zero quantity is "
            "not dust. The notional rule is skipped when the USD rate or "
            "derivative contract value is unknown."
        ),
    )
    quantity_decimals: int | None = Field(
        default=None,
        description="Decimal places of the instrument lot step. Null when lot size is absent.",
    )
    price_decimals: int | None = Field(
        default=None,
        description="Decimal places of the instrument tick size. Null when tick size is absent.",
    )


class _DisplaySchemaGenerator(Protocol):
    """JSON schema generator that can register one model."""

    def generate_inner(self, schema: CoreSchema) -> JsonSchemaValue:
        """Return the JSON schema for a core schema."""
        ...


class _HandlerWithSchemaGenerator(Protocol):
    """JSON schema handler that exposes its generator."""

    generate_json_schema: _DisplaySchemaGenerator


def _display_component_ref(handler: GetJsonSchemaHandler) -> JsonSchemaValue:
    """Register the shared display fields and return their component reference.

    Args:
        handler: Pydantic JSON schema handler for the payload model.

    Returns:
        A ``$ref`` to ``PositionDisplayFields``.
    """
    generator = cast(_HandlerWithSchemaGenerator, handler).generate_json_schema
    return generator.generate_inner(PositionDisplayFields.__pydantic_core_schema__)


def _schema_without_display_fields(schema: JsonSchemaValue) -> JsonSchemaValue:
    """Copy a payload schema with the shared display fields removed.

    Args:
        schema: Inline payload schema that still lists every field.

    Returns:
        Object schema of the payload fields other than the display fields.
    """
    raw_properties = schema.get("properties")
    kept: dict[str, object] = {}
    if isinstance(raw_properties, dict):
        kept = {
            str(name): value
            for name, value in raw_properties.items()
            if str(name) not in _POSITION_DISPLAY_FIELD_NAMES
        }
    remainder: JsonSchemaValue = {"type": "object", "properties": kept}
    raw_required = schema.get("required")
    if isinstance(raw_required, list):
        remainder["required"] = [str(name) for name in raw_required]
    return remainder


def _copy_schema_text(source: JsonSchemaValue, target: JsonSchemaValue) -> None:
    """Copy title and description onto a composed schema.

    Args:
        source: Inline schema that already carries the model text.
        target: Composed schema that should keep that text.
    """
    for key in ("title", "description"):
        value = source.get(key)
        if isinstance(value, str):
            target[key] = value


def _compose_position_display_schema(
    core_schema: CoreSchema,
    handler: GetJsonSchemaHandler,
) -> JsonSchemaValue:
    """Build an allOf schema that references the shared display fields.

    Args:
        core_schema: Core schema of the payload model.
        handler: Pydantic JSON schema handler.

    Returns:
        JSON schema whose instance shape is the flat payload object.
    """
    own = handler(core_schema)
    composed: JsonSchemaValue = {
        "allOf": [
            _display_component_ref(handler),
            _schema_without_display_fields(own),
        ],
    }
    _copy_schema_text(own, composed)
    return composed


class PositionDisplayComposition(PositionDisplayFields):
    """Payload base that publishes display fields as one schema component."""

    @classmethod
    def __get_pydantic_json_schema__(
        cls,
        core_schema: CoreSchema,
        handler: GetJsonSchemaHandler,
    ) -> JsonSchemaValue:
        """Emit display fields through the shared component reference.

        Args:
            core_schema: Core schema of the payload model.
            handler: Pydantic JSON schema handler.

        Returns:
            JSON schema for the flat payload object.
        """
        return _compose_position_display_schema(core_schema, handler)


class PositionData(PositionDisplayComposition, StrictDataSchema[Literal["position"]]):
    """Portfolio position snapshot.

    Represents a single position in the portfolio.
    Used for both ZMQ event publishing and REST API responses.
    The inherited ``timestamp`` field carries the last-update time.

    Attributes:
        instrument: Trading pair native symbol (e.g. "BTC-USD").
        instrument_public_id: UUID7 of the underlying ``instruments``
            row. Surfaces here so iOS reduce/close mutations can
            target the position with a single
            ``CreateOrderCommand`` payload (which requires
            ``instrument_public_id`` per
            ``CreateOrderBody``) without an extra symbol -> id
            lookup round-trip.
        exchange: Exchange where the position is held.
        quantity: Position size (positive for long, negative for short).
        average_price: Average entry price — honest NULL when an
            aggregate of opposing paper strategy shards has no single
            truthful entry or a component entry is unknown (never
            zero-coerced).
        unrealized_pnl: Mark-based unrealized profit/loss — honest
            NULL when no usable mark or entry exists.
        realized_pnl: Cumulative realized profit/loss for this
            ``(instrument, mode, wallet)`` position projection across all
            closed and open cycles, net of booked quote and applicable base
            execution fees and funding accruals (unpriced third-currency fees
            are excluded). This value is cumulative over the projection's
            history and is not scoped to the active
            ``position_cycle_public_id``.
        mark_price: Last valid 1m candle close, including aged closes.
        marked_at: Compatibility field for the mark's evidence time.
        mark_as_of: Candle evidence time, null when the mark is unavailable.
        mark_stale: Whether the displayed mark is older than 300 seconds.
        source_venue_event_id: Maximum durable venue-event watermark
            consumed into this state (a recovery watermark, not the
            exact causal fill); NULL when unknown.
        position_cycle_public_id: Public ID of the currently open position
            cycle, if any. Scoped to the active cycle, whereas
            ``realized_pnl`` accumulates across the full projection history.
        wallet_public_id: Owning wallet UUID7 — non-null on the ORM
            so always present in projection. Surfaces here so iOS /
            UI clients can wallet-scope the position list without an
            extra position-cycle join (the wallet-scoped position-cycle
            join shortcut).
        can_protect: Whether the caller may arm a bracket or trailing stop on
            this position's cycle right now: true only when the cycle is
            open, the caller holds ``create:orders``, and the cycle's wallet
            and operator pass the same trade-plane check those routes
            enforce. Set only on current ``GET /positions`` reads; None on
            published events and point-in-time reads.
        financing: How the position is financed: ``cash`` for a proven
            unleveraged Kraken Spot holding, ``leverage`` for a proven Kraken
            Spot margin position, ``unknown`` otherwise. Proven only on
            current ``GET /positions`` reads from the shard's fill replay;
            published events and point-in-time reads carry ``unknown``.
        is_dust: Inherited display flag. True when a non-zero quantity
            lot-rounds to zero, the lot-rounded absolute quantity is
            below the venue minimum order size, or the USD notional is
            below ``POSITION_DUST_NOTIONAL_THRESHOLD``. An exact zero
            quantity is not dust. The notional rule is skipped when the
            USD rate or derivative contract value is unknown.
        quantity_decimals: Inherited decimal places of the instrument
            lot step. None when the spec has no positive lot size.
        price_decimals: Inherited decimal places of the instrument tick
            size. None when the spec has no positive tick size.
    """

    type: Literal["position"] = "position"
    instrument: str
    instrument_public_id: str = ""
    exchange: OrderExchange
    mode: ExecutionMode = ExecutionModeEnum.LIVE
    quantity: float
    average_price: float | None = None
    unrealized_pnl: float | None = None
    realized_pnl: float
    mark_price: float | None = None
    marked_at: datetime | None = None
    mark_as_of: datetime | None = None
    mark_stale: bool = Field(default_factory=bool)
    source_venue_event_id: int | None = None
    position_cycle_public_id: str | None = None
    wallet_public_id: str = ""
    can_protect: bool | None = None
    financing: PositionFinancing = "unknown"


class AccountBalanceEntry(StrictBody):
    """One venue-native per-currency balance in a portfolio account snapshot.

    PnL Phase 3. ``free``/``used`` are honest NULLs: some venues (Kraken
    Futures coin-margin) expose only a per-currency total, and a
    ``*_collateral_value`` label carries a flex/cash basket's venue-reported
    valuation verbatim (never a fabricated split). Values are native (no USD
    conversion in Phase 3).

    Attributes:
        currency: Native currency code, or a ``*_collateral_value`` valuation
            label for a multi-collateral futures basket.
        total: Native total for the currency (or the basket valuation).
        free: Available portion — NULL when the venue exposes no faithful split.
        used: Reserved/margin portion — NULL when no faithful split exists.
    """

    currency: str
    total: float
    free: float | None = None
    used: float | None = None
    total_decimal: str | None = None
    free_decimal: str | None = None
    used_decimal: str | None = None
    numeric_provenance: str | None = None


class AccountPositionEntry(StrictBody):
    """One venue-native open position in a portfolio account snapshot.

    PnL Phase 3 — an independent VENUE observation, distinct from the
    fill-derived ``PositionData`` projection (reconciling the two is Phase 4).
    Native units, no USD conversion.

    Attributes:
        symbol: Native instrument symbol.
        side: Position side (``buy``/``sell``).
        size: Position size in native contracts/units.
        entry_price: Venue-reported average entry price.
        mark_price: Venue-reported or display-only fallback mark price.
        mark_source: Origin of ``mark_price`` (``venue`` or ``futures_ticker``).
        mark_as_of: Timestamp of ``mark_price`` when known.
        unrealized_pnl: Venue-reported unrealized PnL (native).
        unrealized_funding: Venue-reported unrealized funding (native).
        timestamp: When the venue reported the position.
    """

    symbol: str
    side: str
    size: float
    entry_price: float
    mark_price: float | None = None
    mark_source: str | None = Field(default=None, exclude_if=lambda value: value is None)
    mark_as_of: datetime | None = Field(default=None, exclude_if=lambda value: value is None)
    unrealized_pnl: float
    unrealized_funding: float | None = None
    timestamp: datetime


class PortfolioAccountState(StrictDataSchema[Literal["portfolio_account_state"]]):
    """Truthful venue account state per (wallet, exchange, mode) — PnL Phase 3.

    A read surface over the ``venue_account_states`` truth plane, fail-closed:
    ``sync_status`` is the raw stored attempt outcome, while
    ``effective_status`` is DERIVED at read time and is the one consumers must
    trust — it demotes an observed row to ``stale`` past its
    ``authoritative_until`` (or when that window is missing), to ``clock_error``
    on a future-dated observation clock, and to ``corrupt`` when a stored JSON
    payload fails to revalidate or active identity truth is ambiguous.
    ``is_authoritative`` is True ONLY when ``effective_status`` is exactly
    ``observed``; ``simulated`` (paper),
    ``unsupported`` (market-data-only), ``error``, ``stale``, ``clock_error``,
    and ``corrupt`` are never authoritative. Balances/positions are honest
    NULLs (never fabricated); they are cleared ONLY when the state is
    ``corrupt`` (stored truth failed revalidation or is ambiguous). A ``stale`` or
    ``clock_error`` row KEEPS its last-known payloads, labeled
    non-authoritative (``is_authoritative`` False) so clients show them as
    stale rather than blanking the surface. Balance and positions are
    independent reads, so each carries its own observation timestamp and
    payload-source provenance. Native units only (``valuation_status`` =
    ``native_only``); USD is Phase 5.

    Attributes:
        wallet_public_id: Owning wallet UUID7.
        exchange: Venue the account is held on.
        mode: Trading mode (live/paper).
        sync_status: Raw stored roll-up (observed/simulated/unsupported/error).
        effective_status: Read-time status consumers must trust — adds
            stale/clock_error/corrupt over the stored value.
        is_authoritative: True only when effective_status is ``observed``.
        balance_status: Per-component balance outcome.
        position_status: Per-component positions outcome.
        valuation_status: ``native_only`` in Phase 3 (no USD math).
        balances: Native per-currency balances, or NULL when not fresh/corrupt.
        open_positions: Native venue positions, or NULL when not fresh/corrupt.
        balance_observed_at: When the balance was last observed; NULL if never.
        position_observed_at: When positions were last observed; NULL if never.
        authoritative_until: Instant past which an observed row is stale.
        current_attempt_observation_id: The latest observation attempt id.
        balance_payload_source_observation_id: Observation whose balances are
            shown (own on a fresh read, an earlier one when retained).
        position_payload_source_observation_id: Same, for positions.
        error: Last error detail (transient read failure), or NULL.
        reconciliation: Fail-closed portfolio reconciliation truth.
    """

    type: Literal["portfolio_account_state"] = "portfolio_account_state"
    wallet_public_id: str = ""
    exchange: OrderExchange
    mode: ExecutionMode = ExecutionModeEnum.LIVE
    sync_status: str
    effective_status: str
    is_authoritative: bool
    balance_status: str
    position_status: str
    valuation_status: str
    balances: list[AccountBalanceEntry] | None = None
    open_positions: list[AccountPositionEntry] | None = None
    balance_observed_at: datetime | None = None
    position_observed_at: datetime | None = None
    authoritative_until: datetime | None = None
    current_attempt_observation_id: int | None = None
    balance_payload_source_observation_id: int | None = None
    position_payload_source_observation_id: int | None = None
    error: str | None = None
    reconciliation: PortfolioReconciliationView


class AccountStateChangedEventData(StrictDataSchema[Literal["account_state_changed_event"]]):
    """Committed account-state change used to invalidate REST projections.

    Published on ``portfolio.accounts.{wallet_public_id}`` after either a
    venue account snapshot or its reconciliation evaluation commits. The
    payload deliberately carries no account balances or reconciliation view:
    subscribers use it only as an invalidation signal and refetch the
    fail-closed REST projection.

    Attributes:
        type: Payload discriminator (always
            ``account_state_changed_event``).
        wallet_public_id: Wallet whose account projection changed.
        exchange: Venue whose account observation or reconciliation changed.
        mode: Trading mode of the committed account-state version.
        kind: Commit kind that triggered the invalidation.
    """

    type: Literal["account_state_changed_event"] = "account_state_changed_event"
    wallet_public_id: str
    exchange: OrderExchange
    mode: ExecutionMode
    kind: Literal["snapshot", "reconciliation"]


class OrderRequestData(StrictDataSchema[Literal["order_request"]]):
    """Order request from strategy to executor.

    Sent by strategies to request order placement on an exchange.
    Contains all information needed for order creation.
    Published on: orders.commands.{exchange}.{instrument}.submit

    Attributes:
        strategy_id: Identifier of the requesting strategy.
        exchange: Target exchange for the order.
        instrument: Trading pair symbol.
        mode: Execution mode ('live' or 'paper').
        side: Order direction ('buy' or 'sell').
        order_type: Type of order ('market', 'limit', etc.).
        quantity: Order size (must be positive).
        price: Limit price (required for limit orders).
        stop_price: Trigger price (required for stop / stop_limit orders).
        client_order_id: Client-side order identifier.
        signaled_at: Original signal timestamp (optional).
        leverage: Margin leverage (None for spot, integer for margin).
        reduce_only: True when closing an existing position.
        post_only: True when the order must not take liquidity. Honoured by
            the Kraken spot and futures clients; venues that cannot forward
            it refuse the flag rather than silently dropping it, because a
            caller who believes an order is maker-only and is wrong pays
            taker fees on a fill they meant to avoid.
    """

    type: Literal["order_request"] = "order_request"
    strategy_id: str
    exchange: OrderExchange
    instrument: str
    mode: ExecutionMode
    side: TradeSide
    order_type: OrderType
    quantity: float = Field(gt=0)
    price: float | None = None
    stop_price: float | None = None
    client_order_id: str
    signaled_at: datetime | None = None
    strategy_tag: str | None = None
    leverage: int | None = None
    reduce_only: bool = False
    post_only: bool = False
    wallet_public_id: str = ""
    operator_public_id: str | None = None
    user_public_id: str | None = None
    paired_group_id: str | None = None
    paired_group_size: int | None = None
    paired_group_index: int | None = None
    paired_group_policy: PairedExecutionPolicy | None = None
    origin: FrameOrigin = "live"
    replay_window_start: datetime | None = None
    replay_window_end: datetime | None = None


class OrderCancelData(StrictDataSchema[Literal["order_cancel"]]):
    """Order cancel request from strategy to executor.

    Sent to request cancellation of an existing order.
    Published on: orders.commands.{exchange}.{instrument}.cancel

    Attributes:
        exchange: Target exchange for the cancel.
        instrument: Trading pair symbol.
        exchange_order_id: Exchange-assigned order ID.
        client_order_id: Our generated order ID.
        command_public_id: Durable cancel command of this attempt. The
            executor records a refused cancel against it.
    """

    type: Literal["order_cancel"] = "order_cancel"
    exchange: OrderExchange
    instrument: str
    exchange_order_id: str
    client_order_id: str
    command_public_id: str | None = None
    wallet_public_id: str = ""
    operator_public_id: str | None = None
    user_public_id: str | None = None


class OrderReplaceData(StrictDataSchema[Literal["order_replace"]]):
    """Order replace/modify request from strategy to executor.

    Sent to request modification of an existing order (price/quantity).
    Published on: orders.commands.{exchange}.{instrument}.replace

    Attributes:
        exchange: Target exchange for the replace.
        instrument: Trading pair symbol.
        exchange_order_id: Exchange-assigned order ID.
        client_order_id: Our generated order ID.
        new_quantity: New order quantity (optional).
        new_price: New limit price (optional).
    """

    type: Literal["order_replace"] = "order_replace"
    exchange: OrderExchange
    instrument: str
    exchange_order_id: str
    client_order_id: str
    new_quantity: float | None = None
    new_price: float | None = None
    wallet_public_id: str = ""
    operator_public_id: str | None = None
    user_public_id: str | None = None


class OrderEventData(StrictDataSchema[Literal["order_event"]]):
    """Lightweight order event for cancel/replace outcomes and stream terminals.

    Used for publishing order lifecycle events that don't require full order
    details. Preferred for cancel/replace results (including ambiguous
    cancel ``unknown`` outcomes) and stream terminals because those paths
    don't carry side/order_type information.

    Published on: orders.events.{exchange}.{instrument}.{event}

    INVARIANT: The 'event' field MUST match the topic suffix.

    Attributes:
        exchange_order_id: Exchange-assigned order ID.
        client_order_id: Our generated order ID.
        exchange: Exchange where the order exists.
        instrument: Trading pair symbol.
        event: Event type matching topic suffix (OrderEventType).
        reason: Optional rejection, cancellation, or ambiguity diagnostic reason.
        cumulative_filled_quantity: Venue-reported gross fill at cancellation or expiry,
            in order units (contracts for futures).
    """

    type: Literal["order_event"] = "order_event"
    exchange_order_id: str
    client_order_id: str
    exchange: OrderExchange
    instrument: str
    event: OrderEventType
    reason: str | None = None
    cumulative_filled_quantity: float | None = Field(
        default=None, ge=0, allow_inf_nan=False, exclude_if=lambda value: value is None
    )
    wallet_public_id: str = ""
    operator_public_id: str | None = None
    user_public_id: str | None = None
    paired_group_id: str | None = None
    paired_group_size: int | None = None
    paired_group_index: int | None = None
    paired_group_policy: PairedExecutionPolicy | None = None


class HeartbeatData(StrictDataSchema[Literal["heartbeat"]]):
    """Component health heartbeat message.

    Published periodically by components to indicate they are alive.
    Used for health monitoring and dead component detection.

    Attributes:
        component: Name of the sending component.
        sequence: Domain-level heartbeat generation count (not transport sequence_id).
        status: Current health status.
        lag_ms: Processing lag in milliseconds.
        market_closed: Whether the component's venue is in a scheduled
            market closure, so a large ``lag_ms`` is expected silence
            rather than a fault. Always-open or unmodeled venues report
            ``False``.
        next_open: When the venue next reopens, if it is currently in a
            scheduled closure and the reopen instant is known; ``None``
            when open, always-open, or unmodeled.
        meta: Optional metadata dictionary for extensions.
    """

    type: Literal["heartbeat"] = "heartbeat"
    component: str
    sequence: int
    status: HealthStatus
    lag_ms: int
    market_closed: bool = False
    next_open: datetime | None = None
    meta: JsonObject = Field(default={})


class EgressPoolSnapshotEventData(StrictDataSchema[Literal["egress_pool_snapshot_event"]]):
    """Cross-process egress pool observability snapshot.

    Published by each process that owns a process-local egress pool so
    the API process can merge reservations without changing routing.

    Attributes:
        container: Stable human-readable source identity.
        snapshot: Read-only pool status snapshot from the source process.
    """

    type: Literal["egress_pool_snapshot_event"] = "egress_pool_snapshot_event"
    container: str
    snapshot: EgressPoolStatusSnapshot


class EgressTransferEventData(StrictDataSchema[Literal["egress_transfer_event"]]):
    """Sidecar WireGuard transfer samples for egress tunnels.

    Published by the snapper-egress sidecar over the existing broker
    XSUB path so the API process can join transfer counters onto route
    health rows by SOCKS5 listener port.

    Attributes:
        interfaces: Per-WireGuard-interface transfer samples.
    """

    type: Literal["egress_transfer_event"] = "egress_transfer_event"
    interfaces: list[EgressTransferInterfaceSnapshot] = Field(default_factory=list)


class SettingChangedData(StrictDataSchema[Literal["setting_changed"]]):
    """Configuration setting change notification.

    Published when a setting is modified or deleted in the database.
    Subscribers re-read the named key and never cache the value sent here:
    a message can arrive late, and the value may be encrypted.

    Attributes:
        key: Setting key that changed.
        value: New setting value, empty for a deletion.
        category: Setting category for grouping.
        updated_by: User who made the change (optional).
    """

    type: Literal["setting_changed"] = "setting_changed"
    key: str
    value: str
    category: str
    updated_by: str | None = None


class UserDeactivatedData(StrictDataSchema[Literal["user_deactivated"]]):
    """Admin kill-switch event for a deactivated user.

    Published by `UserService.deactivate_user` as the SOLE publisher of
    the `admin.user_deactivated` bus topic (single-publisher
    rule resolves). Subscribers
    `AuthenticatedWebSocketManager` — closes active WS connections
      whose principal matches `user_public_id` with code 4003.
    `TokenManager` (cross-instance) — evicts every LRU cache entry
      where the cached `user_public_id` matches, eliminating the 30s
      multi-instance cache-staleness gap.
    Audit consumers — preserves `reason` for the kill-switch trail.
    `TokenManager.revoke_user_sessions` is invoked synchronously by
    the publisher BEFORE this event so the local instance is already
    guaranteed-rejecting; the bus event handles cross-instance fanout
    only.

    Attributes:
        user_public_id: UUID7 of the deactivated user row.
        deactivated_at: UTC timestamp of the kill-switch effective
            moment (matches the bus_time of the SCD2 close+insert).
        reason: Optional admin-supplied rationale, forwarded verbatim
            from `DeactivateUserBody.reason`.
    """

    type: Literal["user_deactivated"] = "user_deactivated"
    user_public_id: str
    deactivated_at: datetime
    reason: str | None = None


class CapsViolationAfterAiApproveData(StrictDataSchema[Literal["caps_violation_after_ai_approve"]]):
    """Caps-violation event for an already-AI-approved CONSULT.

    Published by ``TradingCapsEnforcer`` (only when the rejected
    submission carries an ``ai_review_public_id`` citation threaded
    through ``TradeCommandSubmission``; uncited rejections skip the
    broadcast) on the
    internal ``bus.caps_violation_after_ai_approve`` topic when a
    trade that previously passed the AI delegate's review later
    fails the caps gate. ``AiReviewService.handle_caps_violation_bus_message``
    subscribes and re-publishes the event onto the external WS
    topic ``ai_reviews.{user_public_id}.{strategy_public_id}.caps_violation``
    so the bridge can surface the rejection back to the delegate's UI.

    Attributes:
        review_public_id: UUID7 of the ``ai_reviews`` row whose
            decision authorised the trade.
        user_public_id: Owner of the strategy that originally
            consulted — drives the WS topic suffix.
        strategy_public_id: Origin strategy — drives the WS topic
            suffix so the operator dashboard can correlate back to
            the strategy that made the call.
        wallet_public_id: Wallet the trade would have settled on.
        instrument_public_id: Instrument the trade was on.
        cap_type: Cap classifier (e.g.
            ``"max_open_orders"``, ``"max_daily_notional_usd"``,
            ``"max_position_quantity"``).
        attempted: Numeric value the trade tried to push the cap to.
        limit: Configured cap value for the user that the attempt
            exceeded.
    """

    type: Literal["caps_violation_after_ai_approve"] = "caps_violation_after_ai_approve"
    review_public_id: str
    user_public_id: str
    strategy_public_id: str
    wallet_public_id: str
    instrument_public_id: str
    cap_type: str
    attempted: float
    limit: float
    dispatch_version: int
    """Bridge dedup key. Mirrors the ``ai_reviews``
    row's ``dispatch_version`` at publish time so the JS bridge
    dispatcher can dedupe replays of the same caps violation
    against the same review row (e.g. if the listener re-dispatches
    a frame the bridge already forwarded)."""


class AiReviewRequestFrameData(StrictDataSchema[Literal["ai_review.request"]]):
    """External WS frame for new AI review consults.

    Published by :meth:`AiReviewService.create_review` (sole publisher)
    AFTER the atomic claim+insert commits. Targets the
    ``ai_reviews.{user_public_id}.{strategy_public_id}.request`` topic
    so the bridge per-frame scope filter routes it to
    AI delegates that have a scope grant on the wallet+instrument.
    Routing fields stay at envelope level (top-level
    ``wallet_public_id`` + ``instrument_public_id``) so the bridge
    scope filter reads them directly off the parsed JSON without
    descending into the nested payload.

    Bridge dedup: ``dispatch_version`` is the original review row's
    counter (always 0 on the request frame since the row was just
    inserted). The fanout scanner later opens the row's database CAS
    window by incrementing that counter; it does not publish a second
    request frame. The JS bridge dispatcher dedupes the single
    publication by ``(public_id, dispatch_version)`` so duplicate
    receives from a flapping subscriber don't replay the consult request.

    Attributes:
        review_public_id: UUID7 of the just-created ``ai_reviews`` row.
        user_public_id: Owner of the consulting strategy.
        strategy_public_id: Origin strategy.
        wallet_public_id: Wallet the strategy would trade on.
        instrument_public_id: Instrument the strategy is consulting on.
        selected_delegate_public_id: AI delegate selected by
            admission control. Threaded onto the one broadcast frame so
            each delegate can distinguish the selected recipient from a
            peer that must wait for the database fanout window.
        deadline: ISO8601 wall-clock deadline by which the delegate
            must submit a decision before the strategy primitive
            transitions the row to ``timeout``. The delegate UI
            renders this as a countdown.
        signal_envelope: Strategy signal payload. Bounded by 16KB at
            the create_review enforcement layer.
        instrument_metadata: Strategy-supplied instrument context
            (e.g. order book snapshot, recent volatility metrics)
            used by the delegate to inform their decision.
        dispatch_version: Bridge dedup key.
    """

    type: Literal["ai_review.request"] = "ai_review.request"
    review_public_id: str
    user_public_id: str
    strategy_public_id: str
    wallet_public_id: str
    instrument_public_id: str
    selected_delegate_public_id: str
    deadline: datetime
    signal_envelope: JsonObject
    instrument_metadata: JsonObject
    dispatch_version: int


class AiResearchRequestFrameData(StrictDataSchema[Literal["ai_research.request"]]):
    """External WebSocket wake for one pending AI-research round.

    Published after the round commits on
    ``ai_research.{round_public_id}.request``. The researcher uses the
    identifier with ``submit_market_view``; ``trigger`` explains why the
    latest-wins round was opened.

    Attributes:
        round_public_id: UUID7 of the pending research round.
        trigger: Server-owned creation reason.
    """

    type: Literal["ai_research.request"] = "ai_research.request"
    round_public_id: str
    trigger: str


class AiReviewDecisionAckFrameData(StrictDataSchema[Literal["ai_review.decision_ack"]]):
    """External WS frame acknowledging a decision.

    Published by :meth:`AiReviewService.submit_decision` (sole
    publisher) AFTER the atomic resolve commits + the audit event +
    the counter decrement + the internal
    ``bus.ai_review_decision`` fast-path event. Targets the
    ``ai_reviews.{user_public_id}.{strategy_public_id}.decision_ack``
    topic so the operator dashboard + the originating delegate can
    surface the decision in real-time without polling REST.

    Distinct from the internal ``bus.ai_review_decision`` event:
    that event drives the strategy primitive's in-process Future
    fast-path; this frame drives the bridge fanout to WS subscribers
    (delegate UIs + operator dashboards). Both fire from the same
    submit_decision post-commit chain but go to different subscribers
    via different topic families.

    Routing fields stay at envelope top-level so the bridge
    per-frame scope filter reads
    ``wallet_public_id`` + ``instrument_public_id`` directly without
    descending into the nested payload.

    Bridge dedup: ``dispatch_version`` is the resolved review row's
    current counter (atomic_resolve preserves it; supersede / fanout
    flows are the operations that bump it). A re-fanout of the same
    decision after the row's version bumps surfaces as a fresh frame
    to the delegate UI.

    Attributes:
        review_public_id: UUID7 of the resolved ``ai_reviews`` row.
        user_public_id: Owner of the consulting strategy.
        strategy_public_id: Origin strategy.
        wallet_public_id: Wallet the strategy would trade on.
        instrument_public_id: Instrument the strategy consulted on.
        responding_delegate_public_id: ``ai_delegates.public_id`` of
            the delegate whose decision resolved the row.
        decision: ``"approve"`` or ``"reject"``.
        new_status: Resolved row's terminal status
            (``resolved_approved`` or ``resolved_rejected``).
        resolution_mode: ``pick_one_primary`` /
            ``secondary_after_fanout`` / ``fanout_first_responder``.
        rationale: Optional free-form rationale supplied by the
            delegate, threaded onto the audit event payload + this
            frame so the operator dashboard can show it next to the
            decision.
        dispatch_version: Bridge dedup key.
    """

    type: Literal["ai_review.decision_ack"] = "ai_review.decision_ack"
    review_public_id: str
    user_public_id: str
    strategy_public_id: str
    wallet_public_id: str
    instrument_public_id: str
    responding_delegate_public_id: str
    decision: str
    new_status: str
    resolution_mode: str
    rationale: str | None
    dispatch_version: int


class AiReviewCapsViolationFrameData(StrictDataSchema[Literal["ai_review.caps_violation"]]):
    """External WS frame for caps violations.

    Public-facing counterpart to :class:`CapsViolationAfterAiApproveData`.
    The internal bus topic ``bus.caps_violation_after_ai_approve`` carries
    the snake-case ``caps_violation_after_ai_approve`` discriminator;
    the OUTBOUND WS frame discriminator is fixed at
    ``ai_review.caps_violation`` so the JS bridge dispatcher's
    ``switch (frame.type)`` routes the frame to
    the delegate's ``handleCapsViolation`` handler.
    :meth:`AiReviewService.handle_caps_violation_bus_message` translates
    from the internal schema to this external schema before publishing
    to the ``ai_reviews.{user}.{strategy}.caps_violation`` topic.
    Routing fields stay at envelope level so the bridge per-frame scope
    filter reads ``wallet_public_id`` +
    ``instrument_public_id`` directly off the parsed envelope without
    descending into a nested payload.

    Attributes:
        review_public_id: UUID7 of the ``ai_reviews`` row whose AI
            decision authorised the trade that later violated a cap.
        user_public_id: Owner of the consulting strategy — drives the
            WS topic suffix.
        strategy_public_id: Origin strategy — drives the WS topic
            suffix so the operator dashboard can correlate the rejection
            back to the strategy that made the call.
        wallet_public_id: Wallet the trade would have settled on.
        instrument_public_id: Instrument the trade was on.
        cap_type: Cap classifier (e.g.
            ``"max_open_orders"``, ``"max_daily_notional_usd"``,
            ``"max_position_quantity"``).
        attempted: Numeric value the trade tried to push the cap to.
        limit: Configured cap value for the user that the attempt
            exceeded.
    """

    type: Literal["ai_review.caps_violation"] = "ai_review.caps_violation"
    review_public_id: str
    user_public_id: str
    strategy_public_id: str
    wallet_public_id: str
    instrument_public_id: str
    cap_type: str
    attempted: float
    limit: float
    dispatch_version: int
    """Bridge dedup key forwarded verbatim from the internal
    :class:`CapsViolationAfterAiApproveData` (which the publisher
    populates from the ``ai_reviews`` row). Listed here so the
    external WS frame matches the envelope contract that fixes
    ``dispatch_version`` as a required field on every ``ai_review.*``
    frame type."""


class AiReviewDecisionData(StrictDataSchema[Literal["ai_review_decision"]]):
    """Internal bus event published when an AI review row resolves.

    Published by :meth:`AiReviewService.submit_decision` (sole publisher)
    on the internal ``bus.ai_review_decision`` topic AFTER the atomic
    state-machine transition + audit event + counter decrement have
    committed. Sole subscriber is the same :class:`AiReviewService`
    bus listener which resolves the registered
    :class:`asyncio.Future` so the strategy primitive's await loop
    wakes up immediately instead of spinning the DB-poll
    loop until the next jitter interval. Cross-instance: a remote
    instance's listener that finds no matching future in its registry
    treats the event as a no-op (the strategy's future was registered
    on the originating instance).

    Attributes:
        review_public_id: UUID7 of the resolved ``ai_reviews`` row.
            The strategy primitive uses this to look up the matching
            future in :class:`AiReviewService`'s in-memory registry.
        responding_delegate_public_id: ``ai_delegates.public_id`` of
            the delegate whose decision resolved the row. Threaded onto
            the outcome surfaced to the strategy.
        decision: ``"approve"`` or ``"reject"``.
        new_status: Resolved row's terminal status (``resolved_approved``
            or ``resolved_rejected``).
        resolution_mode: ``pick_one_primary`` /
            ``secondary_after_fanout`` / ``fanout_first_responder``.
        dispatch_version: Bridge dedup key forwarded onto the optional
            external WS frame so a re-fanout of the same decision after
            a row's version bumped surfaces as a fresh frame to the
            delegate UI.
    """

    type: Literal["ai_review_decision"] = "ai_review_decision"
    review_public_id: str
    responding_delegate_public_id: str
    decision: str
    new_status: str
    resolution_mode: str
    dispatch_version: int


class DelegateOfflineData(StrictDataSchema[Literal["delegate_offline"]]):
    """Layer 1 fast-path event for an AI delegate that dropped its WS.

    Published by :class:`WebSocketAuthManager` on the
    ``bus.delegate_offline`` topic ONLY after a delay equal to
    ``_delegate_offline_grace_seconds`` so a flapping reconnect within
    the grace window cancels the publish before any subscriber observes
    a phantom-offline transition. Sole subscriber is
    ``AiReviewService``, which atomically CAS-fans-out matching pending
    reviews (same UPDATE shape as the Layer 2 scanner).

    Attributes:
        user_public_id: Owner of the AI_DELEGATE user row.
        delegate_public_id: ``ai_delegates.public_id`` whose WS dropped.
            Stable across reconnects for the same delegate user; used
            by subscribers to look up affected ``ai_reviews`` rows by
            ``selected_delegate_public_id``.
        last_seen_at: Wall-clock at which the delayed publish fires
            (= disconnect time + grace). Subscribers compare this to
            ``ai_reviews.fanout_after`` to decide whether to dispatch
            the fanout immediately or wait for the natural fanout
            timer.
    """

    type: Literal["delegate_offline"] = "delegate_offline"
    user_public_id: str
    delegate_public_id: str
    last_seen_at: datetime


class ScopeRevokedData(StrictDataSchema[Literal["scope_revoked"]]):
    """Admin scope-revocation event for a wallet-operator scope grant.

    Published by ``ScopeGrantService.revoke_grant`` as the SOLE publisher
    of the ``admin.scope_revoked`` bus topic (single-publisher rule).
    Subscriber: ``WebSocketAuthManager`` closes or narrows affected
    AI_DELEGATE subscriptions via mid-session revalidation without
    dropping the WS connection itself.

    The payload carries the full scope identity (grant, operator,
    wallet, scope_kind, resource ids) so log readers and audit
    consumers have enough context without a follow-up DB round-trip.
    The subscriber, however, ignores the resource ids for revalidation
    logic and re-runs ``list_scope_grant_instrument_pairs`` against
    the post-revocation DB snapshot — the event is a wake-up signal,
    not the authoritative new state.

    Attributes:
        grant_public_id: Closed grant identity (SCD2 row at the moment
            of revocation).
        operator_public_id: Operator that lost the scope.
        wallet_public_id: Wallet on which the scope was revoked.
        scope_kind: ``"underlying"`` or ``"instrument"``.
        underlying_public_id: Populated when ``scope_kind='underlying'``.
        instrument_public_id: Populated when ``scope_kind='instrument'``.
        revoked_at: UTC timestamp of the SCD2 close bus-time.
        revoked_by_user_public_id: ADMIN user who initiated the revoke.
        reason: Optional admin-supplied rationale.
    """

    type: Literal["scope_revoked"] = "scope_revoked"
    grant_public_id: str
    operator_public_id: str
    wallet_public_id: str
    scope_kind: Literal["underlying", "instrument"]
    underlying_public_id: str | None = None
    instrument_public_id: str | None = None
    revoked_at: datetime
    revoked_by_user_public_id: str | None = None
    reason: str | None = None


class ScopeGrantedData(StrictDataSchema[Literal["scope_granted"]]):
    """Admin scope-creation event for a wallet-operator scope grant.

    Published by ``ScopeGrantService.create_grant`` as the SOLE publisher
    of the ``admin.scope_granted`` bus topic. Mirrors the
    :class:`ScopeRevokedData` wake-up signal contract: the payload
    carries the full scope identity for audit / log readability, but
    subscribers ignore the per-row resource ids for state-rebuild
    logic and re-run ``list_scope_grant_instrument_pairs`` against the
    post-event DB snapshot.

    Attributes:
        grant_public_id: Newly-inserted grant identity.
        operator_public_id: Operator gaining the scope.
        wallet_public_id: Wallet on which the scope was granted.
        scope_kind: ``"underlying"`` or ``"instrument"``.
        underlying_public_id: Populated when ``scope_kind='underlying'``.
        instrument_public_id: Populated when ``scope_kind='instrument'``.
        granted_at: UTC timestamp of the grant insert bus-time.
        granted_by_user_public_id: ADMIN user who created the grant.
        reason: Optional admin-supplied rationale.
    """

    type: Literal["scope_granted"] = "scope_granted"
    grant_public_id: str
    operator_public_id: str
    wallet_public_id: str
    scope_kind: Literal["underlying", "instrument"]
    underlying_public_id: str | None = None
    instrument_public_id: str | None = None
    granted_at: datetime
    granted_by_user_public_id: str
    reason: str | None = None


class ScopeHandedOverData(StrictDataSchema[Literal["scope_handed_over"]]):
    """Admin scope-handover event for a wallet-operator scope grant.

    Published by ``ScopeGrantService.handover`` as the SOLE publisher
    of the ``admin.scope_handed_over`` bus topic. Wake-up signal only
    (same contract as :class:`ScopeRevokedData`): subscribers re-run
    ``list_scope_grant_instrument_pairs`` against the post-handover
    DB snapshot rather than applying the payload as a delta.

    The two operator ids disambiguate the giving (closed grant) and
    receiving (new grant) parties so audit consumers do not need a
    second round-trip to identify the cross-operator transfer.

    Attributes:
        grant_public_id: New (post-handover) grant identity.
        from_operator_public_id: Operator that lost the scope.
        to_operator_public_id: Operator that received the scope.
        wallet_public_id: Wallet on which the scope was handed over.
        scope_kind: ``"underlying"`` or ``"instrument"``.
        underlying_public_id: Populated when ``scope_kind='underlying'``.
        instrument_public_id: Populated when ``scope_kind='instrument'``.
        handover_at: UTC timestamp of the SCD2 close + new-grant insert.
        handover_by_user_public_id: ADMIN user who initiated the handover.
        reason: Optional admin-supplied rationale.
    """

    type: Literal["scope_handed_over"] = "scope_handed_over"
    grant_public_id: str
    from_operator_public_id: str
    to_operator_public_id: str
    wallet_public_id: str
    scope_kind: Literal["underlying", "instrument"]
    underlying_public_id: str | None = None
    instrument_public_id: str | None = None
    handover_at: datetime
    handover_by_user_public_id: str
    reason: str | None = None


class SymbolAliasUpdateData(StrictDataSchema[Literal["symbol_alias_update"]]):
    """Symbol alias cache invalidation message.

    Published when symbol aliases are updated in the database.
    Subscribers should clear their symbol mapper caches.

    Attributes:
        event: Event type (always 'symbol_aliases_updated').
        action: Required action (always 'clear_cache').
    """

    type: Literal["symbol_alias_update"] = "symbol_alias_update"
    event: Literal["symbol_aliases_updated"] = "symbol_aliases_updated"
    action: Literal["clear_cache"] = "clear_cache"


class ReplayStartData(StrictDataSchema[Literal["replay_start"]]):
    """Historical data replay start marker.

    Sent at the beginning of a historical data replay session.
    Strategies use this to reset state before receiving replayed data.

    Attributes:
        started_at: Replay start timestamp (optional).
    """

    type: Literal["replay_start"] = "replay_start"
    started_at: datetime | None = None


class ReplayEndData(StrictDataSchema[Literal["replay_end"]]):
    """Historical data replay end marker.

    Sent at the end of a historical data replay session.
    Strategies use this to finalize analysis and generate reports.
    """

    type: Literal["replay_end"] = "replay_end"


class UnderlyingAssetData(StrictDataSchema[Literal["underlying_asset"]]):
    """Underlying asset with instrument count.

    Provenance fields (public_id, session_id, sequence_id, timestamp)
    come from the DB row via UnderlyingAssetRow.

    Attributes:
        ticker: Short code (e.g. 'SPX', 'GOLD').
        name: Canonical name (e.g. 'S&P 500').
        asset_class: Asset type category.
        sector: Optional sector classification.
        description: Optional description resolved for the caller locale.
        instrument_count: Number of instruments mapped to this underlying.
    """

    type: Literal["underlying_asset"] = "underlying_asset"
    ticker: str
    name: str
    asset_class: str
    sector: str | None
    description: str | None
    instrument_count: int


class UnderlyingInstrumentData(StrictDataSchema[Literal["underlying_instrument"]]):
    """Instrument mapped to an underlying asset.

    Provenance comes from the InstrumentUnderlyingMapping DB row.

    Attributes:
        instrument_public_id: Public ID of the instrument.
        native_symbol: Symbol as known on the exchange.
        exchange: Exchange identifier.
        asset_type: Asset type of the symbol.
        relationship_type: How instrument relates to underlying.
        contract_family: Futures product root (nullable).
    """

    type: Literal["underlying_instrument"] = "underlying_instrument"
    instrument_public_id: str
    native_symbol: str
    exchange: str
    asset_type: str
    relationship_type: str
    contract_family: str | None


class InstrumentDetailData(StrictDataSchema[Literal["instrument_detail"]]):
    """Capability-aware instrument projection for REST responses.

    Joins Symbol + SymbolExchangeCapability + Instrument + InstrumentSpec
    so the frontend can render the market-data-only badge + disable
    submit buttons without a separate round-trip for capability lookup.

    Attributes:
        instrument_public_id: Public ID of the Instrument row when an
            active Instrument exists at the query snapshot. When the
            Symbol + capability rows are present but no Instrument row
            has been synced yet (transient state during symbol-updater
            runs), this field falls back to ``symbol_public_id`` so the
            frontend still has a stable identifier for dropdown keys.
            ``instrument_resolved=True`` marks the former case; callers
            that need to persist an order-entry reference MUST gate on
            that flag and re-resolve via
            ``Repository.get_instrument_public_id_by_symbol`` at submit
            time (the REST order-entry path already does this).
        symbol_public_id: Public ID of the Symbol row
            (same symbol can map to many instruments across exchanges).
        symbol: Native symbol string (e.g. ``MNQM6-CME``).
        exchange: Exchange identifier.
        can_trade: Value of ``SymbolExchangeCapability.can_trade`` — False
            means market-data only (frontend renders a "Market-data only"
            badge and disables order submit).
        can_market_data: Value of ``SymbolExchangeCapability.can_market_data``.
        instrument_resolved: ``True`` when ``instrument_public_id`` is a
            real ``Instrument.public_id``; ``False`` when it is the
            fallback ``Symbol.public_id``. Consumers that persist the
            instrument reference (order submission, cap tracking,
            pricing) MUST reject rows where ``instrument_resolved=False``
            and re-resolve via the authoritative symbol → instrument
            resolver, since these identifiers cross different namespaces.
        instrument_kind: InstrumentSpec kind label (``future``, ``spot``,
            etc.); ``None`` when no spec row exists.
        expiry_at: InstrumentSpec expiry timestamp; ``None`` for perpetuals
            + assets without a scheduled expiry.
    """

    type: Literal["instrument_detail"] = "instrument_detail"
    instrument_public_id: str
    symbol_public_id: str
    symbol: str
    exchange: str
    can_trade: bool
    can_market_data: bool
    instrument_resolved: bool
    instrument_kind: str | None
    expiry_at: datetime | None


class RelatedInstrumentData(StrictDataSchema[Literal["related_instrument"]]):
    """One instrument sharing an underlying with the UI-selected symbol.

    Provenance is minted by the API handler (the source row is a
    projection across Symbol + Instrument + InstrumentUnderlyingMapping,
    not a single bitemporal table). ``is_selected`` is True for exactly
    the row that matches the input ``(exchange, native_symbol)`` so the
    frontend can render the chip with the ``aria-current`` highlight
    without re-deriving identity.

    Attributes:
        instrument_public_id: Public ID of the sibling instrument.
        native_symbol: Symbol as known on the exchange.
        exchange: Exchange identifier.
        asset_type: Asset type of the symbol.
        relationship_type: How the instrument relates to the underlying.
        contract_family: Futures product root (nullable).
        is_selected: True if this row matches the input
            ``(exchange, native_symbol)`` exactly; the frontend uses
            this flag to render the selected-chip border + aria-current.
    """

    type: Literal["related_instrument"] = "related_instrument"
    instrument_public_id: str
    native_symbol: str
    exchange: str
    asset_type: str
    relationship_type: str
    contract_family: str | None
    is_selected: bool


class RelatedInstrumentsSelected(StrictBody):
    """Echo of the request ``(exchange, native_symbol)`` for the UI hook.

    Returned verbatim on every response so the frontend hook can match
    the response against the current selection without re-deriving from
    the query key.

    Attributes:
        exchange: Exchange identifier passed in the URL path.
        native_symbol: Symbol passed in the URL path.
    """

    exchange: str
    native_symbol: str


class RelatedInstrumentsUnderlying(StrictBody):
    """Slim underlying summary for the related-instruments row context.

    Carries only the fields the MarketData related-row and description
    banner need. The full ``UnderlyingAssetData`` adds an
    ``instrument_count`` that callers of the related endpoint don't use.

    Attributes:
        public_id: Public ID of the UnderlyingAsset row.
        ticker: Short code (e.g. 'SPX', 'GOLD').
        name: Canonical name (e.g. 'S&P 500').
        asset_class: Asset type category.
        sector: Optional sector classification.
        description: Optional description resolved for the caller locale.
    """

    public_id: str
    ticker: str
    name: str
    asset_class: str
    sector: str | None
    description: str | None


class RelatedInstrumentsGroup(StrictBody):
    """One relationship-type-keyed group of related instruments.

    The endpoint partitions related rows by ``relationship_type`` and
    returns one group per non-empty bucket in a fixed order
    (``exact`` -> ``derivative`` -> ``proxy``). ``label`` is the
    UI-facing string (e.g. ``Same underlying``, ``Derivatives``,
    ``Proxies``) the frontend renders verbatim.

    Attributes:
        relationship_type: Group discriminator (``exact`` / ``derivative``
            / ``proxy``).
        label: UI-facing group title.
        items: Sorted list of related instruments in this group. Sort
            order matches the route handler's per-group rules
            (perpetuals before dated futures, selected/same-exchange
            first in exact/proxy groups).
    """

    relationship_type: str
    label: str
    items: list[RelatedInstrumentData]


class RelatedInstrumentsPayloadData(StrictBody):
    """Payload of ``GET /api/instruments/{exchange}/{native_symbol}/related``.

    Returned in three orthogonal shapes:

    - **Mapped, instruments present**: ``underlying`` populated,
      ``groups`` non-empty.
    - **Orphan** (symbol exists but no underlying mapping): ``underlying``
      is ``None``, ``groups`` is empty. The frontend renders the
      "no related instruments configured" placeholder so operators see
      mapping gaps explicitly.
    - **Unknown symbol**: handler returns 404 (never this payload).

    Attributes:
        selected: Echo of the requested ``(exchange, native_symbol)``.
        underlying: Slim underlying asset summary, or ``None`` for orphans.
        groups: Relationship-type-keyed groups, ordered EXACT -> DERIVATIVE
            -> PROXY. Empty groups are omitted from the response so an
            underlying with only derivatives renders one group, not three.
    """

    selected: RelatedInstrumentsSelected
    underlying: RelatedInstrumentsUnderlying | None
    groups: list[RelatedInstrumentsGroup]


class FrontMonthData(StrictDataSchema[Literal["front_month"]]):
    """Front-month futures contract for an underlying.

    Provenance is minted by the API handler (projection across
    multiple temporal tables, not a single DB row).

    Attributes:
        instrument_public_id: Public ID of the front-month instrument.
        native_symbol: Symbol as known on the exchange.
        exchange: Exchange identifier.
        expiry_at: Contract expiry timestamp (UTC).
        relationship_type: How instrument relates to underlying.
        contract_family: Futures product root (nullable).
    """

    type: Literal["front_month"] = "front_month"
    instrument_public_id: str
    native_symbol: str
    exchange: str
    expiry_at: datetime
    relationship_type: str
    contract_family: str | None


class ContractData(StrictDataSchema[Literal["contract"]]):
    """Futures contract in a contract ladder listing.

    Provenance is minted per item (same pattern as FrontMonthData).

    Attributes:
        instrument_public_id: Public ID of the instrument.
        native_symbol: Symbol as known on the exchange.
        exchange: Exchange identifier.
        expiry_at: Contract expiry timestamp (nullable for perpetuals).
        instrument_kind: Product type (future, perpetual, etc.).
        relationship_type: How instrument relates to underlying.
        contract_family: Futures product root (nullable).
        is_front_month: True if this is the nearest non-expired contract.
    """

    type: Literal["contract"] = "contract"
    instrument_public_id: str
    native_symbol: str
    exchange: str
    expiry_at: datetime | None
    instrument_kind: str | None
    relationship_type: str
    contract_family: str | None
    is_front_month: bool


class ContinuousCandleData(StrictDataSchema[Literal["continuous_candle"]]):
    """Candle from a stitched continuous contract series.

    Provenance is minted by the API handler (on-demand computation,
    not a single DB row). open_at is domain time (interval start).

    Attributes:
        open_at: Candle interval start time.
        timeframe: Candle timeframe (e.g., "1h", "1d").
        open: Adjusted open price.
        high: Adjusted high price.
        low: Adjusted low price.
        close: Adjusted close price.
        volume: Raw volume (not adjusted).
        vwap: Adjusted VWAP (nullable).
        trades: Raw trade count (not adjusted, nullable).
        source_contract: Native symbol of the contract this bar came from.
        adjustment_factor: Cumulative adjustment applied (None for anchor).
    """

    type: Literal["continuous_candle"] = "continuous_candle"
    open_at: datetime
    timeframe: str
    open: float
    high: float
    low: float
    close: float
    volume: float
    vwap: float | None
    trades: int | None
    source_contract: str
    adjustment_factor: float | None


class RollPointDetail(StrictBody):
    """Roll point detail for partial failure response."""

    from_contract: str
    to_contract: str
    roll_at: str


class ContinuousSeriesPartialResponse(StrictDataSchema[Literal["continuous_partial"]]):
    """Partial continuous series response when a roll gap is too large.

    Returned with HTTP 200 so consumers receive usable data up to the
    failure point. The failed_roll field signals truncation.
    """

    type: Literal["continuous_partial"] = "continuous_partial"
    payload: list[ContinuousCandleData]
    count: int
    failed_roll: RollPointDetail
    message: str


class FundingAccrualData(StrictDataSchema[Literal["funding_accrual"]]):
    """Funding/rollover accrual event published to ZMQ for UI observability.

    Emitted by the trader's funding accrual loop after a charge is
    persisted to the AccrualLedger and applied to the in-memory
    TradeService and PortfolioTracker state.

    Attributes:
        instrument: Native symbol of the charged instrument.
        exchange: Exchange where the position is held.
        mode: Execution mode (live, paper).
        accrual_type: Kind of periodic charge applied.
        accrued_at: Boundary timestamp the charge covers.
        amount: Signed charge in the notional asset.
        amount_asset: Currency of the charge (e.g., USD).
        rate: Per-boundary rate used for the charge.
        notional: Absolute notional value of the position at charge time.
        position_quantity: Signed position size at charge time.
    """

    type: Literal["funding_accrual"] = "funding_accrual"
    instrument: str
    exchange: OrderExchange
    mode: ExecutionMode
    accrual_type: Literal["funding", "rollover", "borrow"]
    accrued_at: datetime
    amount: float
    amount_asset: str
    rate: float
    notional: float
    position_quantity: float


class InstrumentCapabilityData(StrictDataSchema[Literal["instrument_capability"]]):
    """Instrument order capability matrix row for REST API responses.

    Describes which order types, features, and limits are available
    for a given instrument on a given exchange.

    Attributes:
        instrument_public_id: UUID of the instrument.
        exchange: Exchange identifier.
        supported_order_types: List of supported order type strings.
        supports_post_only: Whether post-only orders are supported.
        supports_reduce_only: Whether reduce-only orders are supported.
        supports_amend_in_place: Whether in-place order amendment is supported.
        supports_native_stop_loss: Whether the exchange supports native SL.
        supports_native_take_profit: Whether the exchange supports native TP.
        supports_trailing_stop_client_side: Whether client-side trailing stop is viable.
        supports_market_making: Whether MM strategy is viable.
        supports_short_selling: Whether short selling is supported.
        supports_leverage: Whether leverage is supported.
        max_leverage_long: Maximum leverage for long positions.
        max_leverage_short: Maximum leverage for short positions.
        min_notional: Minimum notional order value.
        max_order_size: Maximum order size.
        top_of_book_quality: Book data quality hint for pegs/MM.
    """

    type: Literal["instrument_capability"] = "instrument_capability"
    instrument_public_id: str
    exchange: str
    supported_order_types: list[str]
    supports_post_only: bool
    supports_reduce_only: bool
    supports_amend_in_place: bool
    supports_native_stop_loss: bool
    supports_native_take_profit: bool
    supports_trailing_stop_client_side: bool
    supports_market_making: bool
    supports_short_selling: bool
    supports_leverage: bool
    max_leverage_long: float
    max_leverage_short: float
    min_notional: float | None
    max_order_size: float | None
    top_of_book_quality: str


class VenueFeeScheduleData(StrictDataSchema[Literal["venue_fee_schedule"]]):
    """Venue fee schedule row for REST API responses.

    Used by market-making evaluators to estimate profitability and
    by the UI to display fee tiers.

    Attributes:
        exchange: Exchange identifier.
        instrument_public_id: Instrument UUID (null = exchange-wide default).
        fee_tier: Fee tier name.
        maker_bps: Maker fee in basis points (negative = rebate).
        taker_bps: Taker fee in basis points.
        min_volume_30d: Minimum 30-day volume for this tier.
        currency: Fee denomination currency.
    """

    type: Literal["venue_fee_schedule"] = "venue_fee_schedule"
    exchange: str
    instrument_public_id: str | None
    fee_tier: str
    maker_bps: float
    taker_bps: float
    min_volume_30d: float | None
    currency: str


class ExecutionPlanData(StrictDataSchema[Literal["execution_plan"]]):
    """Execution plan state for REST API responses.

    Attributes:
        plan_type: Plan type discriminator.
        status: Current plan lifecycle status.
        instrument_public_id: Target instrument UUID.
        exchange: Target exchange.
        mode: Execution mode (live/paper).
        side: Order side (buy/sell).
        total_quantity: Total intended quantity.
        filled_quantity: Quantity filled so far.
        created_at: Plan creation timestamp.
        created_via: Creation channel (ui/api/cli/strategy).
        wallet_public_id: Owning wallet UUID.
        operator_public_id: Operator identity (nullable).
        params: Plan-type-specific parameters.
        last_error: Most recent error message (nullable).
        idempotency_key: Client-provided dedup key (nullable).
    """

    type: Literal["execution_plan"] = "execution_plan"
    plan_type: str
    status: str
    instrument_public_id: str
    exchange: str
    mode: str
    side: str
    total_quantity: float
    filled_quantity: float
    created_at: datetime
    created_via: str
    wallet_public_id: str
    operator_public_id: str | None
    params: dict[str, object]
    position_cycle_public_id: str | None
    parent_plan_public_id: str | None
    last_error: str | None
    idempotency_key: str | None


BacktestProgressEvent = Literal[
    "started", "progress", "milestone", "completed", "failed", "cancelled"
]
"""Canonical single source of truth for backtest progress event names.

Consumed by the topic validator
(``snapper.messaging.topics.validation._validate_backtest_topic`` —
which derives ``BACKTEST_EVENTS = frozenset(typing.get_args(...))``
from this Literal so the enum and the topic layer cannot drift), the
``BacktestProgressData.event`` payload field (below), the runner
emitter, and the frontend WS handlers. Milestone is NOT an event
value but a separate field on the payload with a ``@model_validator``
enforcing ``milestone is not None iff event == 'milestone'``.
"""


BacktestProgressMilestone = Literal["25pct", "50pct", "75pct"]
"""25/50/75 percent milestone buckets for backtest progress."""


class BacktestProgressData(StrictDataSchema[Literal["backtest_progress"]]):
    """Live backtest progress payload published to ZMQ + forwarded to WS.

    Published on topic ``backtest.{wallet_public_id}.{run_public_id}.{event}``
    where ``event`` matches ``BacktestProgressEvent``. The bridge
    forwards the envelope verbatim to every WS client subscribed to the
    wallet + run prefix the topic falls under.
    Cross-field invariant: ``milestone`` is
    non-null if-and-only-if ``event == "milestone"``. Without this
    guard, a malformed payload ``(event="progress", milestone="25pct")``
    would parse cleanly and the frontend milestone chip would fire on
    every throttled progress tick. The validator closes both
    directions.

    Attributes:
        type: Payload discriminator (``backtest_progress``).
        run_public_id: UUID7 of the backtest run.
        wallet_public_id: UUID7 of the owning wallet (for topic scope).
        event: Progress event enum.
        milestone: 25pct/50pct/75pct bucket (only on milestone events).
        candles_done: Candles processed so far.
        total_candles: Expected total (None when count query failed).
        signals_count: Cumulative signals generated.
        trades_count: Cumulative trades simulated.
        equity: Current portfolio equity.
        progress_pct: candles_done / total_candles (0.0 if total is None).
    """

    type: Literal["backtest_progress"] = "backtest_progress"
    run_public_id: str
    wallet_public_id: str
    event: BacktestProgressEvent
    milestone: BacktestProgressMilestone | None = None
    candles_done: int
    total_candles: int | None
    signals_count: int
    trades_count: int
    equity: float
    progress_pct: float

    @model_validator(mode="after")
    def _milestone_requires_event(self) -> Self:
        """Cross-field invariant: ``milestone`` non-null iff event == 'milestone'.

        Closes both directions so neither a milestone event without a
        bucket nor a non-milestone event carrying a bucket slips past
        Pydantic into the bridge.
        """
        if self.event == "milestone" and self.milestone is None:
            raise ValueError("milestone event requires a milestone bucket value")
        if self.event != "milestone" and self.milestone is not None:
            raise ValueError("milestone field must be None when event != 'milestone'")
        return self


class PortfolioDriftEpisodeEventData(StrictDataSchema[Literal["portfolio_drift_episode_event"]]):
    """Committed portfolio-drift episode lifecycle transition.

    Published on ``bus.portfolio_drift_episode`` by the executor-side
    reconciliation orchestrator only after the reconciliation transaction
    commits. The frame is notify-only evidence: consumers may page or render
    the lifecycle but must never use it to rebase, trade, or mutate portfolio
    truth.

    Attributes:
        wallet_public_id: Wallet whose venue account drifted.
        exchange: Lowercase venue identity.
        mode: Live mode; paper accounts never open drift episodes.
        episode_public_id: Stable drift-episode identity across open and close.
        lifecycle: ``opened`` for the third full mismatch or ``resolved`` for
            the later full match that closes the episode.
        opened_at: Durable episode opening timestamp.
        closed_at: Durable resolution timestamp, present only on resolution.
        mismatch_count: Latest full-mismatch count retained by the episode.
        resolution_reason: Durable close reason, present only on resolution.
    """

    type: Literal["portfolio_drift_episode_event"] = "portfolio_drift_episode_event"
    wallet_public_id: str
    exchange: str
    mode: Literal["live"] = "live"
    episode_public_id: str
    lifecycle: Literal["opened", "resolved"]
    opened_at: datetime
    closed_at: datetime | None = None
    mismatch_count: int = Field(ge=3)
    resolution_reason: Literal["matched"] | None = None

    @model_validator(mode="after")
    def _lifecycle_fields_are_consistent(self) -> Self:
        """Require close evidence exactly on resolved lifecycle frames."""
        if self.lifecycle == "opened":
            if self.closed_at is not None or self.resolution_reason is not None:
                raise ValueError("opened drift episode cannot carry resolution fields")
            return self
        if self.closed_at is None or self.resolution_reason != "matched":
            raise ValueError("resolved drift episode requires matched close evidence")
        if self.closed_at < self.opened_at:
            raise ValueError("drift episode closed_at cannot precede opened_at")
        return self


AlertType = Literal[
    "order_fill_full",
    "order_rejected",
    "order_unknown",
    "position_stop_loss_fired",
    "margin_warning",
    "critical_system_error",
    "drift",
    "live_halt_latched",
]
"""Canonical alert type enumeration for iOS push notifications.

Mirrored by:
- ``DeviceAlertPrefBody.alert_type`` and ``UserAlertDefaultBody.alert_type``
  (wire schema Literals in ``snapper.api.schemas.devices``)
- ``_ALERT_TYPES`` in ``snapper.messaging.topics.validation`` (topic
  validator — derived via ``typing.get_args``, follows automatically)
- the generated frontend TS/zod unions and the iOS-side ``AlertType``
  Swift enum (regenerate with ``make ui-gen-types ios-gen-types``)
- the demo seeder ``scripts/seed_demo.py`` (one sample alert per type)

Any change to this list MUST update the wire Literals, regenerate the
frontend/iOS types, and reseed the demo sample together — parity is
pinned by tests (``TestAlertTypeParity`` and the notify-rule registry
test), so ``make check-all`` fails on drift.
"""


AlertPriority = Literal["low", "medium", "high"]
"""Delivery priority tier. Maps to APNs ``apns-priority`` headers:

- ``low``  -> 5 (throttleable)
- ``medium`` -> 5 (throttleable, default)
- ``high`` -> 10 (immediate)

``is_safety_critical=True`` alerts bypass user-pref gating regardless
of priority.
"""


class AlertEventData(StrictDataSchema[Literal["alert_event"]]):
    """ZMQ bus payload published on ``alerts.{user_public_id}.{alert_type}``.

    The sidecar (``snapper notify``) subscribes to the
    ``alerts.`` prefix via ``ValidatedSubscriber.subscribe("alerts.")``
    and dispatches into the APNs outbox. Producers are
    domain services (trader / portfolio / system health) that call
    ``build_alert_event()`` to mint a valid payload with topic string
    + provenance stamped from a ``SequenceTracker``.

    Scope fields (``operator_public_id`` / ``wallet_public_id``) are
    denormalised at emit time from the source event so the delivery
    outbox row gets a race-free view of the scope (avoids SCD2-join
    races against ``alert_events``).

    Attributes:
        type: Payload discriminator (always ``alert_event``).
        user_public_id: Recipient user UUID7 — must equal the topic's
            segment-2 value (cross-checked by the sidecar).
        operator_public_id: Optional operator scope of the event.
        wallet_public_id: Optional wallet scope of the event.
        alert_type: One of the enumerated ``AlertType`` values.
        priority: Delivery priority (``low`` / ``medium`` / ``high``).
        is_safety_critical: When True, delivery bypasses user prefs
            (critical system / margin warnings).
        title: Short notification title (APNs ``aps.alert.title``).
        body: Localised body (APNs ``aps.alert.body``).
        payload: Optional structured context for the iOS client's
            notification-expand renderer.
        dedup_key: Optional idempotency key — sidecar collapses
            duplicates sharing the same key within a window.
        thread_key: Optional APNs ``aps.thread-id`` for iOS
            notification grouping.
        source_topic: Informational — the ZMQ topic the alert was
            published on; mirrored into the ``alert_events`` row for
            downstream diagnostics.
    """

    type: Literal["alert_event"] = "alert_event"
    user_public_id: str
    operator_public_id: str | None = None
    wallet_public_id: str | None = None
    alert_type: AlertType
    priority: AlertPriority = "medium"
    is_safety_critical: bool = False
    title: str = Field(min_length=1, max_length=160)
    body: str = Field(min_length=1, max_length=512)
    payload: JsonObject | None = None
    dedup_key: str | None = Field(default=None, max_length=128)
    thread_key: str | None = Field(default=None, max_length=64)
    source_topic: str | None = None


class ExecutionPlanDecisionData(StrictDataSchema[Literal["execution_plan_decision"]]):
    """Read projection for ``GET /execution-plans/{id}/decisions`` rows.

    Mirrors the columns of ``execution_plan_decisions`` exactly, including
    full provenance (``public_id`` / ``timestamp`` / ``session_id`` /
    ``sequence_id`` are populated directly from the row). The REST list
    endpoint wraps a sequence of these items in
    :class:`ExecutionPlanDecisionListResponse`.

    Attributes:
        type: Payload discriminator (always ``execution_plan_decision``).
        plan_public_id: Parent plan UUID7.
        decision_type: Free-form discriminator
            (``"evaluator"`` / ``"lifecycle"`` / similar).
        decided_at: Bus-time the decision was logged.
        trigger_type: Free-form trigger discriminator
            (``"tick"`` / ``"clock"`` / ``"execution"`` / ...).
        evidence: Inputs the decision was based on. Free-form JSON to
            keep the schema stable as evaluator logic evolves.
        emitted_command_public_id: Command UUID7 the decision dispatched
            (``None`` for routine / noop decisions).
        new_status: Plan status the decision transitioned to
            (``None`` when the decision did not move the plan).
        reason: Free-form diagnostic string. Well-known values include
            ``"sl_hit"`` / ``"tp_hit"`` / ``"trailing_stop_hit"``.
        decision_importance: ``"action"`` / ``"transition"`` /
            ``"routine"`` — drives UI grouping and filters.
        source_surface: Origin of the decision (``"api"`` /
            ``"evaluator"`` / ``"sidecar"``).
    """

    type: Literal["execution_plan_decision"] = "execution_plan_decision"
    plan_public_id: str
    decision_type: str
    decided_at: datetime
    trigger_type: str
    evidence: JsonObject = Field(default={})
    emitted_command_public_id: str | None = None
    new_status: str | None = None
    reason: str
    decision_importance: str
    source_surface: str


class ExecutionPlanDecisionEventData(StrictDataSchema[Literal["execution_plan_decision_event"]]):
    """Published on ``plans.decisions.{plan_public_id}`` right after insert.

    Emitted by ``PlanExecutorService`` immediately after every
    ``ExecutionPlanDecision`` row commits. Minimal shape — carries
    only fields available on ``ExecutionPlanDecisionInsertRow`` + the
    returned ``decision_public_id``. Consumers (notify sidecar's
    stop-loss rule) enrich via repository reads.

    ``reason`` is free-form ``str`` (not a Literal) because
    ``_log_decision`` writes varied strings like
    ``"evaluator emitted command"`` or
    ``"Cycle <x> closed before command dispatch"`` alongside the
    well-known ``"sl_hit"`` / ``"tp_hit"`` / ``"trailing_stop_hit"``
    values. The stop-loss rule filters on known-loss reasons at
    evaluation time rather than at the schema layer.

    Attributes:
        type: Payload discriminator (always
            ``execution_plan_decision_event``).
        decision_public_id: The row's stable UUID7 returned by
            ``insert_execution_plan_decision``.
        plan_public_id: Parent ``ExecutionPlan`` UUID7 — mirrored
            into the topic segment so subscribers can filter at the
            ZMQ layer without parsing the payload (the real field name
            is ``plan_public_id``, not ``execution_plan_public_id``).
        decision_type: Free-form discriminator —
            ``"evaluator"`` / ``"lifecycle"`` / similar. Preserved
            verbatim from ``ExecutionPlanDecisionInsertRow``.
        trigger_type: Free-form trigger discriminator —
            ``"tick"`` / ``"clock"`` / ``"execution"`` / etc.
        reason: Free-form diagnostic string. Well-known values
            (``"sl_hit"`` / ``"trailing_stop_hit"``) are the trigger
            set for the stop-loss rule.
        triggered_at: Bus-time the decision was logged.
    """

    type: Literal["execution_plan_decision_event"] = "execution_plan_decision_event"
    decision_public_id: str
    plan_public_id: str
    decision_type: str
    trigger_type: str
    reason: str
    triggered_at: datetime


class ProcessSummaryItem(StrictBody):
    """Per-process status row for ``ProcessSummaryEventData``.

    Mirrors the fields the launcher can deliver reliably for any
    process mode (asyncio task, thread, or subprocess). PID / command /
    exit_code intentionally absent because they only exist for native
    subprocesses; consumers fetch detailed status via REST when needed.

    Attributes:
        name: Configured process name (unique within the launcher).
        running: True when the launcher tracks the process as live.
        enabled: Persisted autostart flag from the config row.
        role: ``ProcessRoleEnum`` value (e.g. ``core`` / ``strategy``).
        lifecycle: ``ProcessLifecycleEnum`` value
            (``long_running`` / ``one_shot``).
        active_public_id: ``ProcessRun.public_id`` for the in-flight run
            when applicable; ``None`` for stopped / one-shot-completed
            entries.
        rss_bytes: Resident set size of the subprocess in bytes, sampled
            by the launcher's per-child psutil sampler. ``None`` for
            thread-mode processes (no separate OS process), for native
            children that have not yet been sampled, and for older events
            published before the sampler existed.
        cpu_percent: CPU utilisation of the subprocess as a percentage,
            sampled non-blocking by the launcher (``psutil`` whole-process
            value across cores, so a busy multi-threaded child can exceed
            100). ``None`` under the same conditions as ``rss_bytes``; the
            first sample after a (re)start reads ``0.0`` because psutil
            needs two readings to compute a delta.
        owned: True when the emitting node's autostart profile runs this
            process (or it is locally running). Lets the cross-coordinator
            cache attribute a NOT-running process to the container that owns
            it by profile (the strategies container for a stopped strategy)
            rather than to whichever node most recently listed it. Defaults
            ``False`` so older producers decode during a rolling deploy.
    """

    name: str
    running: bool
    enabled: bool
    role: str
    lifecycle: str
    active_public_id: str | None = None
    rss_bytes: int | None = None
    cpu_percent: float | None = None
    owned: bool = False


class ProcessSummaryEventData(StrictDataSchema[Literal["process_summary_event"]]):
    """Snapshot of every configured process's current status.

    Published on ``processes.events.summary.{instance_id}`` whenever
    the spawner detects a status transition (start / stop / crash /
    completion). Carries the FULL snapshot so frontend can replace its
    React Query cache entry wholesale — no diff reconciliation needed
    on the consumer.

    Attributes:
        type: Payload discriminator (always ``process_summary_event``).
        coordinator: Topic-safe slug identifying the emitting node
            (e.g. ``coord-0`` for the API container, ``coord-1`` for the
            feed container). Mirrors the topic suffix the launcher emits
            on so consumers can attribute per-process rows to the
            container that sampled them when multiple coordinators share
            the bus. Defaults to ``coord-0`` so that during a rolling
            deploy a consumer can still decode an older payload that
            predates this field; live producers always set it explicitly.
        coordinator_label: Human-readable container label derived from the
            emitting node's autostart profile (``API`` / ``Feed`` /
            ``Strategies``), or ``None`` for the single-container ``ALL``
            profile. Lets consumers render the friendly container name instead
            of the raw ``coord-<id>`` slug.
        processes: Unordered snapshot of per-process status rows. The
            launcher emits persisted configs first (in repository row
            order) followed by runtime per-wallet instances in
            ``instance_configs`` dict order; consumers must NOT rely on
            this order being stable or chronological.
        snapshot_at: Bus time the snapshot was assembled.
    """

    type: Literal["process_summary_event"] = "process_summary_event"
    coordinator: str = "coord-0"
    coordinator_label: str | None = None
    processes: list[ProcessSummaryItem]
    snapshot_at: datetime


class ProcessConfiguredEventData(StrictDataSchema[Literal["process_configured_event"]]):
    """Snapshot of currently-configured process names.

    Published on ``processes.events.configured.{instance_id}`` whenever
    the configured set mutates (process created or removed). Carries
    just the names; consumers fetch detailed config via REST.

    Attributes:
        type: Payload discriminator (always ``process_configured_event``).
        process_names: All configured process names at snapshot time.
        snapshot_at: Bus time the snapshot was assembled.
    """

    type: Literal["process_configured_event"] = "process_configured_event"
    process_names: list[str]
    snapshot_at: datetime


class ProcessRunEventData(StrictDataSchema[Literal["process_run_event"]]):
    """A single process-run lifecycle transition.

    Published on ``processes.events.runs.{process_name}`` whenever a
    run record is created or completes. Unlike the summary topic this
    one is per-run (not a full snapshot) so consumers can append to
    their run-history view without re-fetching.

    Attributes:
        type: Payload discriminator (always ``process_run_event``).
        process_name: Owning process.
        run_id: Stable identifier for this run.
        status: Stringified ``ProcessRunStatusEnum`` value — one of
            ``running`` / ``succeeded`` / ``failed`` / ``cancelled``.
            The launcher emits the enum's ``.value`` directly so
            consumers can compare to ``ProcessRunStatusEnum`` from the
            shared types module.
        started_at: Bus time the run kicked off.
        completed_at: Bus time the run finished; ``None`` while
            still in flight.
        exit_code: Native subprocess exit code; ``None`` for async-task
            processes (the launcher folds non-zero exits into the
            ``error`` payload field on the run record) and ``None``
            while still in flight.
    """

    type: Literal["process_run_event"] = "process_run_event"
    process_name: str
    run_id: str
    status: str
    started_at: datetime
    completed_at: datetime | None = None
    exit_code: int | None = None


class ProcessCommandData(StrictDataSchema[Literal["process_command"]]):
    """A signed control-plane nudge asking a coordinator to reconcile now.

    Published by the API coordinator on ``processes.commands.{coordinator}``
    after a desired-state PATCH so the owning coordinator reconciles within
    milliseconds instead of waiting for its periodic tick. The nudge is NEVER
    the source of truth (the DB desired-state is): a dropped or duplicated
    nudge is harmless because the periodic reconcile converges regardless. The
    ``signature`` is an HMAC over the canonical signature-excluded payload
    proving possession of the master-key-derived control-plane key; the
    receiver additionally enforces ``coordinator == its own slug``, freshness
    on ``issued_at``, and dedup on ``command_id``.

    Attributes:
        type: Payload discriminator (always ``process_command``).
        command_id: Unique id for receiver-side dedup.
        coordinator: Target coordinator slug (the receiver rejects a command
            whose coordinator is not its own slug).
        process_name: The owned process to reconcile.
        action: The desired-state action that motivated the nudge
            (``enable`` / ``disable`` / ``restart``); advisory only — the
            receiver reconciles from the DB, not from this field.
        issued_by: Issuer label (e.g. ``api``) for audit.
        issued_at: Issue time; the receiver rejects a command outside its
            freshness window.
        signature: Hex HMAC-SHA256 over the canonical signature-excluded payload.
    """

    type: Literal["process_command"] = "process_command"
    command_id: str
    coordinator: str
    process_name: str
    action: str
    issued_by: str
    issued_at: datetime
    signature: str


class ProcessCommandAckData(StrictDataSchema[Literal["process_command_ack"]]):
    """A signed acknowledgement that a coordinator handled a command nudge.

    Published by the owning coordinator on
    ``processes.events.command_ack.{coordinator}`` after it reconciles in
    response to a :class:`ProcessCommandData`. The ack is SIGNED too so the
    API's blocking PATCH cannot be resolved by a spoofed success frame; the API
    matches ``command_id`` to the pending request's future and verifies the
    signature before resolving it.

    Attributes:
        type: Payload discriminator (always ``process_command_ack``).
        command_id: Echoes the command's id so the API can resolve the future.
        coordinator: The acking coordinator's slug.
        process_name: The process the command targeted.
        status: Outcome — ``applied`` / ``rejected`` / ``noop``.
        detail: Optional human-readable detail (e.g. a rejection reason).
        signature: Hex HMAC-SHA256 over the canonical signature-excluded payload.
    """

    type: Literal["process_command_ack"] = "process_command_ack"
    command_id: str
    coordinator: str
    process_name: str
    status: str
    detail: str | None = None
    signature: str


class StrategyListEventData(StrictDataSchema[Literal["strategy_list_event"]]):
    """Snapshot of canonical class paths for every STRATEGY-role process.

    Published on ``strategies.events.list.{instance_id}`` whenever a
    STRATEGY-role process config is created or its start / stop state
    transitions. The launcher derives the payload from persisted
    process configs filtered by ``role == STRATEGY`` — NOT from the
    in-memory :class:`StrategyFactory.STRATEGY_CLASSES` registry, which
    is static after import time. Frontend uses this signal to refresh
    the Strategies view without polling.

    Attributes:
        type: Payload discriminator (always ``strategy_list_event``).
        strategy_classes: Sorted canonical class paths of every active
            STRATEGY-role process config.
        snapshot_at: Bus time the snapshot was assembled.
    """

    type: Literal["strategy_list_event"] = "strategy_list_event"
    strategy_classes: list[str]
    snapshot_at: datetime
