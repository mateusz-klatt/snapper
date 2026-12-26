"""Base strategy framework.

This module provides the abstract base classes for implementing
trading strategies with ZMQ-based messaging.

Data models (StrategySignal, StrategyConfig) are defined in
snapper.strategies.models and re-exported here for compatibility with
existing imports.
"""

import asyncio
import contextlib
import logging
import time
from abc import ABC
from abc import abstractmethod
from collections.abc import Mapping
from datetime import UTC
from datetime import date
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from decimal import localcontext
from pathlib import Path
from typing import Any
from typing import ClassVar
from typing import cast
from uuid import NAMESPACE_DNS
from uuid import uuid5
from uuid import uuid7

import zmq
import zmq.asyncio

from snapper.application.ai_review.service import AiReviewDecisionOutcome
from snapper.application.notify.rules.late_candle_entry_skipped import (
    LATE_CANDLE_ENTRY_SKIPPED_TOPIC,
)
from snapper.application.notify.rules.late_candle_entry_skipped import LateCandleEntrySkippedPage
from snapper.application.services.signals.service import signal_service
from snapper.config.settings import get_bootstrap_settings
from snapper.core.paired_execution import compute_paired_group_key
from snapper.core.strategy_order_cap import resolve_configured_order_base_qty
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionMode
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import MarketDataExchange
from snapper.core.types import MarketDataTypeEnum
from snapper.core.types import PairedExecutionPolicy
from snapper.core.types import TradeSideEnum
from snapper.data.repository import Repository
from snapper.data.repository import get_repository
from snapper.data.repository_types import CandleRow
from snapper.infrastructure.historical.polygon.loader import GroupedDailyRow
from snapper.infrastructure.historical.polygon.loader import load_recent_grouped_daily
from snapper.messaging.infrastructure.gap_detector import GapDetector
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.infrastructure.validated_socket import HWM_MARKET_DATA
from snapper.messaging.infrastructure.validated_socket import ValidatedPublisher
from snapper.messaging.infrastructure.validated_socket import ValidatedSubscriber
from snapper.messaging.infrastructure.validated_socket import apply_hwm
from snapper.messaging.infrastructure.validated_socket import apply_subscriber_keepalive
from snapper.messaging.schemas.data import CandleData
from snapper.messaging.schemas.data import SettingChangedData
from snapper.messaging.schemas.data import SignalData
from snapper.messaging.schemas.data import TickData
from snapper.messaging.schemas.data import TradeData
from snapper.messaging.schemas.messages import MessageParseError
from snapper.messaging.schemas.messages import parse_message
from snapper.messaging.topics.builders import parse_market_topic
from snapper.messaging.topics.builders import signal_topic
from snapper.strategies.frame_context import get_frame_provenance
from snapper.strategies.frame_context import restore_frame_provenance
from snapper.strategies.frame_context import set_frame_provenance
from snapper.strategies.frame_context import snapshot_frame_provenance
from snapper.strategies.health import StrategyHealthMonitor
from snapper.strategies.late_candles import DEFAULT_LIVE_ENTRY_CANDLE_MAX_AGE
from snapper.strategies.late_candles import POSITION_READ_TIMEOUT_SECONDS
from snapper.strategies.late_candles import LateCandleContext
from snapper.strategies.late_candles import LateCandleEntryGuard
from snapper.strategies.late_candles import is_flat_signal
from snapper.strategies.late_candles import resolve_live_entry_candle_max_age
from snapper.strategies.liveness import stall_timeout_from_env
from snapper.strategies.missing_candles import MissingCandleTracker
from snapper.strategies.missing_candles import missing_candle_alert_enabled
from snapper.strategies.models import StrategyConfig
from snapper.strategies.models import StrategySignal
from snapper.strategies.models import StrategySignalResult
from snapper.strategies.signal_writes import SignalWrites
from snapper.strategies.system_events import SystemMessageRouter

__all__ = [
    "BaseStrategy",
    "CompositeStrategy",
    "StrategySignal",
    "StrategySignalResult",
    "StrategyConfig",
]


logger = logging.getLogger(__name__)
_bootstrap_settings = get_bootstrap_settings()

_WARMUP_CANDLE_NAMESPACE = uuid5(NAMESPACE_DNS, "snapper.strategies.warmup.candle")
"""Namespace for deterministic warmup-candle ``public_id`` values."""

_WARMUP_SESSION_ID = "warmup"
"""``session_id`` stamped on warmup-prefilled candles (provenance marker)."""

_DEFAULT_POLYGON_CACHE_ROOT = "data/polygon/cache"
"""Default Polygon cache root for warmup prefill (override via params)."""

_MARKET_TOPIC_PREFIX = "market."
"""Prefix for market data topics consumed by strategies."""

_FEED_HEARTBEAT_PREFIX = "system.heartbeats.feed."
"""Prefix for feed heartbeats that require exact subscription validation."""


def _native_to_polygon_crypto_ticker(native_symbol: str) -> str | None:
    """Derive the Polygon REST crypto ticker for a native ``BASE-QUOTE`` symbol.

    Pure transform (``FET-USD`` -> ``X:FETUSD``) — the live ``SymbolMapperService``
    is populated from ``system.symbol_aliases`` and is empty at warmup time, so
    the ticker must be derived without it.

    Args:
        native_symbol: Native ``BASE-QUOTE`` symbol.

    Returns:
        The ``X:{BASE}{QUOTE}`` ticker, or ``None`` if the symbol is not a single
        ``BASE-QUOTE`` pair.
    """
    parts = native_symbol.split("-")
    if len(parts) != 2 or not parts[0] or not parts[1]:
        return None
    return f"X:{parts[0].upper()}{parts[1].upper()}"


def _grouped_row_to_warmup_candle(
    row: GroupedDailyRow, *, instrument: str, exchange: str, sequence_id: int
) -> CandleData:
    """Project a cached grouped-daily row to a warmup :class:`CandleData`.

    ``open_at`` is the UTC day START (``closing_timestamp`` floored to 00:00 UTC),
    matching the synthesized live 1d boundary so the warmup series is continuous
    with live bars. The envelope fields are synthetic (this bar never crossed the
    bus): a deterministic ``public_id`` keyed by ``exchange|instrument|1d|open_at``,
    ``session_id="warmup"``.

    Args:
        row: Cached grouped-daily row.
        instrument: Native instrument symbol (the candle-buffer key).
        exchange: Market-data exchange for the candle envelope (source exchange
            for paper inputs).
        sequence_id: Monotonic sequence id within the warmup batch.

    Returns:
        A 1d :class:`CandleData` suitable for the strategy candle buffer.
    """
    open_at = row.closing_timestamp.astimezone(UTC).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    open_at_ms = int(open_at.timestamp() * 1000)
    public_id = str(uuid5(_WARMUP_CANDLE_NAMESPACE, f"{exchange}|{instrument}|1d|{open_at_ms}"))
    return CandleData(
        public_id=public_id,
        timestamp=open_at,
        session_id=_WARMUP_SESSION_ID,
        sequence_id=sequence_id,
        instrument=instrument,
        exchange=cast(MarketDataExchange, exchange),
        timeframe="1d",
        open_at=open_at,
        open=float(row.open),
        high=float(row.high),
        low=float(row.low),
        close=float(row.close),
        volume=float(row.volume),
        vwap=float(row.vwap) if row.vwap is not None else None,
        trades=row.total_trades,
    )


def _db_row_to_warmup_candle(
    row: CandleRow, *, instrument: str, exchange: str, timeframe: str, sequence_id: int
) -> CandleData:
    """Project a persisted :class:`CandleRow` to a warmup :class:`CandleData`.

    The DB-first counterpart of :func:`_grouped_row_to_warmup_candle` (Phase 3
    slice 5, timeframe-generalized in P2). ``open_at`` is the persisted
    canonical window boundary, already aligned with the live synthesized bars
    of the same timeframe, so the warmed series is continuous with what live
    ``on_candle`` will receive. Uses the same deterministic ``public_id``
    (``exchange|instrument|timeframe|open_at``) and ``session_id="warmup"``
    envelope as the cache path.

    Args:
        row: Persisted candle row from the repository.
        instrument: Native instrument symbol (the candle-buffer key).
        exchange: Market-data exchange for the candle envelope.
        timeframe: Candle timeframe of the warmed leg (stamped on the
            envelope and folded into the deterministic public-id key so
            different-timeframe warmups of one instrument never collide).
        sequence_id: Monotonic sequence id within the warmup batch.

    Returns:
        A :class:`CandleData` suitable for the strategy candle buffer.
    """
    open_at = row["open_at"]
    open_at_ms = int(open_at.timestamp() * 1000)
    public_id = str(
        uuid5(_WARMUP_CANDLE_NAMESPACE, f"{exchange}|{instrument}|{timeframe}|{open_at_ms}")
    )
    return CandleData(
        public_id=public_id,
        timestamp=open_at,
        session_id=_WARMUP_SESSION_ID,
        sequence_id=sequence_id,
        instrument=instrument,
        exchange=cast(MarketDataExchange, exchange),
        timeframe=timeframe,
        open_at=open_at,
        open=row["open"],
        high=row["high"],
        low=row["low"],
        close=row["close"],
        volume=row["volume"],
        vwap=row["vwap"],
        trades=row["trades"],
    )


async def _close_resource_async(resource: Any) -> None:
    """Close a strategy resource and await async close methods when needed.

    Args:
        resource: Resource exposing a close method.
    """
    close = getattr(resource, "close", None)
    if not callable(close):
        return
    result = close()
    if asyncio.iscoroutine(result):
        await result


def _close_resource_sync(resource: Any) -> None:
    """Close a strategy resource during sync cleanup paths.

    Args:
        resource: Resource exposing a close method.
    """
    close = getattr(resource, "close", None)
    if not callable(close):
        return
    result = close()
    if asyncio.iscoroutine(result):
        result.close()


class BaseStrategy(ABC):
    """Abstract base class for trading strategies.

    Provides ZMQ-based market data subscription, signal publishing,
    heartbeat monitoring, and lifecycle management.

    Attributes:
        config: Strategy configuration.
        name: Strategy instance name.
        inputs: List of input topics.
        outputs: List of output instruments.
        exchange: Target exchange.
        params: Strategy parameters.
        output_topics: Generated output topic names.
        candle_buffer: Buffer of recent candles per instrument.
    """

    PAIRED_EXECUTION_POLICY: PairedExecutionPolicy | None = None
    """Paired-execution policy for multi-leg emissions, or ``None``.

    A strategy that can return a ``list[StrategySignal]`` (a leg group) MUST
    declare the policy that governs the group so the paired-execution arming
    barrier knows how to coordinate the legs (``"simultaneous"`` arms all legs
    together; ``"sequential_handoff"`` arms leg N+1 only after leg N is
    terminal). Single-leg strategies leave this ``None``; emitting a multi-leg
    group with no declared policy is a fail-closed error.
    """

    REFERENCE_IDENTITY_PARAMS: ClassVar[Mapping[str, str]] = {}
    """Nested ``params`` keys that are identity REFERENCES to resolve.

    Maps a nested parameter name to its reference kind
    (``"wallet"``/``"operator"``/``"user"``). A scoped strategy declares the
    identity params it carries under ``config.params`` so the shared scope
    resolver can rewrite a ``label:`` reference to a canonical public id at
    launch, exactly as the top-level ``wallet_public_id``/``operator_public_id``
    fields are resolved. Non-scoped strategies leave this empty.
    """

    SEEDED_IDENTITY_PARAMS: ClassVar[tuple[str, ...]] = ()
    """Nested ``params`` keys that are SEEDED-ONCE identity tokens.

    Names the nested parameters that carry a generate-once correlation token
    (a fresh UUID7 with no backing row) rather than a reference to an existing
    entity. The persistence layer mints these fill-if-empty so the operator
    never hand-authors a UUID7; they are never label-resolved and never
    rotated once populated. Non-scoped strategies leave this empty.
    """

    SUPPORTS_MISSING_CANDLE_ALERT: ClassVar[bool] = True

    LIVE_ENTRY_CANDLE_MAX_AGE: ClassVar[timedelta] = DEFAULT_LIVE_ENTRY_CANDLE_MAX_AGE
    """Longest delay after window close that still admits a live entry."""

    def __init__(self, config: StrategyConfig) -> None:
        """Initialize the strategy.

        Args:
            config: Strategy configuration.
        """
        self.config = config
        self.name = config.name
        self.inputs = config.inputs
        self.outputs = config.outputs
        self.exchange = config.exchange
        self.params = config.params
        self._running = False
        self.output_topics: list[str] = [
            self._signal_topic_for(instrument) for instrument in self.outputs
        ]
        logger.info(
            f"Strategy {self.name} initialized with {len(self.output_topics)} output topics: {self.output_topics}"
        )
        self.zmq_context: zmq.asyncio.Context | None = None
        self.subscriber: ValidatedSubscriber | None = None
        self.publisher: ValidatedPublisher | None = None
        self.msg_publisher: MessagePublisher | None = None
        self._tracker: SequenceTracker = SequenceTracker()
        self._gap_detector: GapDetector = GapDetector(f"strategy.{config.name}")
        self.candle_buffer: dict[str, list[CandleData]] = {}
        self._warmup_through_open_at: datetime | None = None
        self._warmup_high_water: dict[str, datetime] = {}
        self._target: dict[str, StrategySignal] = {}
        self._listen_task: asyncio.Task[None] | None = None
        self._heartbeat_task: asyncio.Task[None] | None = None
        self._missing_candles: MissingCandleTracker | None = None
        self.last_data_timestamp: float = time.time()
        self.heartbeat_seq: int = 0
        self._feed_heartbeats: dict[str, dict[str, Any]] = {}
        self._last_data_ts: float | None = None
        self._current_candle_arrived_at: datetime | None = None
        self._is_paper_input = any(StrategyConfig._is_paper_or_replay(inp) for inp in self.inputs)
        self._late_candles = LateCandleEntryGuard(
            config.name,
            resolve_live_entry_candle_max_age(config.params, self.LIVE_ENTRY_CANDLE_MAX_AGE),
        )
        self._signal_writes = SignalWrites(config.name)
        self._health_monitor = StrategyHealthMonitor(self)
        self._system_router = SystemMessageRouter(self)

    @property
    def degraded_reason(self) -> str | None:
        """Report a condition that needs operator attention.

        A non-``None`` reason raises an otherwise healthy strategy heartbeat
        to WARNING, which the system-degradation alert pages on.

        Returns:
            The condition, or ``None`` by default.
        """
        return None

    @property
    def degraded_code(self) -> str | None:
        """Report a stable code for :attr:`degraded_reason`.

        Each code pages as its own alert episode; see
        :mod:`snapper.core.degraded_codes`.

        Returns:
            The code, or ``None`` by default.
        """
        return None

    @property
    def order_base_qty(self) -> Decimal | None:
        """Return the validated base-asset target quantity when configured.

        Returns:
            Exact Decimal order_base_qty, or None when unconfigured.
        """
        return resolve_configured_order_base_qty(
            self.config.order_base_qty, self.params, self.config.max_order_base_qty
        )

    def _size_entry_signal(
        self, signal: StrategySignal, scale: Decimal = Decimal(1)
    ) -> StrategySignal | None:
        """Size an entry in base units on live exchanges and as a fraction on paper.

        Args:
            signal: Entry signal carrying the strategy's paper strength.
            scale: Per-leg multiplier, bounded by the primary target.

        Returns:
            The sized signal, or None when its quantity cannot be safely emitted.
        """
        if not scale.is_finite() or not Decimal(0) < scale <= Decimal(1):
            return None
        target = (
            Decimal(str(signal.strength))
            if self.exchange == ExchangeEnum.PAPER
            else self.order_base_qty
        )
        if target is None:
            return None
        with localcontext() as context:
            context.prec = len(target.as_tuple().digits) + len(scale.as_tuple().digits)
            quantity = target * scale
        wire_strength = float(quantity)
        if Decimal(str(wire_strength)) != quantity:
            return None
        signal.strength = wire_strength
        return signal

    def _signal_topic_for(self, instrument: str) -> str:
        """Return the output topic a signal on ``instrument`` publishes to.

        Single source of truth for the PAPER-vs-live topic shape, shared
        by ``output_topics`` construction, group validation, and
        ``emit_signal`` so the allowed-output check can never drift from
        the actual publish topic.

        Args:
            instrument: The instrument symbol.

        Returns:
            The signal topic string. PAPER routes carry the strategy
            name; live routes carry the ``"live"`` discriminator.
        """
        if self.exchange == ExchangeEnum.PAPER:
            return signal_topic(self.exchange, instrument, self.name)
        return signal_topic(self.exchange, instrument, "live")

    def _normalize_signal_group(self, result: StrategySignalResult) -> list[StrategySignal]:
        """Normalize and group-validate a callback return, fail-closed.

        Converts the union return contract (``None`` / single
        :class:`StrategySignal` / ``list[StrategySignal]``) into a flat
        list, then enforces the multi-leg group invariants BEFORE any
        signal is published or recorded. Validation raises rather than
        emitting a partial group, so a malformed multi-leg return can
        never leave one leg of a spread naked.

        Args:
            result: The value returned by ``on_candle`` / ``on_tick`` /
                ``on_trade``.

        Returns:
            The validated signals in strategy-declared order; empty when
            the callback returned ``None`` or an empty list.

        Raises:
            TypeError: If the return value, or any element of a returned
                list, is not a :class:`StrategySignal`.
            ValueError: If two legs share an instrument, or a leg's
                instrument does not map to a configured output topic.
        """
        if result is None:
            return []
        if isinstance(result, StrategySignal):
            signals = [result]
        elif isinstance(result, list):
            signals = result
        else:
            raise TypeError(
                f"Strategy {self.name}: callback must return None, StrategySignal, "
                f"or list[StrategySignal]; got {type(result).__name__}"
            )
        seen: set[str] = set()
        for signal in signals:
            if not isinstance(signal, StrategySignal):
                raise TypeError(
                    f"Strategy {self.name}: every leg must be a StrategySignal; "
                    f"got {type(signal).__name__}"
                )
            if signal.instrument in seen:
                raise ValueError(
                    f"Strategy {self.name}: duplicate instrument '{signal.instrument}' "
                    f"in one signal group"
                )
            seen.add(signal.instrument)
            topic = self._signal_topic_for(signal.instrument)
            if topic not in self.output_topics:
                raise ValueError(
                    f"Strategy {self.name}: signal for instrument '{signal.instrument}' "
                    f"not allowed; not in configured outputs: {self.outputs} "
                    f"(generated topic: {topic})"
                )
        if (
            len(signals) > 1
            and self.exchange != ExchangeEnum.PAPER
            and not _bootstrap_settings.paired_execution_guard_enabled
        ):
            raise ValueError(
                f"Strategy {self.name}: refusing to emit a {len(signals)}-leg signal group on "
                f"live exchange '{self.exchange}'. Multi-leg emission is not venue-execution "
                f"atomic on its own, so one leg could reject or fill late and leave one-sided "
                f"exposure. Set PAIRED_EXECUTION_GUARD_ENABLED=true only once the paired-execution "
                f"guard is deployed. Paper multi-leg is always allowed."
            )
        return signals

    @property
    def is_running(self) -> bool:
        """Check if the strategy is currently running.

        Returns:
            True if the strategy is running, False otherwise.
        """
        return self._running

    def required_candle_history(self) -> int:
        """Return number of candle bars needed for indicator warm-up.

        Override in subclasses that need historical candles to compute
        indicators before generating signals. Default: 0 (no warm-up).

        Returns:
            Number of warm-up bars required.
        """
        return 0

    def requires_aligned_warmup(self) -> bool:
        """Return whether warm-up legs must install ALL-OR-NOTHING date-aligned.

        Aligned mode is mandatory for strategies whose signal math relates
        legs to each other (a cointegration PAIR computes a spread; a
        misaligned or partially-warmed leg set produces false signals on a
        money path). Regardless of this hook, any strategy with MORE THAN
        ONE candle input leg is warmed in aligned mode (fail-closed): a
        future multi-leg strategy that forgets this override can never
        silently warm misaligned partial legs. Default: False (single-leg
        strategies warm per-instrument).

        Returns:
            True when warm-up must be date-aligned across all legs.
        """
        return False

    async def on_candle(self, instrument: str, candle: CandleData) -> StrategySignalResult:
        """Handle incoming candle data.

        Args:
            instrument: The instrument symbol.
            candle: The candle data with OHLCV data.

        Returns:
            ``None``, a single :class:`StrategySignal`, or a
            ``list[StrategySignal]`` (multiple legs emitted together, in
            strategy-declared order). Single-leg strategies may keep the
            narrower ``StrategySignal | None`` return.
        """
        await asyncio.sleep(0)
        return None

    async def on_tick(self, instrument: str, tick: TickData) -> StrategySignalResult:
        """Handle incoming tick data.

        Args:
            instrument: The instrument symbol.
            tick: The tick data with bid/ask data.

        Returns:
            ``None``, a single :class:`StrategySignal`, or a
            ``list[StrategySignal]`` for multi-leg emission.
        """
        await asyncio.sleep(0)
        return None

    async def on_trade(self, instrument: str, trade: TradeData) -> StrategySignalResult:
        """Handle incoming trade data.

        Args:
            instrument: The instrument symbol.
            trade: The trade data with trade details.

        Returns:
            ``None``, a single :class:`StrategySignal`, or a
            ``list[StrategySignal]`` for multi-leg emission.
        """
        await asyncio.sleep(0)
        return None

    @abstractmethod
    async def reset(self) -> None:
        """Reset strategy state for replay or reinitialization."""
        ...

    async def _setup_publisher(self) -> None:
        """Set up the ZMQ publisher socket for signal emission."""
        if not self.publisher:
            assert self.zmq_context is not None, "ZMQ context must be initialized in start()"
            raw_pub_socket = self.zmq_context.socket(zmq.PUB)
            apply_hwm(raw_pub_socket, sndhwm=HWM_MARKET_DATA)
            broker_addr = _bootstrap_settings.zmq_broker_xsub
            logger.info(f"Strategy {self.name}: Connecting publisher to broker {broker_addr}")
            raw_pub_socket.connect(broker_addr)
            self.publisher = ValidatedPublisher(raw_pub_socket)
            self.msg_publisher = MessagePublisher(self.publisher, self._tracker)
            logger.info(f"Strategy {self.name}: Publisher initialized successfully")
        await asyncio.sleep(0)

    async def start(self) -> None:
        """Start the strategy and begin processing market data.

        A start that fails or is cancelled before returning releases any
        allocated ZMQ context, sockets, and background tasks via :meth:`stop`
        so restart loops cannot leak contexts or leave tasks running.
        An ordinary cleanup error is logged without replacing the failure or
        cancellation that interrupted startup.
        """
        self._health_monitor.reset_observations()
        self._running = True
        if not self.zmq_context:
            self.zmq_context = zmq.asyncio.Context()
            logger.info(f"Strategy {self.name}: ZMQ context created")
        try:
            await self._warmup_candle_buffer()
            await self._subscribe_inputs()
            await self._setup_publisher()
            self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())
        except BaseException:
            try:
                await self.stop()
            except Exception as cleanup_error:
                logger.warning("Strategy {}: startup cleanup failed: {}", self.name, cleanup_error)
            raise

    async def _handle_settings_update(self, envelope: SettingChangedData) -> None:
        """Handle dynamic settings update from ZMQ.

        Args:
            envelope: Names the setting that changed.
        """
        await self._system_router.handle_settings_update(envelope)

    def _release_zmq_context(self) -> None:
        """Destroy the strategy's ZMQ context with linger 0 and clear references.

        ``destroy(linger=0)`` also closes any unwrapped socket created during a
        failed start, avoiding the permanent hang that ``term()`` or GC
        finalization would cause on the event loop.
        """
        if self.zmq_context is not None:
            self.zmq_context.destroy(linger=0)
            self.zmq_context = None
        self.subscriber = None
        self.publisher = None
        self.msg_publisher = None

    async def stop(self) -> None:
        """Stop the strategy and clean up resources.

        The listen task is cancelled BEFORE the subscriber socket closes:
        the loop re-raises recv-level failures (so the process watchdog
        can restart a dead loop), and closing the socket under a live
        ``recv_multipart`` could wake it with a non-cancel error that
        would make an intentional stop look like a crash. Any exception
        the dying task raises during an intentional stop is suppressed.

        A signal write that is still cleaning up gets a short moment and is then
        left behind, so a dead database connection can't hold up the stop.

        The ZMQ context is always destroyed with ``linger=0`` in a ``finally``
        block so an unwrapped socket or cancellation during shutdown cannot
        leak the context or block the event loop.
        """
        self._running = False
        self._missing_candles = None
        try:
            if self._listen_task and not self._listen_task.done():
                self._listen_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await self._listen_task
            await self._unsubscribe_inputs()
            if self._heartbeat_task and not self._heartbeat_task.done():
                self._heartbeat_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await self._heartbeat_task
            if self.publisher:
                self.publisher.setsockopt(zmq.LINGER, 0)
                await _close_resource_async(self.publisher)
                self.publisher = None
            await self._signal_writes.settle()
        finally:
            self._release_zmq_context()

    def __del__(self) -> None:
        """Attempt to release ZMQ resources during garbage collection."""
        heartbeat_task = getattr(self, "_heartbeat_task", None)
        if heartbeat_task is not None and not heartbeat_task.done():
            with contextlib.suppress(Exception):
                heartbeat_task.cancel()
        listen_task = getattr(self, "_listen_task", None)
        if listen_task is not None and not listen_task.done():
            with contextlib.suppress(Exception):
                listen_task.cancel()
        subscriber = getattr(self, "subscriber", None)
        if subscriber is not None:
            with contextlib.suppress(Exception):
                _close_resource_sync(subscriber)
            self.subscriber = None
        publisher = getattr(self, "publisher", None)
        if publisher is not None:
            with contextlib.suppress(Exception):
                _close_resource_sync(publisher)
            self.publisher = None
        self.msg_publisher = None
        zmq_context = getattr(self, "zmq_context", None)
        if zmq_context is not None:
            destroy = getattr(zmq_context, "destroy", None)
            if callable(destroy):
                with contextlib.suppress(Exception):
                    destroy(linger=0)
            else:
                with contextlib.suppress(Exception):
                    zmq_context.term()
            self.zmq_context = None

    def _connect_subscriber_socket(self, raw_sub_socket: zmq.asyncio.Socket) -> None:
        """Connect the subscriber socket to broker or direct feed.

        Args:
            raw_sub_socket: ZMQ subscriber socket to connect.
        """
        use_broker = self.params.get("use_broker", True)
        if use_broker:
            broker_addr = _bootstrap_settings.zmq_broker_xpub
            logger.info(f"Strategy {self.name}: Connecting subscriber to broker {broker_addr}")
            raw_sub_socket.connect(broker_addr)
        else:
            feed_addr = self.params.get("feed_addr", "tcp://127.0.0.1:5555")
            logger.info(f"Strategy {self.name}: Connecting subscriber to feed {feed_addr}")
            raw_sub_socket.connect(feed_addr)

    def _subscribe_feed_heartbeats(self) -> None:
        """Subscribe to heartbeat topics for exchanges in input market topics."""
        assert self.subscriber is not None
        for heartbeat_topic in self._health_monitor.feed_heartbeat_topics:
            logger.info(
                f"Strategy {self.name}: Subscribing to {heartbeat_topic} for feed health monitoring"
            )
            self.subscriber.subscribe(heartbeat_topic)

    def _open_subscriber_socket(self) -> None:
        """Create, tune, connect, and subscribe the ZMQ SUB socket."""
        assert self.zmq_context is not None, "ZMQ context must be initialized in start()"
        raw_sub_socket = self.zmq_context.socket(zmq.SUB)
        apply_hwm(raw_sub_socket, rcvhwm=HWM_MARKET_DATA)
        apply_subscriber_keepalive(raw_sub_socket)
        self._connect_subscriber_socket(raw_sub_socket)
        self.subscriber = ValidatedSubscriber(raw_sub_socket)
        for topic in self.inputs:
            logger.info(f"Strategy {self.name}: Subscribing to {topic}")
            self.subscriber.subscribe(topic)
        logger.info(f"Strategy {self.name}: Subscribing to system.symbol_aliases")
        self.subscriber.subscribe("system.symbol_aliases")
        logger.info(f"Strategy {self.name}: Subscribing to system.settings")
        self.subscriber.subscribe("system.settings")
        self._subscribe_feed_heartbeats()
        if self._is_paper_input:
            logger.info(
                f"Strategy {self.name}: Auto-subscribing to system.replay. (paper input detected)"
            )
            self.subscriber.subscribe("system.replay.")

    async def _reconnect_subscriber_socket(self) -> None:
        """Replace a silently stalled subscriber socket and replay all subscriptions."""
        if self.subscriber is not None:
            await _close_resource_async(self.subscriber)
            self.subscriber = None
        self._open_subscriber_socket()

    async def _subscribe_inputs(self) -> None:
        """Subscribe to input topics via ZMQ."""
        if self.subscriber:
            await asyncio.sleep(0)
            return
        self._open_subscriber_socket()
        self._start_missing_candle_alert()
        self._listen_task = asyncio.create_task(self._listen_loop())
        await asyncio.sleep(0)

    def _start_missing_candle_alert(self) -> None:
        """Start the alert clock after warmup and the live subscriptions."""
        if not self.SUPPORTS_MISSING_CANDLE_ALERT or not missing_candle_alert_enabled(self.params):
            return
        tracker = MissingCandleTracker(self.inputs, datetime.now(UTC))
        if tracker:
            self._missing_candles = tracker
        else:
            logger.warning(
                "Strategy %s: missing_candle_alert enabled without an exact Kraken candle topic "
                "with a supported timeframe",
                self.name,
            )

    async def _unsubscribe_inputs(self) -> None:
        """Unsubscribe from all input topics."""
        if self.subscriber:
            await _close_resource_async(self.subscriber)
            self.subscriber = None
        await asyncio.sleep(0)

    def _handle_system_heartbeat(self, topic_str: str, payload_str: str) -> None:
        """Credit subscriber activity and continuity after accepting a feed heartbeat.

        Args:
            topic_str: The ZMQ topic string.
            payload_str: The JSON payload string.
        """
        heartbeat = self._system_router.handle_system_heartbeat(topic_str, payload_str)
        if heartbeat is None:
            return
        self.last_data_timestamp = time.time()
        self._gap_detector.check(
            topic_str, heartbeat.session_id, heartbeat.sequence_id, wallet_public_id=""
        )

    def _handle_symbol_aliases_update(self) -> None:
        """Handle symbol_aliases system message by refreshing cache."""
        self._system_router.handle_symbol_aliases_update()

    async def _handle_replay_start(self, payload_str: str) -> None:
        """Handle replay start system message.

        Args:
            payload_str: The JSON payload string.
        """
        await self._system_router.handle_replay_start(payload_str)

    def _handle_replay_end(self, payload_str: str) -> None:
        """Handle replay end system message.

        Args:
            payload_str: The JSON payload string.
        """
        self._system_router.handle_replay_end(payload_str)

    async def _handle_system_message(self, topic_str: str, payload_str: str) -> None:
        """Route a system message to the appropriate handler.

        Args:
            topic_str: The ZMQ topic string.
            payload_str: The JSON payload string.
        """
        if topic_str == "system.symbol_aliases":
            self._handle_symbol_aliases_update()
        elif topic_str == "system.settings":
            envelope = SettingChangedData.from_json(payload_str)
            await self._handle_settings_update(envelope)
        elif topic_str.startswith(_FEED_HEARTBEAT_PREFIX):
            self._handle_system_heartbeat(topic_str, payload_str)
        elif topic_str == "system.replay.start":
            await self._handle_replay_start(payload_str)
        elif topic_str == "system.replay.end":
            self._handle_replay_end(payload_str)

    def _check_gap_parsed(self, topic: str, payload_str: str) -> None:
        """Check continuity and observe candle receipts using typed message parsing.

        Parses the payload via parse_message to get session_id and sequence_id.
        Silently skips messages that fail parsing (e.g. unknown types).
        Passes ``wallet_public_id`` (when the typed message
        carries one) so per-wallet streams on the same topic do not
        interleave into false gaps.
        """
        try:
            msg = parse_message(payload_str)
            wallet_public_id = getattr(msg, "wallet_public_id", "") or ""
            self._gap_detector.check(
                topic, msg.session_id, msg.sequence_id, wallet_public_id=wallet_public_id
            )
            if isinstance(msg, CandleData):
                self._health_monitor.record_closed_candle(topic, msg)
        except MessageParseError:
            pass

    async def _recv_next_frame(self, stall_timeout: float) -> tuple[str, bytes] | None:
        """Receive the next subscriber frame, returning None on a stall timeout."""
        assert self.subscriber is not None
        if stall_timeout > 0.0:
            try:
                return await asyncio.wait_for(
                    self.subscriber.recv_multipart(),
                    timeout=stall_timeout,
                )
            except TimeoutError:
                return None
        return await self.subscriber.recv_multipart()

    async def _listen_loop(self) -> None:
        """Main loop for receiving and processing market data."""
        if not self.subscriber:
            logger.error(f"Strategy {self.name}: No subscriber socket in listen loop")
            return
        has_live_market_inputs = not self._is_paper_input and any(
            topic.startswith(_MARKET_TOPIC_PREFIX) for topic in self.inputs
        )
        stall_timeout = stall_timeout_from_env() if has_live_market_inputs else 0.0
        logger.info(f"Strategy {self.name}: Starting listen loop")
        try:
            while self._running:
                frame = await self._recv_next_frame(stall_timeout)
                if frame is None:
                    if not self._running:
                        break
                    if self.subscriber.has_pending():
                        continue
                    logger.warning(
                        f"Strategy {self.name}: No bus frames received for "
                        f"{stall_timeout:.0f}s; reconnecting subscriber socket"
                    )
                    await self._reconnect_subscriber_socket()
                    continue
                topic_str, payload = frame
                payload_str = payload.decode()
                if not topic_str.startswith(_FEED_HEARTBEAT_PREFIX):
                    self.last_data_timestamp = time.time()
                await self._handle_bus_frame(topic_str, payload_str)
        except asyncio.CancelledError:
            logger.info(f"Strategy {self.name}: Listen loop cancelled")
            raise
        except Exception as e:
            logger.exception(f"Strategy {self.name}: Fatal listen-loop error: {e}")
            self._running = False
            raise

    async def _handle_bus_frame(self, topic_str: str, payload_str: str) -> None:
        """Dispatch one bus frame, isolating per-frame failures.

        A malformed or unparseable frame (bad payload schema, failing
        callback) is logged and SKIPPED — one bad frame from any
        publisher on the shared bus must never kill the strategy's
        listen loop (P7 soak finding: a single invalid candle payload
        previously ended the loop, leaving a zombie strategy that still
        heartbeated as running while consuming nothing). SIGNAL EMISSION
        stays OUTSIDE the isolation: an emit failure means the publisher
        path is broken (the decision would be silently lost bar after
        bar), so it propagates to :meth:`_listen_loop`, which re-raises
        for the process watchdog to restart the strategy. Only
        cancellation propagates from the isolated section. The frame's
        provenance context is SCOPED to this call: dispatched handlers
        record it after parsing, emission reads it, and the ``finally``
        restores the pre-frame value so a replay frame never sticks to
        the long-lived listener task (detached tasks keep their copy).

        Feed heartbeats go through exact topic and component validation before
        they count as subscriber activity or reach the gap detector.

        Args:
            topic_str: The decoded frame topic.
            payload_str: The decoded frame payload JSON.
        """
        signals: list[StrategySignal] = []
        provenance_token = snapshot_frame_provenance()
        try:
            try:
                if not topic_str.startswith(_FEED_HEARTBEAT_PREFIX):
                    self._check_gap_parsed(topic_str, payload_str)
                if topic_str.startswith("system."):
                    await self._handle_system_message(topic_str, payload_str)
                    return
                if topic_str.startswith(_MARKET_TOPIC_PREFIX):
                    parsed = parse_market_topic(topic_str)
                    if parsed is None:
                        logger.warning(f"Strategy {self.name}: Malformed market topic: {topic_str}")
                        return
                    signals = await self._dispatch_market_data(
                        topic_str, parsed.instrument, payload_str
                    )
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.warning(
                    f"Strategy {self.name}: frame on {topic_str} skipped after handler error: {e}"
                )
                return
            await self._emit_signal_group(signals)
        finally:
            restore_frame_provenance(provenance_token)

    def _is_live_candle_entry_mode(self) -> bool:
        """Return whether live late-candle entry protection applies to this strategy."""
        return self.exchange != ExchangeEnum.PAPER

    async def _handle_candle_data(
        self, instrument: str, payload: str, *, topic: str | None = None
    ) -> list[StrategySignal]:
        """Handle incoming candle data.

        Warm-up floor: bars at or before the instrument's warm-up
        high-water (including live re-publishes of the final warmed
        window) update the candle buffer but NEVER reach ``on_candle`` —
        suppressing only the returned signals would still let warmed bars
        mutate strategy-local signal state (cooldowns, last-histogram
        caches). Warmed bars are context, not triggers. Strategies that
        call ``emit_signal`` directly (consult pattern) bypass this floor
        by design. Replay and :class:`CompositeStrategy` reuse this
        handler and inherit the guard.

        Live late-candle guard: in live mode, arrival time is captured before
        ``on_candle`` runs. On a live candle whose window closed more than
        ``LIVE_ENTRY_CANDLE_MAX_AGE`` (or ``params["max_live_entry_candle_age_seconds"]``)
        ago — or whose close age cannot be verified — flat closes and proven
        position reductions pass through, opposite-side flips flatten to close
        the old position, repeated standing targets stay silent, and blocked
        openings or increases publish an immediate notice on
        ``bus.strategy_late_candle_entry``.

        Args:
            instrument: The instrument symbol.
            payload: The JSON payload string.
            topic: Exact bus topic when monitoring candle receipts.

        Returns:
            The validated signal group from ``on_candle`` (empty when the
            handler produced no signal, the bar sits under the warm-up
            floor, or live late-candle protection skipped every signal).
            The group is normalized and fail-closed-validated before return,
            so callers receive only publishable signals.
        """
        candle = CandleData.from_json(payload)
        arrived_at = datetime.now(UTC)
        if topic is not None and self._missing_candles is not None:
            self._missing_candles.record(topic, candle, arrived_at)
        set_frame_provenance(candle.origin, candle.replay_window_start, candle.replay_window_end)
        self._last_data_ts = candle.open_at.timestamp()
        self._buffer_candle(instrument, candle)
        high_water = self._warmup_high_water.get(instrument)
        if high_water is not None and candle.open_at <= high_water:
            logger.info(
                f"Strategy {self.name}: {instrument} bar {candle.open_at.isoformat()} is at or "
                f"below the warmup high-water {high_water.isoformat()}; buffered without callback"
            )
            return []
        self._current_candle_arrived_at = arrived_at
        try:
            callback_result = await self.on_candle(instrument, candle)
        finally:
            self._current_candle_arrived_at = None
        raw_group = self._normalize_signal_group(callback_result)
        signaled_this_bar = {sig.instrument for sig in raw_group}
        group = await self._filter_late_live_signals(raw_group, candle, arrived_at)
        try:
            await self._emit_reassertions(candle, signaled_this_bar, arrived_at=arrived_at)
        except Exception as exc:
            logger.warning(
                f"Strategy {self.name}: target re-assertion failed ({exc}); "
                "the bar's fresh signals still emit"
            )
        return group

    async def _read_live_positions(
        self,
        instruments: set[str],
        now: datetime,
    ) -> dict[str, float | None]:
        """Read current signed positions for ``instruments`` in the strategy's live wallet."""
        unknown: dict[str, float | None] = dict.fromkeys(instruments)
        if not self.config.wallet_public_id:
            return unknown
        try:
            repo = get_repository(_bootstrap_settings.db_url)
            async with asyncio.timeout(POSITION_READ_TIMEOUT_SECONDS):
                rows = await repo.get_positions(
                    now, wallet_public_ids=[self.config.wallet_public_id]
                )
        except Exception as exc:
            logger.warning(
                f"Strategy {self.name}: could not read positions for late-candle guard ({exc})"
            )
            return unknown
        totals: dict[str, float | None] = dict.fromkeys(instruments, 0.0)
        venue = str(self.exchange)
        for row in rows:
            symbol = row["instrument"]
            if row["exchange"] == venue and symbol in totals:
                current = totals[symbol] or 0.0
                totals[symbol] = current + float(row["quantity"])
        return totals

    async def _publish_late_candle_skip(
        self,
        candle: CandleData,
        age: timedelta | None,
        instruments: tuple[str, ...],
        *,
        max_age: timedelta,
    ) -> None:
        """Publish an immediate bus notice for a skipped live late-candle entry."""
        if self.msg_publisher is None:
            return
        tracker = self.msg_publisher.tracker
        try:
            page = LateCandleEntrySkippedPage(
                sequence_id=tracker.next_sequence(LATE_CANDLE_ENTRY_SKIPPED_TOPIC),
                public_id=str(uuid7()),
                timestamp=datetime.now(UTC),
                session_id=tracker.session_id,
                strategy_name=self.name,
                wallet_public_id=self.config.wallet_public_id,
                exchange=str(self.exchange),
                instruments=instruments,
                timeframe=candle.timeframe,
                candle_open_at=candle.open_at,
                age_seconds=age.total_seconds() if age is not None else None,
                max_age_seconds=max_age.total_seconds(),
            )
            await self.msg_publisher.send(LATE_CANDLE_ENTRY_SKIPPED_TOPIC, page, flags=zmq.NOBLOCK)
        except Exception as exc:
            logger.warning(
                f"Strategy {self.name}: could not publish late-candle alert ({type(exc).__name__})"
            )

    async def _filter_late_live_signals(
        self,
        signals: list[StrategySignal],
        candle: CandleData,
        arrived_at: datetime,
    ) -> list[StrategySignal]:
        """Classify ``signals`` against live candle age and current positions."""
        if not signals or all(is_flat_signal(sig) for sig in signals):
            return signals
        live_mode = self._is_live_candle_entry_mode()
        late, _ = self._late_candles.is_late_live_candle(
            is_live_mode=live_mode,
            candle=candle,
            now=arrived_at,
        )
        if not late:
            return signals
        non_flat_instruments = {sig.instrument for sig in signals if not is_flat_signal(sig)}
        positions = await self._read_live_positions(non_flat_instruments, arrived_at)
        decision = self._late_candles.evaluate(
            signals,
            LateCandleContext(
                candle=candle,
                now=arrived_at,
                is_live_mode=live_mode,
                present_positions=positions,
                standing_targets=self._target,
            ),
        )
        if decision.skipped_instruments:
            await self._publish_late_candle_skip(
                candle,
                decision.age,
                decision.skipped_instruments,
                max_age=self._late_candles.max_age,
            )
        return decision.signals

    async def _emit_reasserted_group(
        self,
        repriced: list[StrategySignal],
        candle: CandleData,
        arrived_at: datetime,
    ) -> None:
        """Publish a repriced re-assertion group unless a late live bar blocks non-flat targets."""
        if all(is_flat_signal(sig) for sig in repriced):
            for leg in repriced:
                await self._emit_signal_group([leg], is_reassertion=True)
            return
        late, age = self._late_candles.is_late_live_candle(
            is_live_mode=self._is_live_candle_entry_mode(),
            candle=candle,
            now=arrived_at,
        )
        if late:
            age_text = (
                f"closed {age.total_seconds():.0f} s ago"
                if age is not None
                else "unverified close age"
            )
            instruments = ", ".join(dict.fromkeys(sig.instrument for sig in repriced))
            logger.info(
                f"Strategy {self.name}: suppressed non-flat re-assertion for {instruments} "
                f"on {candle.instrument} {candle.timeframe} bar {candle.open_at.isoformat()} "
                f"({age_text}, limit {self._late_candles.max_age.total_seconds():.0f} s)"
            )
            return
        await self._emit_signal_group(repriced, is_reassertion=True)

    async def _emit_reassertions(
        self,
        candle: CandleData,
        signaled_this_bar: set[str],
        *,
        arrived_at: datetime | None = None,
    ) -> None:
        """Re-emit standing absolute targets for instruments idle this bar.

        P6 signal-safety: signals are absolute position targets and the
        coordinator delta engine no-ops an in-sync target, so re-asserting
        the standing target on every decision bar self-heals an
        at-most-once-dropped signal WITHIN a session. Runs ONLY after a
        real callback (never on a warm-up-floor bar, which returns before
        this point) and ONLY for opted-in strategies
        (:meth:`reasserts_targets`).

        Excludes any instrument that produced a fresh callback signal this
        bar — that signal IS the bar's assertion, so re-asserting a prior
        standing target for it would double-emit. Each eligible standing
        target is repriced to current market (:meth:`_reprice_reassertion`)
        and emitted as its OWN validated group via
        :meth:`_emit_signal_group` (NOT concatenated with the callback
        group), so an independent instrument's re-assertion is never
        mis-stamped as a paired leg of the callback's signal. Re-assert
        emits pass ``is_reassertion=True`` so they do NOT overwrite the
        standing target (which stays the original decision — prevents
        price/reason drift on the stored target).

        A NON-flat group (an entry) is re-asserted as one paired group
        (:meth:`_reassert_target_group` returns all legs) so the
        paired-execution atomicity holds. An ALL-flat group (an exit) is
        re-asserted as INDEPENDENT single-leg flats: flattening needs no
        cross-leg coordination, and emitting a flat PAIRED group every bar
        would churn out broken zero-leg groups (both legs delta-no-op
        against an already-flat engine). This still self-heals a dropped
        flat EXIT per leg while avoiding paired-group churn.

        A live bounded close is a single decision, so groups containing
        such a close are skipped on subsequent idle bars.

        This is IN-SESSION loss repair only: ``_target`` starts empty on a
        process restart and is repopulated from the first live decision,
        so it does NOT recover a standing target after a restart (the
        restart-orphan case — see the plan's P6 scope-out; the paper soak
        starts flat and flattens after any restart).

        Args:
            candle: The triggering candle for this decision bar.
            signaled_this_bar: Instruments that returned a fresh callback
                signal on this bar (excluded from re-assertion).
            arrived_at: Arrival UTC timestamp captured before ``on_candle``.
        """
        if not self.reasserts_targets():
            return
        checked_at = arrived_at if arrived_at is not None else datetime.now(UTC)
        reasserted: set[str] = set()
        for instrument, standing in self._target.copy().items():
            if instrument in signaled_this_bar or instrument in reasserted:
                continue
            if not self.should_reassert_targets(instrument, candle):
                continue
            group = self._reassert_target_group(instrument, standing)
            if self.exchange != ExchangeEnum.PAPER and any(
                signal.max_close_base_qty is not None for signal in group
            ):
                continue
            repriced = [self._reprice_reassertion(sig) for sig in group]
            reasserted.update(sig.instrument for sig in repriced)
            await self._emit_reasserted_group(repriced, candle, checked_at)

    def _reprice_reassertion(self, standing: StrategySignal) -> StrategySignal:
        """Return a fresh re-assertion signal repriced to current market.

        A re-assertion carries the standing ABSOLUTE target (``side`` +
        ``strength`` + ``instrument``) but MUST be repriced to the leg's
        current market — the trade runtime treats ``signal.price`` as the
        current price for mark-to-market and opening-size caps, and reuses
        ``signal.timestamp`` — so re-emitting the stale stored object would
        risk-check/size a live order against a stale price/time. Reads the
        leg's own latest buffered close (falls back to the stored price
        when the buffer is unexpectedly empty) and stamps ``timestamp=None``
        so the emit path re-stamps a fresh time.

        Args:
            standing: The stored standing-target signal.

        Returns:
            A new :class:`StrategySignal` with the same target but current
            price and a cleared timestamp.
        """
        buffer = self.candle_buffer.get(standing.instrument)
        price = buffer[-1].close if buffer else standing.price
        return StrategySignal(
            instrument=standing.instrument,
            side=standing.side,
            strength=standing.strength,
            reason=f"{standing.reason} (re-assert)",
            price=price,
            timestamp=None,
            max_close_base_qty=standing.max_close_base_qty,
        )

    def _reassert_target_group(
        self, instrument: str, standing: StrategySignal
    ) -> list[StrategySignal]:
        """Return the re-assertion group for one standing target.

        Single-leg strategies re-assert the one standing signal. Multi-leg
        strategies override to re-assert all legs of the group together so
        the paired-execution shape is preserved (never independent legs).

        Args:
            instrument: The standing-target instrument.
            standing: Its last-emitted :class:`StrategySignal`.

        Returns:
            The signals to re-assert for this instrument.
        """
        return [standing]

    def reasserts_targets(self) -> bool:
        """Return whether this strategy re-asserts standing targets each bar.

        Default ``False`` — the re-assert MECHANISM is opt-in per strategy
        (the flat-exit convention itself is unconditional). Strategies
        armed for the paper soak override to ``True`` so an
        at-most-once-dropped signal self-heals on the next decision bar.

        Returns:
            True when the bar-driven re-assert layer is active.
        """
        return False

    def should_reassert_targets(self, instrument: str, candle: CandleData) -> bool:
        """Return whether ``instrument`` may re-assert its standing target now.

        Base default: True whenever a standing target exists (the caller
        already excluded instruments that signaled this bar). Strategies
        with a decision-bar or signal-floor discipline (e.g. an aligned
        cointegration spread) override to re-assert only on a valid
        tradeable decision bar so warmed/stale/mid-window bars never
        re-assert a tradeable target.

        Args:
            instrument: The standing-target instrument.
            candle: The triggering candle for this bar.

        Returns:
            True when re-assertion is permitted for this instrument now.
        """
        del instrument, candle
        return True

    def _buffer_candle(self, instrument: str, candle: CandleData) -> None:
        """Insert a candle into the per-instrument buffer, upserting by ``open_at``.

        A candle whose ``open_at`` already exists in the buffer REPLACES the
        existing bar (the live synthesized day-D bar collides with the warmup's
        last day-D bar; a re-emit of an existing window collides too), so the
        indicator series never carries a duplicate ``open_at``. Otherwise the
        candle is appended and the buffer is pruned to ``params["buffer_size"]``.
        Used by both live candle handling and warmup prefill.

        Args:
            instrument: Buffer key (native instrument symbol).
            candle: The candle to insert.
        """
        buffer = self.candle_buffer.setdefault(instrument, [])
        for index, existing in enumerate(buffer):
            if existing.open_at == candle.open_at:
                buffer[index] = candle
                return
            if existing.open_at > candle.open_at:
                buffer.insert(index, candle)
                break
        else:
            buffer.append(candle)
        max_buffer_size = self.params.get("buffer_size", 100)
        if len(buffer) > max_buffer_size:
            buffer.pop(0)

    async def _warmup_candle_buffer(self) -> None:
        """Prefill the candle buffer with historical DB bars before live.

        Called from :meth:`start` BEFORE :meth:`_subscribe_inputs` (so no live
        frame can race the buffer). OPT-IN via the strategy contract: runs only
        when the strategy declares :meth:`required_candle_history` > 0. Every
        candle input leg is eligible under its OWN timeframe; the persisted
        plane read (``get_candles`` with ``complete=True`` under the leg's
        live venue) keeps the warmed series continuous with the live
        synthesized bars of the same timeframe.

        Mode selection (fail-closed): ALIGNED ALL-OR-NOTHING when
        :meth:`requires_aligned_warmup` OR the strategy has MORE THAN ONE
        candle leg — a multi-leg strategy whose signal math relates legs
        (e.g. a cointegration PAIR spread) must never silently warm
        misaligned partial legs, so on any shortfall aligned mode installs
        NOTHING (live-only). Aligned mode additionally requires every leg to
        share one timeframe. The Polygon crypto daily cache remains a
        non-canonical bootstrap fallback for the aligned path only, gated by
        ``params["warmup_market_type"] == "crypto"`` and 1d legs (its
        pre-backfill purpose, unchanged).

        PER-INSTRUMENT mode applies only when exactly one candle leg is
        eligible: the leg installs whatever complete DB rows exist (even
        short of ``count`` — callbacks already guard on buffer length) and
        records its warm-up high-water so warmed bars stay context-only.

        A warmup error never crashes startup. Requires
        ``buffer_size >= required_candle_history`` so the warmed window is
        not silently truncated below the lookback.
        """
        count = self.required_candle_history()
        if count <= 0:
            return
        try:
            buffer_cap = int(self.params.get("buffer_size", 100))
            if buffer_cap < count:
                logger.warning(
                    f"Strategy {self.name}: buffer_size {buffer_cap} < required warmup {count}; "
                    "skipping warmup (live-only) — raise buffer_size to at least the lookback"
                )
                return
            legs: list[Any] = []
            for topic in self.inputs:
                if not topic.startswith(_MARKET_TOPIC_PREFIX):
                    continue
                parsed = parse_market_topic(topic)
                if (
                    parsed is None
                    or parsed.data_type != MarketDataTypeEnum.CANDLES
                    or not parsed.timeframe
                ):
                    continue
                legs.append(parsed)
            if not legs:
                return
            if self.requires_aligned_warmup() or len(legs) > 1:
                await self._warmup_aligned(legs, count, buffer_cap)
                return
            await self._install_single_leg_warmup(legs[0], count, buffer_cap)
        except Exception as exc:
            logger.warning(
                f"Strategy {self.name}: candle warmup failed ({exc}); "
                "continuing with live-only warmup"
            )

    async def _warmup_aligned(self, legs: list[Any], count: int, buffer_cap: int) -> None:
        """Run the aligned ALL-OR-NOTHING warmup across every candle leg.

        Requires a single shared timeframe across legs (a mixed-timeframe
        leg set has no meaningful cross-leg date alignment; it logs and
        installs nothing). DB-first; the Polygon crypto daily cache stays
        the bootstrap fallback exactly for its original scope — 1d legs
        with ``params["warmup_market_type"] == "crypto"``.

        Args:
            legs: Parsed candle-input topics (one or more).
            count: Required (aligned) warm-up bar count per leg.
            buffer_cap: Maximum buffered bars per instrument.
        """
        timeframes = {parsed.timeframe for parsed in legs}
        if len(timeframes) > 1:
            logger.warning(
                f"Strategy {self.name}: aligned warmup needs one shared timeframe, "
                f"got {sorted(timeframes)}; skipping warmup (live-only)"
            )
            return
        if await self._install_db_warmup(legs, count, buffer_cap):
            return
        if self.params.get("warmup_market_type") == "crypto" and next(iter(timeframes)) == "1d":
            as_of = (datetime.now(UTC) - timedelta(days=1)).date()
            self._install_cache_warmup(legs, count, buffer_cap, as_of)

    async def _install_single_leg_warmup(self, parsed: Any, count: int, buffer_cap: int) -> None:
        """Install the per-instrument warmup for a single candle leg.

        Loads up to ``count`` latest COMPLETE bars from the persisted plane
        under the leg's timeframe and installs whatever exists (short is
        fine — indicators guard on buffer length; more context is strictly
        better than none). Sets the leg's warm-up high-water so warmed bars
        (and live re-publishes of the final warmed window) never reach the
        strategy callback.

        Args:
            parsed: The single parsed candle-input topic.
            count: Maximum warm-up bar count to load.
            buffer_cap: Maximum buffered bars per instrument.
        """
        repo = get_repository(_bootstrap_settings.db_url)
        bars = await self._load_warmup_leg_db(repo, parsed, count)
        if not bars:
            logger.info(
                f"Strategy {self.name}: no persisted {parsed.timeframe} warmup rows for "
                f"{parsed.instrument}; continuing live-only"
            )
            return
        kept = bars[-buffer_cap:]
        self.candle_buffer[parsed.instrument] = kept
        self._warmup_high_water[parsed.instrument] = kept[-1].open_at
        logger.info(
            f"Strategy {self.name}: warmed {len(kept)} {parsed.timeframe} bars for "
            f"{parsed.instrument} from the DB (canonical)"
        )

    async def _install_db_warmup(self, legs: list[Any], count: int, buffer_cap: int) -> bool:
        """Try the canonical DB-first warmup: install aligned buffers from the repo.

        Reads each leg's persisted history (under the leg's own timeframe and
        the venue its live read resolves, so the warmed series is continuous
        with the live synthesized bars). Installs the date-aligned buffers ONLY
        when EVERY leg has at least ``count`` persisted rows. Returns False —
        signalling a Polygon-cache bootstrap fallback — only when the persisted
        plane is SHORT for some leg (e.g. pre-backfill); a genuine misalignment
        of a fully-populated plane still installs nothing (live-only) rather
        than masking it with stale cache.

        Uses the process-wide cached repository (:func:`get_repository`) — the
        same shared engine pool the rest of the process (e.g. signal persistence)
        uses — and does NOT dispose it; the pool is owned by the global lifecycle
        (:func:`dispose_repositories`), so disposing here would close it for all.

        Args:
            legs: Parsed 1d candle-input topics.
            count: Required (aligned) warm-up bar count per leg.
            buffer_cap: Maximum buffered bars per instrument.

        Returns:
            True when the DB held every leg (canonical source used, even if the
            aligned intersection then fell short); False when a leg was short, so
            the caller should fall back to the Polygon cache bootstrap.
        """
        repo = get_repository(_bootstrap_settings.db_url)
        loaded: dict[str, list[CandleData]] = {}
        for parsed in legs:
            bars = await self._load_warmup_leg_db(repo, parsed, count)
            if len(bars) < count:
                return False
            loaded[parsed.instrument] = bars
        self._install_aligned_buffers(loaded, count, buffer_cap, "the DB (canonical)")
        return True

    def _install_cache_warmup(
        self, legs: list[Any], count: int, buffer_cap: int, as_of: date
    ) -> None:
        """Install the Polygon-cache bootstrap warmup (non-canonical fallback).

        Used only when the persisted plane is not yet populated for some leg.
        Loads each leg from the Polygon crypto cache and installs date-aligned
        buffers, or installs nothing (live-only) on any shortfall to keep the
        spread aligned. Logged as a non-canonical bootstrap so an operator can see
        the DB was not the source.

        Args:
            legs: Parsed 1d candle-input topics.
            count: Required (aligned) warm-up bar count per leg.
            buffer_cap: Maximum buffered bars per instrument.
            as_of: Last complete UTC day to load up to (inclusive).
        """
        cache_root = Path(self.params.get("polygon_cache_root", _DEFAULT_POLYGON_CACHE_ROOT))
        loaded: dict[str, list[CandleData]] = {}
        for parsed in legs:
            bars = self._load_warmup_leg(parsed, cache_root, count, as_of)
            if not bars:
                logger.warning(
                    f"Strategy {self.name}: no cached daily warmup for {parsed.instrument}; "
                    "skipping warmup for ALL legs (live-only) to keep the spread aligned"
                )
                return
            loaded[parsed.instrument] = bars
        self._install_aligned_buffers(
            loaded, count, buffer_cap, "the Polygon cache (non-canonical bootstrap)"
        )

    def _install_aligned_buffers(
        self,
        loaded: dict[str, list[CandleData]],
        count: int,
        buffer_cap: int,
        source_label: str,
    ) -> None:
        """Install date-aligned 1d buffers from pre-loaded legs, or install nothing.

        Shared by the DB-first and Polygon-cache warmup paths. Installs buffers
        ONLY if all legs share at least ``count`` common UTC days, else installs
        nothing (live-only) to keep a multi-leg spread date-aligned.

        Args:
            loaded: ``{instrument: ascending 1d bars}`` per leg (each >= count).
            count: Required (aligned) warm-up bar count.
            buffer_cap: Maximum buffered bars per instrument.
            source_label: Human-readable source for the warm log.
        """
        open_at_sets = [{bar.open_at for bar in bars} for bars in loaded.values()]
        common = set.intersection(*open_at_sets)
        if len(common) < count:
            logger.warning(
                f"Strategy {self.name}: only {len(common)} aligned warmup windows across "
                f"{len(loaded)} leg(s) (need {count}); skipping warmup (live-only)"
            )
            return
        keep = set(sorted(common)[-buffer_cap:])
        high_water = max(keep)
        for instrument, bars in loaded.items():
            self.candle_buffer[instrument] = [bar for bar in bars if bar.open_at in keep]
            self._warmup_high_water[instrument] = high_water
        self._warmup_through_open_at = high_water
        logger.info(
            f"Strategy {self.name}: warmed {len(keep)} aligned bars for "
            f"{sorted(loaded)} from {source_label}"
        )

    async def _load_warmup_leg_db(
        self, repo: Repository, parsed: Any, count: int
    ) -> list[CandleData]:
        """Load one leg's warm-up candles from the persisted plane.

        Reads under the leg's own timeframe and the venue its live read
        resolves (PAPER legs use their ``source_exchange``), so the warmed bars
        match the live synthesized plane. ``complete=True`` restricts the read
        to final bars, so the latest-``count`` contract stays exact even on
        deployments persisting provisional intermediate rows. The read names no
        point in time, because PostgreSQL would then read every timeframe.

        Args:
            repo: Repository handle.
            parsed: Parsed candle-input topic.
            count: Number of bars to load.

        Returns:
            Ascending warm-up candles (empty/short when the persisted plane lacks
            ``count`` complete rows for the leg).
        """
        instrument = parsed.instrument
        if parsed.exchange == ExchangeEnum.PAPER and parsed.source_exchange:
            exchange = parsed.source_exchange
        else:
            exchange = parsed.exchange
        rows = await repo.get_candles(
            instrument=instrument,
            timeframe=parsed.timeframe,
            start=None,
            end=None,
            exchange=exchange,
            as_of=None,
            limit=count,
            order="desc",
            complete=True,
        )
        return [
            _db_row_to_warmup_candle(
                row,
                instrument=instrument,
                exchange=str(exchange),
                timeframe=parsed.timeframe,
                sequence_id=index,
            )
            for index, row in enumerate(reversed(rows))
        ]

    def _load_warmup_leg(
        self, parsed: Any, cache_root: Path, count: int, as_of: date
    ) -> list[CandleData]:
        """Load one leg's warm-up candles from the Polygon crypto cache.

        Args:
            parsed: Parsed 1d candle-input topic.
            cache_root: Polygon cache root path.
            count: Number of daily bars to load.
            as_of: Last complete UTC day to load up to (inclusive).

        Returns:
            Ascending warm-up candles (empty when the symbol is not a crypto pair
            or the cache has no matching rows).
        """
        instrument = parsed.instrument
        if parsed.exchange == ExchangeEnum.PAPER and parsed.source_exchange:
            exchange = parsed.source_exchange
        else:
            exchange = parsed.exchange
        ticker = _native_to_polygon_crypto_ticker(instrument)
        if ticker is None:
            return []
        rows = load_recent_grouped_daily(cache_root, ticker, count, as_of)
        return [
            _grouped_row_to_warmup_candle(
                row, instrument=instrument, exchange=str(exchange), sequence_id=index
            )
            for index, row in enumerate(rows)
        ]

    async def _dispatch_market_data(
        self, topic: str, instrument: str, payload: str
    ) -> list[StrategySignal]:
        """Dispatch market data to appropriate handler.

        Args:
            topic: The ZMQ topic string.
            instrument: The instrument symbol.
            payload: The JSON payload string.

        Returns:
            The validated signal group from the matching handler (empty
            when no handler matched or the handler produced no signal).
        """
        if ".candles." in topic:
            if self._missing_candles is not None:
                return await self._handle_candle_data(instrument, payload, topic=topic)
            return await self._handle_candle_data(instrument, payload)
        if ".ticks" in topic:
            tick = TickData.from_json(payload)
            set_frame_provenance(tick.origin, tick.replay_window_start, tick.replay_window_end)
            self._last_data_ts = tick.timestamp.timestamp()
            return self._normalize_signal_group(await self.on_tick(instrument, tick))
        if ".trades" in topic:
            trade = TradeData.from_json(payload)
            set_frame_provenance(trade.origin, trade.replay_window_start, trade.replay_window_end)
            self._last_data_ts = (trade.executed_at or trade.timestamp).timestamp()
            return self._normalize_signal_group(await self.on_trade(instrument, trade))
        logger.warning(f"Strategy {self.name}: Unknown market data topic type: {topic}")
        return []

    def _execution_mode(self) -> ExecutionMode:
        """Return the execution mode implied by the strategy exchange.

        Returns:
            ``"paper"`` for the paper exchange, otherwise ``"live"``. The
            value mirrors the engine ``mode`` that the coordinator stamps on
            each paired-execution leg, so the canonical ``group_key`` computed
            here matches the leg-set the arming barrier validates.
        """
        if self.exchange == ExchangeEnum.PAPER:
            return ExecutionModeEnum.PAPER
        return ExecutionModeEnum.LIVE

    def _resolve_paired_execution_policy(self) -> PairedExecutionPolicy:
        """Return the declared paired-execution policy, failing closed.

        Returns:
            The strategy's declared :attr:`PAIRED_EXECUTION_POLICY`.

        Raises:
            ValueError: If the strategy emits a multi-leg group without
                declaring a policy, so an undeclared group can never arm.
        """
        policy = self.PAIRED_EXECUTION_POLICY
        if policy is None:
            raise ValueError(
                f"Strategy {self.name}: emitting a multi-leg signal group requires "
                f"PAIRED_EXECUTION_POLICY to be declared on the strategy class"
            )
        return policy

    def emit_flat(
        self,
        instrument: str,
        reason: str,
        price: float,
        timestamp: datetime | None = None,
        *,
        max_close_base_qty: Decimal | None = None,
    ) -> StrategySignal:
        """Build a flat (``strength=0.0``) target signal for an instrument.

        P6 signal-safety: an EXIT is ALWAYS expressed as a flat absolute
        target, NEVER as an opposite-side ``strength>0`` signal. The
        coordinator maps ``strength=0.0`` to a target of flat (a
        reduce-only close on both sides), so a dropped entry (engine flat)
        followed by a flat exit is a delta no-op — no reversal. Opposite-
        side ``strength>0`` would instead be an absolute REVERSED target
        and open a naked reversed position from flat.

        This is a signal BUILDER, not a publisher: callback strategies
        RETURN it through ``on_candle`` so normalization, group
        validation, and paired emission stay intact; a direct publisher
        calls ``await emit_signal(emit_flat(...))``. ``side`` is fixed to
        ``buy`` for a canonical envelope — it is irrelevant at
        ``strength=0.0``.

        Args:
            instrument: The instrument to flatten.
            reason: Human-readable reason for the flat target.
            price: Current price stamped on the signal.
            timestamp: Optional signal timestamp (defaults applied at emit).
            max_close_base_qty: Exact maximum base quantity for a live long close.
                Paper accepts and ignores it.

        Returns:
            A :class:`StrategySignal` with ``strength=0.0``.
        """
        return StrategySignal(
            instrument=instrument,
            side=TradeSideEnum.BUY,
            strength=0.0,
            reason=reason,
            price=price,
            timestamp=timestamp,
            max_close_base_qty=max_close_base_qty,
        )

    async def _emit_signal_group(
        self, signals: list[StrategySignal], *, is_reassertion: bool = False
    ) -> None:
        """Emit a validated signal group, stamping the paired-group descriptor.

        A single-leg group is emitted unchanged (no paired-group descriptor).
        A multi-leg group is assigned ONE ``paired_group_id`` (UUID7) and one
        canonical ``paired_group_key`` (sorted ``{exchange}:{instrument}:{mode}``
        tokens) shared verbatim across every leg, with the per-leg index in
        strategy-declared order, so the paired-execution arming barrier can
        coordinate the legs across coordinators. The group id is generated
        exactly once per group so the legs share a group identity.

        Args:
            signals: The validated signal group in strategy-declared order
                (empty when the callback produced no signal).
            is_reassertion: When True, this is a P6 re-assertion of an
                existing standing target — the standing-target map is NOT
                updated (the stored target stays the original decision, so
                repeated re-asserts never drift its price or stack its
                reason).
        """
        if not signals:
            return
        if not is_reassertion:
            for signal in signals:
                self._target[signal.instrument] = signal
        if len(signals) == 1:
            await self.emit_signal(signals[0])
            return
        group_id = str(uuid7())
        policy = self._resolve_paired_execution_policy()
        mode = self._execution_mode()
        group_key = compute_paired_group_key(
            [(self.exchange, signal.instrument, mode) for signal in signals]
        )
        size = len(signals)
        for index, signal in enumerate(signals):
            await self.emit_signal(
                signal,
                paired_group_id=group_id,
                paired_group_size=size,
                paired_group_index=index,
                paired_group_policy=policy,
                paired_group_key=group_key,
            )

    async def emit_signal(
        self,
        signal: StrategySignal,
        *,
        outcome: AiReviewDecisionOutcome | None = None,
        paired_group_id: str | None = None,
        paired_group_size: int | None = None,
        paired_group_index: int | None = None,
        paired_group_policy: PairedExecutionPolicy | None = None,
        paired_group_key: str | None = None,
    ) -> None:
        """Emit a trading signal to the output topic.

        A live target other than flat is stored before it is published, because
        the stored row is the proof that a fill belongs to this strategy. A flat
        target goes out first, so that a failed or hung write never blocks an exit.
        A write that runs out of time counts as failed, so the bus loop goes on.

        Args:
            signal: The signal to emit.
            outcome: Optional :class:`AiReviewDecisionOutcome` from a
                successful ``create_ai_review_and_await`` call. When
                set, the AI review attribution
                (``review_public_id`` + ``dispatch_version``) is
                stamped onto the published :class:`SignalData` so the
                trader-coordinator's attribution-aware caps gate can
                run for the strategy emit. The ``dispatch_version`` is
                transport-only end-to-end. Default ``None`` keeps
                non-AI strategy emits byte-identical for downstream
                consumers.
            paired_group_id: Shared group identity for a multi-leg
                emission, or ``None`` for a standalone signal. When set,
                the remaining ``paired_group_*`` arguments must all be set
                too (enforced by the :class:`SignalData` validator) and are
                stamped onto the envelope and the persisted signal so the
                paired-execution arming barrier can coordinate the legs.
            paired_group_size: Total leg count of the group.
            paired_group_index: This leg's index in strategy-declared
                order, ``0 <= index < paired_group_size``.
            paired_group_policy: The group's coordination policy.
            paired_group_key: Canonical sorted ``{exchange}:{instrument}:{mode}``
                leg-set key, identical across all legs of the group.

        Raises:
            ValueError: If signal instrument is not in configured outputs.
            RuntimeError: If a live target other than flat was not stored in time.
        """
        if signal.timestamp is None:
            ts = self._last_data_ts or time.time()
            signal.timestamp = datetime.fromtimestamp(ts, tz=UTC)
        topic = self._signal_topic_for(signal.instrument)
        if topic not in self.output_topics:
            raise ValueError(
                f"Strategy {self.name}: Signal for instrument '{signal.instrument}' not allowed. "
                f"Instrument not in configured outputs: {self.outputs}. "
                f"Generated topic: {topic}"
            )
        if not self.msg_publisher:
            await self._setup_publisher()
        tracker = self.msg_publisher.tracker if self.msg_publisher else self._tracker
        now = signal.timestamp or datetime.now(UTC)
        frame_origin, frame_window_start, frame_window_end = get_frame_provenance()
        signal_envelope = SignalData(
            public_id=str(uuid7()),
            timestamp=now,
            session_id=tracker.session_id,
            sequence_id=tracker.next_sequence(topic),
            instrument=signal.instrument,
            side=signal.side,
            strength=signal.strength,
            max_close_base_qty=signal.max_close_base_qty,
            reason=signal.reason,
            price=signal.price,
            exchange=self.exchange,
            strategy_name=self.name,
            fired_at=now,
            wallet_public_id=self.config.wallet_public_id,
            operator_public_id=self.config.operator_public_id or None,
            ai_review_public_id=outcome.review_public_id if outcome is not None else None,
            ai_review_dispatch_version=(outcome.dispatch_version if outcome is not None else None),
            paired_group_id=paired_group_id,
            paired_group_size=paired_group_size,
            paired_group_index=paired_group_index,
            paired_group_policy=paired_group_policy,
            paired_group_key=paired_group_key,
            origin=frame_origin,
            replay_window_start=frame_window_start,
            replay_window_end=frame_window_end,
        )

        needs_proof = self.exchange != ExchangeEnum.PAPER and signal.strength > 0
        signal_id = signal_envelope.public_id
        if needs_proof and await self._store_signal(signal, signal_envelope) != signal_id:
            raise RuntimeError(
                f"Strategy {self.name}: live signal {signal_id} was not stored, "
                f"so it is not published"
            )
        if self.msg_publisher is not None:
            await self.msg_publisher.send(topic, signal_envelope)
        if not needs_proof:
            await self._store_signal(signal, signal_envelope)
        logger.debug(
            f"Strategy {self.name}: Signal {signal.side.upper()} {signal.instrument} "
            f"(strength={signal.strength:.2f}, price={signal.price:.2f}) -> {topic}"
        )

    async def _store_signal(self, signal: StrategySignal, envelope: SignalData) -> str:
        """Persist a signal under the identity of its envelope, within a time limit.

        Args:
            signal: The signal to store.
            envelope: The envelope that carries its identity and provenance.

        Returns:
            The stored public ID, or an empty string when the write failed or
            ran out of time.
        """
        write = signal_service.store_signal(
            signal,
            exchange=self.exchange,
            strategy_name=self.name,
            price=signal.price,
            session_id=envelope.session_id,
            sequence_id=envelope.sequence_id,
            public_id=envelope.public_id,
            timestamp=envelope.timestamp,
            tracker=self._tracker,
            wallet_public_id=self.config.wallet_public_id or None,
            operator_public_id=self.config.operator_public_id or None,
            paired_group_id=envelope.paired_group_id,
        )
        return await self._signal_writes.run(write, envelope.public_id)

    async def _heartbeat_loop(self) -> None:
        """Background loop for emitting strategy heartbeats."""
        await self._health_monitor.heartbeat_loop()


class CompositeStrategy(BaseStrategy):
    """Strategy that combines multiple sub-strategies.

    Allows hierarchical strategy composition where sub-strategy
    outputs can be used as inputs to the composite.

    Attributes:
        sub_strategies: List of child strategies.
    """

    def __init__(self, config: StrategyConfig, sub_strategies: list[BaseStrategy] | None = None):
        """Initialize composite strategy.

        Args:
            config: Strategy configuration.
            sub_strategies: Optional list of child strategies.
        """
        super().__init__(config)
        self.sub_strategies = sub_strategies or []

    async def add_sub_strategy(self, strategy: BaseStrategy) -> None:
        """Add a sub-strategy to the composite.

        Args:
            strategy: The strategy to add.

        Raises:
            ValueError: If sub-strategy outputs don't match composite inputs.
        """
        if not any(topic in self.inputs for topic in strategy.output_topics):
            raise ValueError(
                f"None of sub-strategy output topics {strategy.output_topics} found in composite inputs {self.inputs}"
            )
        self.sub_strategies.append(strategy)
        await asyncio.sleep(0)

    async def reset(self) -> None:
        """Reset composite and all sub-strategies for replay."""
        for sub_strategy in self.sub_strategies:
            await sub_strategy.reset()
        logger.info(f"CompositeStrategy {self.name} and all sub-strategies reset for replay")
