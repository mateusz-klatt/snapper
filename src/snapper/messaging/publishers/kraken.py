"""Kraken exchange market data publisher.

This module provides a market data feed publisher for the Kraken exchange.
It streams real-time ticks, trades, and candles via Kraken's WebSocket API
and publishes normalized data to the ZMQ messaging bus.

The publisher handles Kraken-specific symbol conversion and respects the
exchange's WebSocket connection limit of 20 symbols per connection.

Classes
-------
KrakenMarketDataPublisher
    RegisterableProcess for Kraken market data streaming.

Configuration
-------------
Symbols are configured via settings.instruments["kraken"].
The publisher uses public (anonymous) WebSocket connections.

Example:
-------
Register and run via process manager::

    # Configured automatically via @register_process decorator
    # or manually:
    publisher = KrakenMarketDataPublisher(symbols=["BTC-USD", "ETH-USD"])
    await publisher.start()
"""

import asyncio
import math
import time
from collections import deque
from collections.abc import AsyncIterator
from collections.abc import Awaitable
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from functools import partial
from itertools import islice
from time import monotonic
from typing import Any
from typing import Final
from typing import cast

from loguru import logger
from sqlalchemy.exc import DBAPIError

from snapper.application.process_manager.process_parameters import PublisherSymbolsParameters
from snapper.application.process_manager.registry import register_process
from snapper.application.process_manager.run_recorder import list_running_strategy_inputs
from snapper.config.settings import AppSettings
from snapper.core.candle_identity import deterministic_candle_public_id
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.types import ExchangeEnum
from snapper.core.types import MarketDataExchange
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRestartPolicyEnum
from snapper.core.types import ProcessRoleEnum
from snapper.data.repository_types import CandleRow
from snapper.data.repository_types import CandleUpsertRow
from snapper.data.repository_types import RepairSourceVersion
from snapper.data.repository_types import ShadowCandleUpsertRow
from snapper.data.valuation_symbols import list_valuation_symbols
from snapper.infrastructure.exchanges.contracts import CandleUpdate
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.kraken_sdk_patches import _RECONNECT_LIMIT
from snapper.infrastructure.exchanges.kraken_sdk_patches import _RECONNECT_WINDOW_S
from snapper.infrastructure.exchanges.kraken_sdk_patches import (
    apply_kraken_already_subscribed_filter,
)
from snapper.infrastructure.exchanges.kraken_sdk_patches import apply_kraken_resubscribe_pacing
from snapper.infrastructure.exchanges.kraken_sdk_patches import apply_kraken_retry_after_honoring
from snapper.infrastructure.exchanges.trade_candle_stream import TradeCandleBreak
from snapper.infrastructure.exchanges.trade_candle_stream import TradeCandleItem
from snapper.infrastructure.network.egress_context import _CURRENT_PUBLISHER
from snapper.infrastructure.network.egress_pool import get_egress_pool
from snapper.infrastructure.network.egress_pool import public_egress_pool
from snapper.infrastructure.symbols.functions import get_available_kraken_symbols
from snapper.infrastructure.symbols.functions import has_kraken_candle_history_identity
from snapper.infrastructure.symbols.functions import kraken_websocket_to_native
from snapper.infrastructure.symbols.functions import native_to_kraken_websocket
from snapper.messaging.publishers.base import _WRITER_RECONNECT_INITIAL_BACKOFF_S
from snapper.messaging.publishers.base import MarketDataPublisherService
from snapper.messaging.publishers.base import VenueFeedHealth
from snapper.messaging.publishers.base import _CandleRepairKey
from snapper.messaging.publishers.base import _commit_historical_rows
from snapper.messaging.publishers.base import _database_sqlstate
from snapper.messaging.publishers.candle_aggregator import SUPPORTED_SYNTHESIS_TIMEFRAMES
from snapper.messaging.publishers.candle_aggregator import CandleAggregator
from snapper.messaging.publishers.kraken_candle_catchup import CatchupCallbacks
from snapper.messaging.publishers.kraken_candle_catchup import CatchupDeferredError
from snapper.messaging.publishers.kraken_candle_catchup import CatchupPolicy
from snapper.messaging.publishers.kraken_candle_catchup import CatchupRepairWindow
from snapper.messaging.publishers.kraken_candle_catchup import KrakenCandleCatchup
from snapper.messaging.publishers.kraken_candle_catchup import complete_repair_windows
from snapper.messaging.publishers.kraken_candle_catchup import repair_read_start
from snapper.messaging.publishers.minute_completion import MINUTE_SWEEP_MARGIN_S
from snapper.messaging.publishers.minute_completion import confirmed_trade_symbols
from snapper.messaging.publishers.minute_completion import live_from_minute
from snapper.messaging.publishers.native_candle_finalizer import window_seconds
from snapper.messaging.topics.builders import parse_market_topic

apply_kraken_retry_after_honoring()
apply_kraken_already_subscribed_filter()
apply_kraken_resubscribe_pacing()
"""Install kraken-sdk patches at module import.

Idempotent — calling multiple times is a no-op. Importing this module from
the process_manager startup path is the documented installation point for
the kraken-sdk patches.

* :func:`apply_kraken_retry_after_honoring` — 429 Retry-After honoring +
  reconnect watchdog.
* :func:`apply_kraken_already_subscribed_filter` — downgrades benign
  ``Already subscribed`` race-condition warnings from the SDK to DEBUG
  so real subscription failures stay visible.
* :func:`apply_kraken_resubscribe_pacing` — paces the SDK's post-reconnect
  per-symbol subscription replay so a large universe does not burst past
  Kraken's subscribe message-rate limit and dark the stream on reconnect.
"""

_FORCE_WS_RESTART_BACKOFF_S: Final[float] = 5.0
_CATCHUP_REPAIR_SOURCE_ROW_LIMIT: Final[int] = 2880
"""Bound a 120-minute reconciliation expanded to complete enclosing UTC days."""
_STRATEGY_SYMBOL_REFRESH_S: Final = 60.0
_STRATEGY_SYMBOL_FAILURE_RETRY_S: Final = 10.0
_STRATEGY_SYMBOL_READ_TIMEOUT_S: Final = 5.0
_STRATEGY_CATCHUP_PREFIX_LIMIT: Final = 5
_DERIVED_VALUATION_SYMBOL_LIMIT: Final = 8
"""Most pairs added to the fixed priority list for what the wallets hold.

With the twelve fixed pairs and two priority slots per one-minute pass, a full
rotation takes ten minutes, inside the fifteen minutes that P&L repairs itself.
"""
_LIVENESS_RECOVERY_THRESHOLD_S: Final[int] = 60
"""Message-silence threshold (seconds) before Spot liveness recovery fires.

Lowered from the 300 s base default: the wildcard ticker covers the whole
~1900-symbol Spot universe, so ``_last_message_at`` only goes stale when the
feed is genuinely dark (some symbol ticks every few seconds otherwise), and a
multi-minute outage is detected and recovered in ~1 minute rather than five."""
"""Sleep between disconnect and reconnect during in-process WS restart."""

_PRODUCER_STALL_S: Final[float] = 10.0
"""Age of the trade-built producer's last tick beyond which a live producer is stalled.

The producer ticks once a second, so ten seconds without a completed tick
while its task is alive means it is blocked, and no completion mark moves."""

_PRODUCER_STALL_WARN_INTERVAL_S: Final[float] = 60.0
"""Shortest interval between two warnings about a stalled trade-built producer."""

_NATIVE_CANDLE_LIVENESS_THRESHOLD_S: Final[int] = 300
"""Native-candle silence threshold (seconds) before Spot candle recovery fires.

Spot receives 1m on a dedicated native ``ohlc:1m`` channel that can stall
silently while ticks and trades keep the shared message watchdog satisfied (the
2026-06-18 incident: trades alive ~21h, candles dark, no error). Across the
~1900-symbol Spot universe a liquid pair prints a 1m candle every minute, so
venue-wide candle silence past 300 s (>> the ~60 s cadence, <<< the 21 h outage)
is an unambiguous channel stall and triggers the WS-restart recovery that
re-subscribes the dead channel."""

IDENTITY_SNAPSHOT_TTL_S: Final[float] = 2.0
"""Monotonic seconds a window identity snapshot may answer live resolutions.

One fenced read per timeframe and opening replaces one fenced lookup per
candle key, which cost the consumer 8 to 15 seconds of every minute on
production on 2026-11-11 (5.5 to 9 ms per key across five statements). The
bound counts from the end of the read, so a read that is slow because the
database is busy still answers the keys waiting for it. Counted from its
start, a read of more than two seconds answered nothing and every key repeated
it, which cut the consumer from hundreds of candles a second to less than one
(snapper #771). The concession is the read's own duration plus up to two
seconds of observation staleness, including bypassing a reconciliation wait
that another process starts in between. It costs no identity: a key the read
found absent gets its deterministic id, which is the id every other writer
gives it. A burst of keys at one opening usually fits one lifetime, and a
longer burst reads again once per occupied lifetime."""

_IDENTITY_SAMPLE_SIZE: Final[int] = 5
"""Snapshot reservations kept on the heartbeat for the published-equals-stored check."""

_IDENTITY_PRUNE_INTERVAL_S: Final[float] = 1.0
"""Monotonic seconds between two cleanups of the identity snapshot state.

The cleanup runs at the gated entry of every persisted resolution, at most this
often, whether window snapshots are switched on and whether the resolution
then succeeds, so expired snapshots, failure records and stale unacknowledged
entries stay bounded."""

_UNACKNOWLEDGED_IDENTITY_MAX_AGE_S: Final[float] = 1800.0
"""Monotonic seconds a resolution record keeps its key out of window snapshots.

A key this process resolved for persistence is excluded from every window
snapshot until its writer acknowledges a commit for it, because that first
write can land while a snapshot read runs. A row that never commits, such as
one evicted from a full writer queue or never queued, would otherwise keep its
record for good, so the record is dropped after this bound. The bound limits
memory; it is not a proof that the write will not commit. A row still on the
writer queue stays excluded through the writer's own tracked rows, which never
age out."""


@dataclass(slots=True)
class _IdentitySnapshot:
    """One fenced read of every known instrument's identity at a timeframe and opening.

    Attributes:
        read_at: ``monotonic()`` reading taken when the read returned.
        covered: Instruments the read included.
        excluded: Instruments whose key was pending in this process when the
            read began; their own writer's commit could land during the read.
        identities: Stored identities found by the read, plus identities this
            process reserved from the snapshot afterwards.
    """

    read_at: float
    covered: frozenset[str]
    excluded: frozenset[str]
    identities: dict[str, str]


@dataclass(frozen=True)
class _KrakenStrategySymbols:
    """Native Kraken symbols covered by exact subscriptions or topic prefixes."""

    symbols: frozenset[str] = frozenset()
    prefixes: tuple[str, ...] = ()

    def __contains__(self, symbol: object) -> bool:
        """Match a native symbol on the live and Kraken-sourced paper topic namespaces."""
        if not isinstance(symbol, str):
            return False
        return symbol in self.symbols or (
            bool(self.prefixes)
            and (
                f"market.kraken.{symbol}.candles.".startswith(self.prefixes)
                or f"market.paper.kraken.{symbol}.candles.".startswith(self.prefixes)
            )
        )


@register_process(
    "kraken_feed_publisher",
    description="Kraken market data feed publisher",
    priority=20,
    role=ProcessRoleEnum.CORE,
    restart_policy=ProcessRestartPolicyEnum.ALWAYS,
    tags=("market-data", "publisher", "kraken"),
    parameters_model=PublisherSymbolsParameters,
    enabled=True,
    mode=ProcessModeEnum.THREAD,
)
class KrakenMarketDataPublisher(MarketDataPublisherService[KrakenExchangeClient]):
    """Kraken exchange market data publisher.

    Streams real-time market data from Kraken's WebSocket API and publishes
    normalized messages to ZMQ. Handles symbol conversion between native
    format (BTC-USD) and Kraken WebSocket format (XBT/USD).

    Respects Kraken's limit of 20 symbols per WebSocket connection.

    Topics Published:
        - market.kraken.{instrument}.ticks
        - market.kraken.{instrument}.trades
        - market.kraken.{instrument}.candles.{timeframe}
        - system.heartbeats.feed.kraken

    Attributes:
        Inherits all attributes from MarketDataPublisherService.

    Example:
        ::

            publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
            await publisher.start()  # Streams until stopped
    """

    @staticmethod
    def get_default_parameters(settings: AppSettings) -> dict[str, Any]:
        """Get default parameters from settings.

        Args:
            settings: Application settings with instruments config.

        Returns:
            Dictionary with symbols list for Kraken.
        """
        instruments = settings.instruments
        kraken_symbols = instruments.get(ExchangeEnum.KRAKEN, [])
        return {
            "symbols": kraken_symbols,
        }

    def _create_exchange_client(self) -> KrakenExchangeClient:
        """Create anonymous Kraken WebSocket client wired to DB-backed settings.

        The trade-built candle aggregator reads
        ``trade_built_finalize_grace_seconds`` from ``settings`` on every tick.
        The client's own ``__init__`` seeds a bootstrap ``get_settings()`` that
        carries no ``SettingsService``, so that DB-backed read raises
        ``RuntimeError`` and — because the aggregator runs as an unsupervised
        ``create_task`` — silently kills the task, stalling Spot candle
        production while trades keep flowing. Injecting the publisher's
        DB-backed settings keeps the live grace readable so trade-built candles
        are emitted.

        Returns:
            Configured KrakenExchangeClient for public data, wired to the
            publisher's DB-backed settings.
        """
        client = KrakenExchangeClient()
        client.settings = self.settings
        return client

    def _get_exchange_name(self) -> MarketDataExchange:
        """Get exchange identifier.

        Returns:
            "kraken" exchange name.
        """
        return ExchangeEnum.KRAKEN

    def _native_candle_timeframes(self) -> frozenset[str]:
        """Kraken spot's WebSocket OHLC channel serves every supported timeframe.

        Spot is the one venue with native higher-TF OHLC; the synthesize-from-1m
        layer rolls those up from 1m instead, so this set drives the one-time
        warning that synthesis REPLACES the native feed (a documented fidelity
        tradeoff — the user's synthesize-everything decision).

        Returns:
            ``{"1m"}`` plus all synthesizable higher timeframes in native
            mode; empty in trade-built mode because no venue OHLC channel is
            the live 1m source.
        """
        if self.settings.spot_candle_source == "trade_built":
            return frozenset()
        return frozenset({"1m"}) | SUPPORTED_SYNTHESIS_TIMEFRAMES

    def _candle_stream_timeframes(self) -> frozenset[str]:
        """Return timeframes consumed by the live Spot candle loop.

        Returns:
            ``{"1m"}`` in trade-built mode, otherwise the native OHLC set.
        """
        if self.settings.spot_candle_source == "trade_built":
            return frozenset({"1m"})
        return super()._candle_stream_timeframes()

    def _subscribe_candle_stream(
        self, symbols: list[str], timeframe: str
    ) -> AsyncIterator[TradeCandleItem]:
        """Subscribe to the selected live Spot candle source.

        Args:
            symbols: Native Spot symbols to subscribe.
            timeframe: Candle timeframe requested by the base candle loop.

        Returns:
            Native OHLC candles by default, or trade-built 1m candles with their
            completion marks and breaks when the operator explicitly selects
            ``spot_candle_source=trade_built``.
        """
        if self.settings.spot_candle_source == "trade_built":
            return self._subscribe_trade_built_live_candles(symbols)
        return super()._subscribe_candle_stream(symbols, timeframe)

    async def _subscribe_trade_built_live_candles(
        self, symbols: list[str]
    ) -> AsyncIterator[TradeCandleItem]:
        """Subscribe to calculated Spot candles and mark candle liveness at receipt.

        Args:
            symbols: Native Spot symbols to subscribe.

        The client's own resets are handled synchronously by the discard path,
        so no wall-clock sweep or flush can emit from state the reset made stale
        while its break would still be waiting in the stream.

        Yields:
            Trade-built 1m candle updates, completion marks and breaks from the
            exchange client, in queue order. Only a bar marks candle liveness.
        """
        client = cast(KrakenExchangeClient, self._exchange_client)
        client.set_trade_candle_reset_listener(self._handle_trade_candle_break)
        async for item in client.subscribe_trade_built_stream(symbols):
            if isinstance(item, CandleUpdate):
                self._mark_candle_liveness_progress()
            yield item

    def _candle_source_for(self, timeframe: str) -> str:
        """Return the provenance tag for Spot live 1m candle rows.

        Args:
            timeframe: Candle timeframe requested by the base candle loop.

        Returns:
            ``"calculated"`` in trade-built mode, otherwise ``"native"``.
        """
        if self.settings.spot_candle_source == "trade_built":
            return "calculated"
        return super()._candle_source_for(timeframe)

    def _supports_forward_fill(self) -> bool:
        """Kraken spot is a continuous 24/7 crypto feed — forward-fill is sound.

        Returns:
            ``True``.
        """
        return True

    def _supports_minute_completion(self) -> bool:
        """Spot may assert a tradeless minute only when its 1m source is trades.

        Kraken spot is a continuous 24/7 crypto venue, so "no bar" can never
        mean "no session" here — it means no fill. That makes a flat bar for an
        observed tradeless minute a true statement, but only in ``trade_built``
        mode: with the native ``ohlc:1m`` channel selected the venue owns the
        1m plane and the sweep's settle arithmetic (built around the trade-built
        finalize grace) does not describe when a bar can still arrive.

        Returns:
            ``True`` in trade-built mode, otherwise ``False``.
        """
        return self.settings.spot_candle_source == "trade_built"

    def _minute_sweep_settle_seconds(self) -> float:
        """Return the settle slack before a Spot minute may be swept.

        The client's trade-built builder holds a bucket until
        ``trade_built_finalize_grace_seconds`` past the minute close and pops it
        on a 1 Hz loop, so a real bar for minute ``M`` lands around
        ``M_end + grace + 1``. Sweeping before that would race a genuine bar.

        Returns:
            The live finalize grace plus the shared scheduling margin.
        """
        return float(self.settings.trade_built_finalize_grace_seconds) + MINUTE_SWEEP_MARGIN_S

    def _configure_candle_grid(self, aggregator: CandleAggregator) -> None:
        """Require a full minute grid for higher-timeframe bars built from Spot trades.

        In ``trade_built`` mode the minute-completion emitter states every
        tradeless minute of a live trade stream, so a window that misses a
        minute was not observed whole. Futures keeps the trust-on-open rule:
        it has no history repair for a window this would withhold.

        Args:
            aggregator: The freshly built aggregator.
        """
        if self.settings.spot_candle_source != "trade_built":
            return
        aggregator.require_full_grid(self._trade_minute_is_live, self._minute_grid_active)

    def _minute_grid_active(self) -> bool:
        """Return whether flat minute bars are actually being produced right now.

        The emitter is created at startup only when minute completion is on, so
        switching the setting on later must not turn on a grid that no flat bar
        could ever fill.

        Returns:
            Whether minute completion is on and its emitter exists.
        """
        return self._minute_emitter is not None and self._minute_completion_active()

    def _trade_minute_is_live(self, symbol: str, minute_ts: int) -> bool:
        """Return whether a symbol's trade stream was live for a whole minute.

        Args:
            symbol: Native Spot symbol.
            minute_ts: UNIX start of the minute.

        Returns:
            True when the stream's current live stretch began before the minute.
        """
        client = self._exchange_client
        if client is None:
            return False
        try:
            wire = native_to_kraken_websocket(symbol)
        except ValueError:
            return False
        since = client.trade_live_since(wire)
        return since is not None and minute_ts >= live_from_minute(since)

    def _confirmed_trade_roster(self) -> dict[str, int]:
        """Return Spot symbols whose ``trade`` subscription is confirmed now.

        Read from the exchange client's subscription-health tracker rather than
        from the symbol mapper: the mapper would name pairs this connection
        never subscribed, and a flat bar for one of those would assert silence
        on a channel nobody was listening to.

        Returns:
            Live native Spot symbols mapped to the first whole minute their
            current live stretch covers; empty before the client exists.
        """
        client = self._exchange_client
        if client is None:
            return {}
        return confirmed_trade_symbols(
            client.subscription_health_snapshot(), kraken_websocket_to_native
        )

    def _candle_liveness_threshold_s(self) -> int:
        """Enable the candle liveness guard for Spot's live 1m stream.

        Spot is the one venue whose 1m bars arrive on a dedicated native
        WebSocket channel by default. When the live source is trade-built,
        candles are derived from the public trade feed instead of a separate
        OHLC channel, so the candle-only watchdog is disabled and the existing
        message/trade-subscription health paths own recovery.

        Returns:
            Native OHLC silence threshold in native mode, otherwise ``0``.
        """
        if self.settings.spot_candle_source == "trade_built":
            return 0
        return _NATIVE_CANDLE_LIVENESS_THRESHOLD_S

    def _validate_symbols(self, symbols: list[str]) -> list[str]:
        """Validate and filter symbols for Kraken.

        Converts symbols to Kraken WebSocket format to validate them.
        Invalid symbols are logged and skipped. The wildcard ``["*"]``
        passes through untouched — Kraken's WebSocket accepts ``"*"``
        as a subscribe-all sentinel (already used by
        :class:`KrakenSnapshotUpdaterService`) so the publisher
        forwards it verbatim and bypasses both per-symbol mapping and
        the 20-symbol-per-connection limit.

        Args:
            symbols: Input symbols in native format, or ``["*"]``.

        Returns:
            Valid symbols that can be streamed from Kraken, or
            ``["*"]`` when the caller requested subscribe-all.
        """
        if symbols == ["*"]:
            return ["*"]
        native_symbols: list[str] = []
        seen_symbols: set[str] = set()
        for symbol in symbols:
            try:
                native_to_kraken_websocket(symbol)
            except ValueError:
                logger.warning(
                    f"KrakenMarketDataPublisher: Skipping unknown native symbol {symbol}"
                )
                continue
            if symbol in seen_symbols:
                continue
            seen_symbols.add(symbol)
            native_symbols.append(symbol)
        return native_symbols

    def _get_max_symbols_per_connection(self) -> int:
        """Get Kraken's WebSocket symbol limit.

        Returns:
            ``0`` when ``self.symbols == ["*"]`` (wildcard subscribe-all
            uses a single connection unconstrained by the per-symbol
            limit) or ``20`` for the explicit-symbol path.
        """
        if self.symbols == ["*"]:
            return 0
        return 20

    def __init__(self, symbols: list[str]) -> None:
        """Initialise the publisher with reconnect-storm watchdog state.

        Args:
            symbols: Native symbols to subscribe to, or ``["*"]`` for
                wildcard subscribe-all.
        """
        super().__init__(symbols)
        self._reconnect_timestamps: deque[float] = deque(maxlen=_RECONNECT_LIMIT * 2)
        self._restart_lock = asyncio.Lock()
        self._force_ws_restart_task: asyncio.Task[None] | None = None
        self._startup_liveness_armed = False
        self._candle_catchup: KrakenCandleCatchup | None = None
        self._strategy_symbols = _KrakenStrategySymbols()
        self._derived_valuation_symbols: tuple[str, ...] = ()
        self._valuation_symbol_read_failed = False
        self._valuation_symbols_over_limit = False
        self._strategy_symbol_refresh_at = -math.inf
        self._strategy_symbol_refresh_task: asyncio.Task[None] | None = None
        self._strategy_symbol_read_failed = False
        self._producer_stall_warned_at: float | None = None
        self._candle_identity_gate = asyncio.Lock()
        self._pending_candle_identities: dict[tuple[str, str, datetime], str] = {}
        self._identity_snapshots: dict[tuple[str, datetime], _IdentitySnapshot] = {}
        self._identity_read_failures: dict[tuple[str, datetime], float] = {}
        self._unacknowledged_live_identities: dict[tuple[str, datetime], dict[str, float]] = {}
        self._identity_snapshot_builds: dict[tuple[str, datetime], set[str]] = {}
        self._identity_last_prune: float | None = None
        self._identity_counters: dict[str, int] = {}
        self._identity_samples: deque[JsonObject] = deque(maxlen=_IDENTITY_SAMPLE_SIZE)
        self._identity_last_read_ms: float | None = None
        self._identity_cutover: datetime | None = None

    def _trade_built_client(self) -> KrakenExchangeClient | None:
        """Return the exchange client while Spot candles are built from trades.

        Returns:
            The client in ``trade_built`` mode, otherwise ``None``.
        """
        if self.settings.spot_candle_source != "trade_built":
            return None
        return self._exchange_client

    def _completion_follows_consumer(self) -> bool:
        """Spot completion follows its consumer's marks in trade-built mode.

        Returns:
            The live ``spot_completion_follows_consumer`` setting in
            ``trade_built`` mode; ``False`` with the native candle source.
        """
        if self.settings.spot_candle_source != "trade_built":
            return False
        return self.settings.spot_completion_follows_consumer

    def _has_candle_producer_supervision(self) -> bool:
        """Return whether trade-built candle producer supervision is enabled for 1m loops."""
        return self.settings.spot_candle_source == "trade_built"

    def _supervise_candle_producer(self) -> None:
        """Restart a stopped trade-built producer and warn about a stalled one.

        The warning fires at most once a minute, while the producer task is
        alive but its last completed tick is older than the stall bound.
        """
        client = self._trade_built_client()
        if client is None:
            return
        client.ensure_trade_candle_producer()
        age = client.trade_candle_last_tick_age(datetime.now(UTC))
        if not client.trade_candle_producer_alive() or age is None or age <= _PRODUCER_STALL_S:
            return
        now = monotonic()
        warned = self._producer_stall_warned_at
        if warned is not None and now - warned < _PRODUCER_STALL_WARN_INTERVAL_S:
            return
        self._producer_stall_warned_at = now
        logger.warning(
            "kraken publisher: trade-built candle producer is alive but its last tick is {}s old",
            age,
        )

    def _current_trade_candle_generation(self) -> int | None:
        """Return the generation of the trade-built candle stream.

        Returns:
            The client's current generation in ``trade_built`` mode, otherwise
            ``None``.
        """
        client = self._trade_built_client()
        return None if client is None else client.trade_candle_generation()

    def _discard_trade_candle_backlog(self) -> TradeCandleBreak | None:
        """Discard the queued trade-built backlog; an empty queue discards nothing.

        Returns:
            The lag break, or ``None`` with an empty queue or outside
            ``trade_built`` mode.
        """
        client = self._trade_built_client()
        if client is None or client.trade_candle_queue_depth() == 0:
            return None
        return client.discard_trade_candle_backlog()

    def _max_consumer_lag_seconds(self) -> int:
        """Return the live bound on the trade-built consumer's lag.

        Returns:
            ``trade_built_max_consumer_lag_seconds`` in ``trade_built`` mode,
            otherwise ``0``.
        """
        if self.settings.spot_candle_source != "trade_built":
            return 0
        return self.settings.trade_built_max_consumer_lag_seconds

    def _request_candle_catchup(self) -> None:
        """Ask the bounded native-history catchup, when it runs, to reconcile."""
        if self._candle_catchup is not None:
            self._candle_catchup.request()

    def _trade_candle_health(self) -> JsonObject:
        """Return the trade-built stream's state for the heartbeat.

        Reading it restarts the maximum consumer lag, so the heartbeat reports
        the maximum since its previous tick.

        Returns:
            The completion state and boundary, the stream's generation and
            queue depth, the stale marks, the consumer lag, and the producer's
            health; empty outside ``trade_built`` mode.
        """
        client = self._trade_built_client()
        if client is None:
            return {}
        through = self._completion_through
        health: JsonObject = {
            "state": self._completion_clock.value,
            "completed_through": None if through is None else through.isoformat(),
            "generation": client.trade_candle_generation(),
            "queue_depth": client.trade_candle_queue_depth(),
            "stale_marks": self._stale_trade_candle_marks,
        }
        health.update(self._take_consumer_lag())
        health.update(client.trade_candle_producer_health(datetime.now(UTC)))
        return health

    async def _resolve_live_candle_public_id(
        self, instrument_public_id: str, timeframe: str, open_at: datetime, native_symbol: str
    ) -> str:
        """Adopt committed identities or reserve one bounded UUID before publication.

        A key outside the persistence policy is answered from the per-key
        cache, which never reads storage. A persisted key opening at or after
        ``candle_identity_deterministic_from`` is answered with its
        deterministic id at once, before the identity gate: every writer has
        minted that id since before the cutover, so there is nothing to read.
        The cutover read here is remembered for the heartbeat. For any other
        key, pending reservations and the newest cached key answer first. A key
        they do not settle is answered from a window identity snapshot when
        one covers it (:meth:`_window_identity_snapshot`), and otherwise by
        the fenced per-key lookup.

        Args:
            instrument_public_id: Canonical instrument identity.
            timeframe: Explicit candle timeframe.
            open_at: Candle business opening boundary.
            native_symbol: Native symbol whose persistence policy owns the row.

        Returns:
            Proven stored identity or the sole unresolved local UUID for this key.

        Raises:
            RuntimeError: When unresolved reservations exhaust the writer capacity.
        """
        if not self._should_persist_row("candles", self._get_data_exchange(), native_symbol):
            return self._resolve_candle_public_id(instrument_public_id, timeframe, open_at)
        cutover = self.settings.candle_identity_deterministic_from
        self._identity_cutover = cutover
        if cutover is not None and open_at >= cutover:
            self._bump_identity_counter("deterministic_answers")
            return deterministic_candle_public_id(instrument_public_id, timeframe, open_at)
        async with self._candle_identity_gate:
            key = (instrument_public_id, timeframe, open_at)
            self._prune_identity_state_on_cadence()
            public_id = await self._resolve_persisted_candle_identity(key)
            self._note_unacknowledged_live_identity(key)
            return public_id

    async def _resolve_persisted_candle_identity(self, key: tuple[str, str, datetime]) -> str:
        """Answer a persisted key from its reservation, the cache, or the database.

        The caller holds the identity gate.

        Args:
            key: Natural key about to be published and persisted.

        Returns:
            The identity this key is published and persisted under.

        Raises:
            RuntimeError: When unresolved reservations exhaust the writer capacity.
        """
        instrument_public_id, timeframe, open_at = key
        pending = self._pending_candle_identities.get(key)
        if pending is not None:
            return pending
        cached = self._candle_id_cache.get((instrument_public_id, timeframe))
        if cached is not None and cached[0] == open_at:
            return cached[1]
        public_id = await self._resolve_uncached_candle_identity(key)
        if cached is None or cached[0] <= open_at:
            self._candle_id_cache[(instrument_public_id, timeframe)] = (open_at, public_id)
        return public_id

    def _note_unacknowledged_live_identity(self, key: tuple[str, str, datetime]) -> None:
        """Exclude a resolved key from window snapshots until its write is acknowledged.

        Every persisted resolution counts, whichever branch answered it: an
        identity taken from the cache carries no reservation, yet its first
        write can still be uncommitted, for example after persistence was
        switched on for an instrument whose identity was chosen while it was
        off. Such a write could land while a later snapshot read runs and be
        missed by it.

        Args:
            key: Natural key just resolved for publication and persistence.
        """
        instrument_public_id, timeframe, open_at = key
        window = self._unacknowledged_live_identities.setdefault((timeframe, open_at), {})
        window[instrument_public_id] = monotonic()

    def _prune_identity_state_on_cadence(self) -> None:
        """Clean the identity snapshot state at most once per prune interval.

        Runs at the gated entry of every persisted resolution, before its first
        await, so the bound holds even when that resolution then fails: a
        window read and its per-key fallback that both raise, or a reservation
        refused because the writer's capacity is exhausted.
        """
        now = monotonic()
        last = self._identity_last_prune
        if last is not None and now - last < _IDENTITY_PRUNE_INTERVAL_S:
            return
        self._identity_last_prune = now
        self._prune_identity_snapshots(now)

    def _forget_acknowledged_live_identities(self, rows: list[CandleUpsertRow]) -> None:
        """Re-admit keys to window snapshots once a commit for them is acknowledged.

        Args:
            rows: Rows whose commit the live writer acknowledged.
        """
        for row in rows:
            window_key = (row["timeframe"], row["open_at"])
            window = self._unacknowledged_live_identities.get(window_key)
            if window is None:
                continue
            window.pop(row["instrument_public_id"], None)
            if not window:
                del self._unacknowledged_live_identities[window_key]

    async def _resolve_uncached_candle_identity(self, key: tuple[str, str, datetime]) -> str:
        """Answer one key from its window snapshot, or look it up on its own.

        The caller holds the identity gate. A snapshot answer that finds no
        stored identity reserves one and writes it into the snapshot at once,
        so a second resolution of the key within the snapshot's lifetime
        returns the same identity.

        Args:
            key: Natural key that neither a pending reservation nor the newest
                cached key settled.

        Returns:
            The stored identity, or a new reservation when the key has none.

        Raises:
            RuntimeError: When unresolved reservations exhaust the writer capacity.
        """
        snapshot, reason = await self._window_identity_snapshot(key)
        if snapshot is None:
            self._bump_identity_counter(f"per_key_lookups.{reason}")
            public_id = await self._require_repository().get_canonical_candle_public_id(*key)
            if public_id is None:
                public_id = self._reserve_live_candle_identity(key)
            return public_id
        self._bump_identity_counter("snapshot_answers")
        instrument_public_id, timeframe, open_at = key
        stored = snapshot.identities.get(instrument_public_id)
        if stored is not None:
            return stored
        public_id = self._reserve_live_candle_identity(key)
        snapshot.identities[instrument_public_id] = public_id
        self._identity_samples.append(
            {
                "instrument_public_id": instrument_public_id,
                "timeframe": timeframe,
                "open_at": open_at.isoformat(),
                "public_id": public_id,
            }
        )
        return public_id

    async def _window_identity_snapshot(
        self, key: tuple[str, str, datetime]
    ) -> tuple[_IdentitySnapshot | None, str]:
        """Return a valid snapshot that may answer for this key, or why there is none.

        A snapshot answers for at most :data:`IDENTITY_SNAPSHOT_TTL_S` monotonic
        seconds after its read returned, however long the read took, and only
        for instruments it covered and did not exclude. An expired or dropped
        snapshot is read again; a read that failed is not retried within the
        same bound after its failure. A resolution that
        reaches this step with the setting off discards every installed
        snapshot. Resolutions answered by a pending reservation or the newest
        cached key return before this step, so a short off-to-on cycle served
        only by them can find a snapshot still within its lifetime; its
        exclusions keep it safe.

        Args:
            key: Natural key about to be resolved, with the identity gate held.

        Returns:
            The snapshot and an empty reason, or ``None`` and one of
            ``disabled``, ``not_covered``, ``read_failed`` or
            ``excluded_unacknowledged``.
        """
        if not self.settings.candle_identity_window_snapshot:
            self._identity_snapshots.clear()
            return None, "disabled"
        instrument_public_id, timeframe, open_at = key
        window = (timeframe, open_at)
        now = monotonic()
        snapshot = self._identity_snapshots.get(window)
        if snapshot is None or now - snapshot.read_at > IDENTITY_SNAPSHOT_TTL_S:
            failed_at = self._identity_read_failures.get(window)
            if failed_at is not None and now - failed_at <= IDENTITY_SNAPSHOT_TTL_S:
                return None, "read_failed"
            if not self._instrument_cache:
                return None, "not_covered"
            snapshot = await self._read_window_identity_snapshot(window)
            if snapshot is None:
                return None, "read_failed"
        if instrument_public_id not in snapshot.covered:
            return None, "not_covered"
        if instrument_public_id in snapshot.excluded:
            return None, "excluded_unacknowledged"
        return snapshot, ""

    async def _read_window_identity_snapshot(
        self, window: tuple[str, datetime]
    ) -> _IdentitySnapshot | None:
        """Read every known instrument's identity at one timeframe and opening.

        Instruments with a pending reservation or an unacknowledged resolution
        at this window are excluded: their own live write can commit while the
        read runs, and a read that began earlier would then report a stale
        absence. Nothing else in this process can write meanwhile, because the
        read holds the identity gate that every reconciliation write also
        takes. Cancellation propagates and installs nothing; an ordinary
        failure installs nothing and falls back to the per-key lookup, after
        the failed transaction has ended.

        Args:
            window: Timeframe and opening shared by every key of the read.

        Returns:
            The installed snapshot, or ``None`` when the read failed, which is
            remembered for the snapshot lifetime. A read that outlasts the
            lifetime is installed too and counted as ``snapshot_reads_slow``.
        """
        timeframe, open_at = window
        began = monotonic()
        covered = frozenset(self._instrument_cache.values())
        excluded = self._window_identity_exclusions(window)
        self._identity_snapshot_builds[window] = excluded
        try:
            identities = await self._require_repository().get_canonical_candle_public_ids(
                sorted(covered), timeframe, open_at
            )
        except Exception as error:
            self._identity_read_failures[window] = monotonic()
            self._bump_identity_counter("snapshot_read_failures")
            logger.warning(
                "Kraken candle identity snapshot read failed: timeframe={} open_at={} error={}",
                timeframe,
                open_at.isoformat(),
                type(error).__name__,
            )
            return None
        finally:
            self._identity_snapshot_builds.pop(window, None)
        finished = monotonic()
        self._identity_last_read_ms = round((finished - began) * 1000.0, 3)
        self._bump_identity_counter("snapshot_reads")
        if finished - began > IDENTITY_SNAPSHOT_TTL_S:
            self._bump_identity_counter("snapshot_reads_slow")
        snapshot = _IdentitySnapshot(
            read_at=finished,
            covered=covered,
            excluded=frozenset(excluded),
            identities=dict(identities),
        )
        self._identity_snapshots[window] = snapshot
        return snapshot

    def _window_identity_exclusions(self, window: tuple[str, datetime]) -> set[str]:
        """Return the instruments whose own write at this window may still commit.

        Three records together see every live write of this process that is
        not known to be committed: pending reservations, persisted resolutions
        not yet acknowledged, and rows tracked on the writer queue whatever
        branch chose their identity.

        Args:
            window: Timeframe and opening of the read about to begin.

        Returns:
            Instruments with any such write at the window.
        """
        timeframe, open_at = window
        excluded = {
            instrument
            for instrument, pending_timeframe, pending_open in self._pending_candle_identities
            if pending_timeframe == timeframe and pending_open == open_at
        }
        excluded.update(self._unacknowledged_live_identities.get(window, {}))
        for tracked in self._candle_write_sequence_by_row_id.values():
            if tracked.row["timeframe"] == timeframe and tracked.row["open_at"] == open_at:
                excluded.add(tracked.row["instrument_public_id"])
        return excluded

    def _assign_candle_write_sequence(self, row: CandleUpsertRow) -> int:
        """Track a queued live row and keep it out of identity snapshots of its window.

        Both enqueue sites of the live writer call this before a row is
        queued, whichever branch chose the row's identity. A row queued while
        its window is being read joins that read's exclusions; a row queued
        after its window's snapshot was installed excludes its instrument
        there unless it carries the identity the snapshot holds.

        Args:
            row: Candle row about to be placed on the writer queue.

        Returns:
            Monotonic publisher-local write sequence.
        """
        sequence = super()._assign_candle_write_sequence(row)
        window = (row["timeframe"], row["open_at"])
        instrument_public_id = row["instrument_public_id"]
        build = self._identity_snapshot_builds.get(window)
        if build is not None:
            build.add(instrument_public_id)
        snapshot = self._identity_snapshots.get(window)
        if snapshot is not None and snapshot.identities.get(instrument_public_id) != row.get(
            "public_id"
        ):
            snapshot.excluded = snapshot.excluded | {instrument_public_id}
        return sequence

    def _prune_identity_snapshots(self, now: float) -> None:
        """Forget snapshots, read failures and unacknowledged keys past their bounds.

        Args:
            now: Current ``monotonic()`` reading.
        """
        for window, snapshot in tuple(self._identity_snapshots.items()):
            if now - snapshot.read_at > IDENTITY_SNAPSHOT_TTL_S:
                del self._identity_snapshots[window]
        for window, failed_at in tuple(self._identity_read_failures.items()):
            if now - failed_at > IDENTITY_SNAPSHOT_TTL_S:
                del self._identity_read_failures[window]
        for window_key, resolved in tuple(self._unacknowledged_live_identities.items()):
            for instrument, resolved_at in tuple(resolved.items()):
                if now - resolved_at > _UNACKNOWLEDGED_IDENTITY_MAX_AGE_S:
                    del resolved[instrument]
            if not resolved:
                del self._unacknowledged_live_identities[window_key]

    def _drop_identity_snapshots(self, rows: list[CandleUpsertRow]) -> None:
        """Forget every snapshot a reconciliation write is about to make stale.

        Called with the identity gate held, immediately before the write, and
        whatever the write's outcome: the next resolution of any of these keys
        then reads again, and its fenced read waits for the write to finish.

        Args:
            rows: Rows of the reconciliation write about to start.
        """
        windows = {(row["timeframe"], row["open_at"]) for row in rows}
        for window in windows:
            if self._identity_snapshots.pop(window, None) is not None:
                self._bump_identity_counter("snapshot_drops_by_reconciliation")

    def _bump_identity_counter(self, name: str) -> None:
        """Add one to a cumulative identity-resolution counter.

        Args:
            name: Counter name.
        """
        self._identity_counters[name] = self._identity_counters.get(name, 0) + 1

    def _identity_health(self) -> JsonObject:
        """Return the identity-resolution ledger for the heartbeat.

        Returns:
            Cumulative counters, the latest snapshot read latency, the number of
            live snapshots and of unacknowledged keys, and the newest identities
            reserved from snapshots with their natural keys. A reserved identity
            is not yet proof of publication or persistence; the published-equals-
            stored check compares it with storage once the key is persisted.
            ``deterministic_from`` is the cutover this process's resolver read
            at its latest persisted resolution, so a rollout or rollback can
            confirm that every publisher received it.
        """
        counters: JsonObject = {}
        for name, count in sorted(self._identity_counters.items()):
            counters[name] = count
        reserved: list[JsonValue] = list(self._identity_samples)
        cutover = self._identity_cutover
        return {
            "deterministic_from": None if cutover is None else cutover.isoformat(),
            "counters": counters,
            "last_read_ms": self._identity_last_read_ms,
            "snapshots": len(self._identity_snapshots),
            "unacknowledged_keys": sum(
                len(window) for window in self._unacknowledged_live_identities.values()
            ),
            "reserved_sample": reserved,
        }

    def _venue_feed_health(self) -> VenueFeedHealth:
        """Add the candle identity ledger to the base publisher's venue facts.

        Returns:
            The base facts with a ``candle_identity`` entry; never degraded by it.
        """
        health = super()._venue_feed_health()
        meta: JsonObject = dict(health.meta)
        meta["candle_identity"] = self._identity_health()
        return VenueFeedHealth(meta=meta, degraded=health.degraded)

    def _reserve_live_candle_identity(self, key: tuple[str, str, datetime]) -> str:
        """Retain unresolved publication identities within queue and in-flight capacity.

        Queue eviction, failed sends, cancellation and unknown commit acknowledgements
        cannot discard an unresolved identity. Exhaustion refuses a new publication
        rather than guessing or evicting a prior event's UUID.

        Args:
            key: Full natural key whose first event is about to be emitted.

        Returns:
            The key's deterministic id, retained until a durable matching
            commit acknowledgement.

        Raises:
            RuntimeError: When the finite writer-derived reservation bound is full.
        """
        capacity = self._candle_write_queue.maxsize + self._candle_batch_max_rows
        if capacity <= 0 or len(self._pending_candle_identities) >= capacity:
            raise RuntimeError("unresolved candle identities exhaust bounded writer capacity")
        public_id = deterministic_candle_public_id(*key)
        self._pending_candle_identities[key] = public_id
        return public_id

    def _bind_pending_candle_identities(self, rows: list[CandleUpsertRow]) -> list[CandleUpsertRow]:
        """Reuse outstanding event UUIDs without mutating the latest-window cache.

        Args:
            rows: Quiet native or synthesized candidate rows.

        Returns:
            Independent candidate copies carrying matching unresolved event identities.
        """
        prepared = []
        for original in rows:
            row = original.copy()
            key = (row["instrument_public_id"], row["timeframe"], row["open_at"])
            public_id = self._pending_candle_identities.get(key)
            if public_id is None:
                cached = self._candle_id_cache.get((row["instrument_public_id"], row["timeframe"]))
                if cached is not None and cached[0] == row["open_at"]:
                    public_id = cached[1]
            if public_id is not None:
                row["public_id"] = public_id
            prepared.append(row)
        return prepared

    def _release_committed_candle_identities(self, rows: list[CandleUpsertRow]) -> None:
        """Release only reservations acknowledged under their exact durable identity.

        Args:
            rows: Actual committed rows or acknowledged native inserts.
        """
        for row in rows:
            key = (row["instrument_public_id"], row["timeframe"], row["open_at"])
            if key in self._pending_candle_identities and self._pending_candle_identities[
                key
            ] == row.get("public_id"):
                self._pending_candle_identities.pop(key, None)

    def _mark_candle_writes_committed(self, rows: list[CandleUpsertRow]) -> None:
        """Preserve writer bookkeeping and retire only acknowledged event identities.

        Args:
            rows: Writer rows whose commit acknowledgement completed.
        """
        super()._mark_candle_writes_committed(rows)
        self._release_committed_candle_identities(rows)
        self._forget_acknowledged_live_identities(rows)

    def _catchup_pending_identity(self, row: CandleUpsertRow) -> bool:
        """Check whether a present minute still needs a fenced identity readback."""
        key = (row["instrument_public_id"], row["timeframe"], row["open_at"])
        return key in self._pending_candle_identities

    def _interrupted_strategy_hour(
        self, symbol: str, now: datetime, changes: set[datetime]
    ) -> datetime | None:
        """Prefer the oldest interrupted hour that still needs a source change.

        A closed window awaiting announcement may already have every minute.
        Pending identity readbacks alone do not count as source changes.
        """
        if symbol not in self._strategy_symbols:
            return None
        current = now.replace(minute=0, second=0, microsecond=0)
        previous = _CandleRepairKey(symbol, "1h", current - timedelta(hours=1))
        if self._voided_candle_announcement_expiry(previous, now) is not None and any(
            previous.window_begin <= minute < current for minute in changes
        ):
            return previous.window_begin
        if _CandleRepairKey(symbol, "1h", current) in self._voided_candle_windows and any(
            minute >= current for minute in changes
        ):
            return current
        return None

    async def _insert_catchup_candle_rows(
        self, rows: list[CandleUpsertRow]
    ) -> list[CandleUpsertRow]:
        """Serialize quiet native commits with live identity choice after REST acquisition.

        Args:
            rows: Missing minutes or unresolved identities selected by preflight.

        Returns:
            Newly inserted rows after acknowledgement and identity retirement, empty on replay.
        """
        self._defer_catchup_for_live_writes()
        async with self._candle_identity_gate:
            self._defer_catchup_for_live_writes()
            self._drop_identity_snapshots(rows)
            prepared = self._bind_pending_candle_identities(rows)
            inserted = await self._defer_on_candle_fence_timeout(
                self._require_repository().insert_missing_candles(prepared)
            )
            self._release_committed_candle_identities(inserted)
            await self._retire_acknowledged_candle_identities(prepared)
            return inserted

    async def _correct_catchup_candle_rows(
        self, rows: list[CandleUpsertRow]
    ) -> list[CandleUpsertRow]:
        """Correct false zeros with the same live-writer checks and identity gate as inserts.

        A correction keeps the zero's public ID, so it never chooses a new
        identity. The worker preflights the entire response and calls this
        method only for candidates. A busy live writer defers the correction
        before or after gate acquisition. The repository rechecks eligibility
        under its writer fence.

        Args:
            rows: Correctable minutes selected by the window preflight.

        Returns:
            Corrected rows after acknowledgement, empty when nothing was correctable.
        """
        repository = self._require_repository()
        self._defer_catchup_for_live_writes()
        async with self._candle_identity_gate:
            self._defer_catchup_for_live_writes()
            self._drop_identity_snapshots(rows)
            corrected = await self._defer_on_candle_fence_timeout(
                repository.correct_false_zero_candles(rows)
            )
            self._release_committed_candle_identities(corrected)
            return corrected

    @staticmethod
    async def _defer_on_candle_fence_timeout(
        write: Awaitable[list[CandleUpsertRow]],
    ) -> list[CandleUpsertRow]:
        """Report a catchup write that hit a lock timeout as a deferral.

        Each wrapped write runs in one owned transaction. A lock timeout
        (SQLSTATE 55P03) anywhere in it, usually on the candle writer fence,
        rolls the whole transaction back, so nothing committed: the attempt
        yielded to a concurrent writer, like an admission deferral. Only the
        write itself is wrapped; a lock timeout in a later step, after a
        commit, stays the error it is.

        Args:
            write: The pending repository insert or correction.

        Returns:
            The rows the write committed.

        Raises:
            CatchupDeferredError: When the write's transaction hit a lock timeout.
        """
        try:
            return await write
        except DBAPIError as error:
            if _database_sqlstate(error) != "55P03":
                raise
            raise CatchupDeferredError("candle writer fence busy: lock timeout") from error

    def _defer_catchup_for_live_writes(self) -> None:
        """Yield admission while live rows are queued, in flight or awaiting writer recovery.

        The catchup scheduler reports a deferral and revisits on its bounded
        cadence. Pending publication identities alone are not a backlog: they
        may require this reconciliation to resolve an unknown commit outcome.
        """
        outstanding = len(self._candle_write_sequence_by_row_id)
        queued = self._candle_write_queue.qsize()
        errors = self._flush_errors["candle"]
        if (
            outstanding
            or queued
            or errors
            or self._candle_writer_backoff_s > _WRITER_RECONNECT_INITIAL_BACKOFF_S
        ):
            raise CatchupDeferredError(
                f"live writer outstanding={outstanding} queued={queued} errors={errors} "
                f"backoff_s={self._candle_writer_backoff_s}"
            )

    async def _persist_historical_candle_rows(
        self, rows: list[CandleUpsertRow], *, sources: frozenset[RepairSourceVersion] | None = None
    ) -> bool:
        """Serialize quiet synthesized commits without touching current-window identity.

        Args:
            rows: Full historically derived synthesized candidate rows.
            sources: For one repaired row, the 1m versions it was derived from.

        Returns:
            False only when a repaired row's sources changed and nothing was written.
        """
        async with self._candle_identity_gate:
            self._drop_identity_snapshots(rows)
            prepared = self._bind_pending_candle_identities(rows)
            committed = await _commit_historical_rows(self._require_repository(), prepared, sources)
            await self._retire_acknowledged_candle_identities(prepared)
            return committed

    async def _retire_acknowledged_candle_identities(self, rows: list[CandleUpsertRow]) -> None:
        """Retire only affected reservations whose acknowledged stored UUID is proven.

        The owning local gate remains held. A successful replay can report no new
        rows even after an earlier unknown commit succeeded, so a writer-fenced
        canonical lookup proves each remaining affected identity independently.

        Args:
            rows: Bounded quiet candidates whose write or replay was acknowledged.
        """
        keys: set[tuple[str, str, datetime]] = set()
        for row in rows:
            key = (row["instrument_public_id"], row["timeframe"], row["open_at"])
            if key in self._pending_candle_identities:
                keys.add(key)
        for key in keys:
            expected = self._pending_candle_identities.get(key)
            if expected is None:
                continue
            stored = await self._require_repository().get_canonical_candle_public_id(*key)
            if stored == expected and self._pending_candle_identities.get(key) == expected:
                self._pending_candle_identities.pop(key)

    def _suspend_candle_synthesis_across_break(self) -> None:
        """Reset live trade trust and request bounded native history reconciliation.

        The reset's break is recorded like any other break of the stream: the
        completion state waits for the new generation, and the emitter forgets
        its closes and arms its floor at the break's popped boundary.
        """
        super()._suspend_candle_synthesis_across_break()
        client = self._exchange_client
        if client is not None:
            self._note_trade_candle_break(client.reset_trade_candle_epoch())
        self._request_candle_catchup()

    def _recover_voided_candle_windows(self, voided: list[_CandleRepairKey]) -> None:
        """Queue lost windows for repair from native history in trade-built mode.

        The catchup requested by the same break supplies the missing minutes.
        Symbols without candle persistence are skipped: their repair has no
        stored minutes to read. Products without a REST history identity are
        skipped too: the catchup cannot fetch their minutes, so their repair
        could only occupy the bounded queue.

        Args:
            voided: Windows the live path can no longer emit.
        """
        if self.settings.spot_candle_source != "trade_built":
            return
        policy = self._persist_policy
        self._schedule_voided_candle_recoveries(
            [
                key
                for key in voided
                if has_kraken_candle_history_identity(key.symbol)
                and (
                    policy is None
                    or policy.should_persist(ExchangeEnum.KRAKEN, "candles", key.symbol)
                )
            ]
        )

    def _candle_repair_key_protected(self, key: _CandleRepairKey) -> bool:
        """Protect the windows of strategy symbols and of the catchup's priority symbols.

        Reads only the cached strategy roster, so a full queue never waits on
        or triggers a lookup.

        Args:
            key: Pending or new repair key.

        Returns:
            True for a symbol a running strategy reads or a catchup priority symbol.
        """
        return key.symbol in self._strategy_symbols or key.symbol in self._valuation_symbols()

    def _valuation_symbols(self) -> tuple[str, ...]:
        """Name the fixed valuation pairs and the cached ones for what is held."""
        return (*CatchupPolicy.priority_symbols, *self._derived_valuation_symbols)

    def _candle_repair_priority_symbols(self) -> _KrakenStrategySymbols | None:
        """Use cached strategy subscriptions while a bounded refresh runs independently."""
        if self.settings.spot_candle_source != "trade_built":
            return None
        if self.running and (
            self._strategy_symbol_read_failed
            or not self._pending_candle_repairs.keys().isdisjoint(self._voided_candle_windows)
        ):
            retry_at = self._request_strategy_symbol_refresh()
            if self._strategy_symbol_read_failed:
                self._next_candle_repair_at = min(self._next_candle_repair_at, retry_at)
        return self._strategy_symbols

    def _request_strategy_symbol_refresh(self, *, force: bool = False) -> float:
        """Schedule one lookup at a time and join it on publisher stop.

        Args:
            force: Allow a reconnect to refresh before the cache deadline.

        Returns:
            Next lookup deadline, or infinity if a lookup is in progress.
        """
        now = monotonic()
        task = self._strategy_symbol_refresh_task
        if task is not None and not task.done():
            return math.inf
        if not force and now < self._strategy_symbol_refresh_at:
            return self._strategy_symbol_refresh_at
        self._strategy_symbol_refresh_at = now + _STRATEGY_SYMBOL_REFRESH_S
        task = asyncio.create_task(self._refresh_priority_symbols())
        self._strategy_symbol_refresh_task = task
        self._recovery_tasks.add(task)
        task.add_done_callback(self._recovery_tasks.discard)
        return math.inf

    def _refresh_catchup_strategy_symbols(self) -> asyncio.Task[None] | None:
        """Start or reuse the bounded background refresh for a reconnect."""
        if not self.running:
            return None
        self._request_strategy_symbol_refresh(force=True)
        return self._strategy_symbol_refresh_task

    async def _refresh_priority_symbols(self) -> None:
        """Refresh both cached sets side by side, each within its own time limit."""
        await asyncio.gather(self._refresh_strategy_symbols(), self._refresh_valuation_symbols())

    async def _refresh_valuation_symbols(self) -> None:
        """Replace the cached pairs that value the open positions and balances.

        A failed read keeps the last set, and the fixed pairs always stay. Logs
        never name or count the pairs, because they tell what the wallets hold.
        """
        try:
            async with asyncio.timeout(_STRATEGY_SYMBOL_READ_TIMEOUT_S):
                candidates = await list_valuation_symbols(self._require_repository())
            roster = set(self._catchup_symbols(self.symbols)).difference(
                CatchupPolicy.priority_symbols
            )
            needed = tuple(symbol for symbol in candidates if symbol in roster)
            derived = needed[:_DERIVED_VALUATION_SYMBOL_LIMIT]
            over_limit = needed != derived
            if over_limit and not self._valuation_symbols_over_limit:
                logger.warning(
                    "Kraken candle recovery has more valuation pairs than its priority limit; "
                    "the rest wait for the roster sweep"
                )
            self._valuation_symbols_over_limit = over_limit
            if derived != self._derived_valuation_symbols:
                self._derived_valuation_symbols = derived
                self._reclassify_candle_repair_protection()
                self._apply_fast_dark_recovery()
            self._valuation_symbol_read_failed = False
        except Exception as error:
            if not self._valuation_symbol_read_failed:
                logger.warning(
                    "Kraken candle recovery valuation lookup failed ({})", type(error).__name__
                )
            self._valuation_symbol_read_failed = True

    async def _refresh_strategy_symbols(self) -> None:
        """Replace the cached native symbols and prefixes after a successful read."""
        try:
            async with asyncio.timeout(_STRATEGY_SYMBOL_READ_TIMEOUT_S):
                topics = await list_running_strategy_inputs(self._require_repository())
            symbols = frozenset(
                parsed.instrument
                for topic in topics
                if (parsed := parse_market_topic(topic)) is not None
                and (parsed.source_exchange or parsed.exchange) == ExchangeEnum.KRAKEN
            )
            prefixes = tuple(sorted(topic for topic in topics if topic.endswith(".")))
            refreshed = _KrakenStrategySymbols(symbols, prefixes)
            if refreshed != self._strategy_symbols:
                self._strategy_symbols = refreshed
                self._reclassify_candle_repair_protection()
                self._apply_fast_dark_recovery()
            self._strategy_symbol_read_failed = False
        except Exception as error:
            self._strategy_symbol_refresh_at = monotonic() + _STRATEGY_SYMBOL_FAILURE_RETRY_S
            if not self._strategy_symbol_read_failed:
                logger.warning(
                    "Kraken candle recovery strategy lookup failed ({})", type(error).__name__
                )
            self._strategy_symbol_read_failed = True
            self._candle_repair_event.set()

    def _catchup_strategy_priority(
        self, symbols: list[str], configured: tuple[str, ...]
    ) -> list[str]:
        """Use exact strategy inputs and limit the expansion of broad subscriptions.

        Args:
            symbols: Permitted native symbols in deterministic order.
            configured: Catchup symbols already in the priority pool.

        Returns:
            Exact matches followed by up to five additional prefix matches.
        """
        if self.running:
            self._request_strategy_symbol_refresh()
        cached = self._strategy_symbols
        exact = [symbol for symbol in symbols if symbol in cached.symbols]
        fair = [
            symbol
            for symbol in symbols
            if symbol not in cached.symbols and symbol not in configured
        ]
        prefix_limit = min(_STRATEGY_CATCHUP_PREFIX_LIMIT, max(0, len(fair) - 1))
        return [*exact, *islice((symbol for symbol in fair if symbol in cached), prefix_limit)]

    def _feed_break_resume_at(self) -> datetime:
        """Resume at the next minute in trade-built mode, where a break loses its own minute.

        The trade builder withholds the minute a break interrupted. Trusting a
        window that opened with that minute would publish a truncated bar.

        Returns:
            The instant from which live minutes are whole again.
        """
        resumed = super()._feed_break_resume_at()
        if self.settings.spot_candle_source != "trade_built":
            return resumed
        return resumed + timedelta(minutes=1)

    def _catchup_symbols(self, subscribed: list[str]) -> list[str]:
        """Resolve only subscribed instruments allowed by candle persistence policy.

        Args:
            subscribed: Actual explicit roster or wildcard of this live publisher.

        Returns:
            Canonical persisted Spot symbols. Without an injected policy, as in
            every subprocess-mode publisher, live writes persist every row, so
            catchup covers the whole subscribed roster too. Products without a
            REST pair name are left out, because history cannot be requested
            for them.
        """
        policy = self._persist_policy
        if policy is None:
            roster = get_available_kraken_symbols() if "*" in subscribed else subscribed
            return sorted(filter(has_kraken_candle_history_identity, set(roster)))
        selected = {
            symbol
            for exchange, symbol in policy.iter_persisted_instruments("candles")
            if exchange == ExchangeEnum.KRAKEN
        }
        if "*" in selected:
            selected = set(get_available_kraken_symbols())
        return sorted(
            symbol
            for symbol in selected
            if ("*" in subscribed or symbol in subscribed)
            and policy.should_persist(ExchangeEnum.KRAKEN, "candles", symbol)
            and has_kraken_candle_history_identity(symbol)
        )

    async def _reconcile_catchup_repairs(
        self, symbol: str, start: datetime, end: datetime, changed: frozenset[datetime]
    ) -> None:
        """Queue historical-only repairs for windows with a complete set of committed minutes.

        Args:
            symbol: Canonical symbol whose bounded acquisition completed.
            start: Inclusive UTC start of the reconciled window, narrowed to
                the interrupted hour when it takes priority.
            end: Exclusive horizon of that window's closed minutes.
            changed: Minutes inserted or corrected by this reconciliation whose
                commits were acknowledged. Each complete window containing one
                of these minutes receives a new pending repair object that an
                earlier attempt cannot clear.
        """
        if self._candle_aggregator is None:
            return
        timeframes = [tf for tf in self.settings.timeframes if tf in SUPPORTED_SYNTHESIS_TIMEFRAMES]
        if not timeframes:
            return
        now = datetime.now(UTC)
        rows = await self._require_repository().get_candles(
            symbol,
            "1m",
            repair_read_start(start, timeframes),
            end - timedelta(microseconds=1),
            ExchangeEnum.KRAKEN,
            now,
            limit=_CATCHUP_REPAIR_SOURCE_ROW_LIMIT,
            order="asc",
        )
        windows = complete_repair_windows(rows, start, end, timeframes)
        revised_windows = [window for window in windows if not window.minutes.isdisjoint(changed)]
        unchanged_windows = [window for window in windows if window.minutes.isdisjoint(changed)]
        for window in revised_windows:
            self._schedule_seeded_incomplete_candle_repair_key(
                _CandleRepairKey(symbol, window.timeframe, window.begin),
                window.minutes,
                historical_only=True,
                revised=True,
            )
        existing = await self._existing_higher_tf_windows(symbol, unchanged_windows, rows)
        for window in unchanged_windows:
            if (window.timeframe, window.begin) in existing:
                continue
            self._schedule_seeded_incomplete_candle_repair_key(
                _CandleRepairKey(symbol, window.timeframe, window.begin),
                window.minutes,
                historical_only=True,
                revised=False,
            )

    async def _existing_higher_tf_windows(
        self,
        symbol: str,
        windows: list[CatchupRepairWindow],
        source_rows: list[CandleRow],
    ) -> set[tuple[str, datetime]]:
        """Read which unchanged higher-timeframe windows already match their 1m sources.

        Uses ``as_of=None`` so PostgreSQL and SQLite read current active rows through
        the partial unique index ``uq_candle_itf_open``. Only complete rows that either
        hold non-synthesized authority or match the OHLCV/vwap/trades derived from
        ``source_rows`` are skipped, so stale synthesized bars after restarts or
        evictions are still repaired.

        Args:
            symbol: Canonical symbol whose higher-timeframe rows are checked.
            windows: Complete closed windows with no changed source minute.
            source_rows: Committed 1m rows already loaded for ``symbol``.

        Returns:
            ``(timeframe, open_at)`` pairs whose persisted higher-timeframe row is
            already complete and consistent with ``source_rows``.
        """
        if not windows:
            return set()
        by_timeframe: dict[str, dict[datetime, CatchupRepairWindow]] = {}
        for window in windows:
            by_timeframe.setdefault(window.timeframe, {})[window.begin] = window
        source_by_minute = {row["open_at"]: row for row in source_rows if row["complete"]}
        repository = self._require_repository()
        existing: set[tuple[str, datetime]] = set()
        for timeframe, window_by_begin in by_timeframe.items():
            persisted = await repository.get_candles(
                symbol,
                timeframe,
                min(window_by_begin),
                max(window_by_begin),
                ExchangeEnum.KRAKEN,
                None,
                complete=True,
                order="asc",
            )
            for row in persisted:
                matched = window_by_begin.get(row["open_at"])
                if (
                    matched is not None
                    and row["timeframe"] == timeframe
                    and row["complete"]
                    and self._persisted_higher_tf_matches_sources(
                        symbol, matched, row, source_by_minute
                    )
                ):
                    existing.add((timeframe, row["open_at"]))
        return existing

    def _persisted_higher_tf_matches_sources(
        self,
        symbol: str,
        window: CatchupRepairWindow,
        persisted: CandleRow,
        source_by_minute: dict[datetime, CandleRow],
    ) -> bool:
        """Return whether a persisted higher-timeframe row already equals its 1m sources.

        Args:
            symbol: Canonical symbol owning the window.
            window: Complete closed higher-timeframe window being checked.
            persisted: Active complete higher-timeframe row read from storage.
            source_by_minute: Committed 1m rows indexed by ``open_at``.

        Returns:
            True when repairing the window would be a no-op against storage.
        """
        if persisted["source"] != "synthesized":
            return True
        window_end = window.begin + timedelta(seconds=window_seconds(window.timeframe))
        repair_aggregator = CandleAggregator(
            [window.timeframe], live_epoch=window.begin, forward_fill=True
        )
        for minute in sorted(window.minutes):
            repair_aggregator.fold(self._candle_update_from_row(source_by_minute[minute], symbol))
        persisted_values: tuple[object, ...] = (
            persisted["open"],
            persisted["high"],
            persisted["low"],
            persisted["close"],
            persisted["volume"],
            persisted["vwap"],
            persisted["trades"],
        )
        return any(
            timeframe == window.timeframe
            and candidate.interval_begin == window.begin
            and persisted_values
            == (
                candidate.open,
                candidate.high,
                candidate.low,
                candidate.close,
                candidate.volume,
                candidate.vwap,
                candidate.trades,
            )
            for timeframe, candidate in repair_aggregator.flush(window_end)
        )

    async def _start_extra_background_tasks(
        self, symbols_to_subscribe: list[str]
    ) -> list[asyncio.Task[None]]:
        """Start bounded trade-built catchup or the optional native-mode shadow writer.

        Args:
            symbols_to_subscribe: Native Spot symbols selected for this
                publisher connection.

        Returns:
            Supervised bounded catchup in trade-built mode, or the optional
            shadow task in native mode; empty without an applicable client.
        """
        self._apply_fast_dark_recovery()
        if self.settings.spot_candle_source == "trade_built":
            client = self._exchange_client
            if client is None:
                return []
            self._candle_catchup = KrakenCandleCatchup(
                self._require_repository(),
                client,
                CatchupCallbacks(
                    symbols=partial(self._catchup_symbols, symbols_to_subscribe),
                    resolve=self._ensure_instrument,
                    committed=self._reconcile_catchup_repairs,
                    active=lambda: self.running,
                    tracker=self._tracker,
                    insert_missing=self._insert_catchup_candle_rows,
                    correct_zero=self._correct_catchup_candle_rows,
                    strategy_priority=self._catchup_strategy_priority,
                    valuation_priority=lambda: self._derived_valuation_symbols,
                    refresh_strategy=self._refresh_catchup_strategy_symbols,
                    pending_identity=self._catchup_pending_identity,
                    interrupted_hour=self._interrupted_strategy_hour,
                ),
            )
            return [asyncio.create_task(self._candle_catchup.run())]
        if not self.settings.spot_trade_built_shadow_enabled:
            return []
        return [
            asyncio.create_task(
                self._supervise_consumer(
                    "shadow_candle:1m",
                    partial(self._shadow_candle_loop, symbols_to_subscribe),
                )
            )
        ]

    async def _shadow_candle_loop(self, symbols: list[str]) -> None:
        """Persist trade-built Spot 1m candles into the shadow table only.

        Args:
            symbols: Native Spot symbols to pass to the trade-built candle
                subscription.

        Returns:
            None.
        """
        client = self._exchange_client
        if client is None:
            logger.error("Exchange client not initialized")
            return
        repository = self._require_repository()
        exchange = self._get_data_exchange()
        async for candle in client.subscribe_trade_built_candles(symbols, "1m"):
            if not self.running:
                break
            instrument_public_id = await self._ensure_instrument(candle.symbol)
            if instrument_public_id is None:
                continue
            row = self._build_shadow_candle_row(candle, instrument_public_id)
            if not self._should_persist_row("candles", exchange, candle.symbol):
                continue
            await repository.upsert_shadow_candles([row])

    def _build_shadow_candle_row(
        self, candle: CandleUpdate, instrument_public_id: str
    ) -> ShadowCandleUpsertRow:
        """Build a shadow candle row from a trade-built candle update.

        Args:
            candle: Completed trade-built Spot 1m candle.
            instrument_public_id: Resolved instrument identity.

        Returns:
            Shadow candle row tagged ``calculated`` and ready for repository
            upsert.
        """
        return {
            "instrument_public_id": instrument_public_id,
            "open_at": candle.interval_begin,
            "timestamp": datetime.now(UTC),
            "timeframe": "1m",
            "open": candle.open,
            "high": candle.high,
            "low": candle.low,
            "close": candle.close,
            "volume": candle.volume,
            "vwap": candle.vwap,
            "trades": candle.trades,
            "source": "calculated",
            "complete": True,
            "session_id": self._tracker.session_id,
            "sequence_id": self._tracker.next_sequence("shadow_candles"),
        }

    async def start(self) -> None:
        """Start the publisher within a connector-registration context.

        Stamps ``_CURRENT_PUBLISHER`` so each ``ConnectSpotWebsocketBase``
        instance constructed during startup is registered against this
        publisher via the patched ``__init__``. The token is reset in
        the ``finally`` clause so the ContextVar does not leak across
        publisher restarts.
        """
        token = _CURRENT_PUBLISHER.set(self)
        self._startup_liveness_armed = False
        try:
            await super().start()
        finally:
            _CURRENT_PUBLISHER.reset(token)

    def _await_subscription_replay(self, subscriptions: list[dict[str, object]]) -> None:
        """Withdraw liveness from a broken connection's trade streams until each is replayed.

        The minute-completion emitter certifies a tradeless minute only for a
        trade stream that is confirmed, and an entry still reads confirmed from
        the connection that just broke. Without this, once the venue-wide
        resubscribe settle ran out, flat bars would be certified for symbols the
        paced replay had not re-sent yet.

        Args:
            subscriptions: Snapshot of the broken connector's subscription cache.
        """
        client = self._exchange_client
        if client is None:
            return
        symbols = [
            str(wire)
            for subscription in subscriptions
            if subscription.get("channel") == "trade"
            and isinstance(listed := subscription.get("symbol"), list)
            for wire in listed
        ]
        count = client.await_trade_replay(symbols)
        logger.info(f"kraken: {count} trade streams await their reconnect replay")

    def _apply_fast_dark_recovery(self) -> None:
        """Offer the priority and strategy trade streams for early dark recovery.

        The valuation pairs and the symbols running strategies read
        exactly are listed; broad prefixes do not count. The tracker still
        recovers a listed stream early only while its own data arrives
        in most recent minutes, so a listed but quiet or never-streaming symbol keeps the
        long threshold. The list is set when background tasks start and again
        on each strategy roster refresh; in native candle mode the roster is
        refreshed only by the trade-built catchup, so there the list normally
        holds the fixed valuation pairs.
        """
        client = self._exchange_client
        if client is None:
            return
        client.set_fast_trade_dark_recovery(
            frozenset(self._valuation_symbols()) | self._strategy_symbols.symbols
        )

    def _replay_subscription_first(self, subscription: dict[str, object]) -> bool:
        """Return True when a reconnect replay must re-send this subscription first.

        The streams of the catchup's priority symbols and of the symbols that
        running strategies read exactly go first, so their bars resume within
        seconds of a reconnect instead of after the whole paced replay. A broad
        topic prefix would match every symbol and order nothing, so prefixes do
        not count.

        Args:
            subscription: One cached SDK subscription, with a ``symbol`` list.

        Returns:
            True when any of its wire symbols maps to a protected native symbol.
        """
        symbols = subscription.get("symbol")
        if not isinstance(symbols, list):
            return False
        first = self._strategy_symbols.symbols.union(self._valuation_symbols())
        for wire in symbols:
            try:
                native = kraken_websocket_to_native(str(wire))
            except ValueError:
                continue
            if native in first:
                return True
        return False

    def _on_sdk_reconnect_wait(self) -> None:
        """Fence candle completion as soon as the SDK starts waiting to reconnect."""
        self._suspend_candle_synthesis_across_break()
        self._mark_minute_feed_break()

    def _on_sdk_reconnect_attempt(self) -> None:
        """Hook called by the patched SDK reconnect path on every attempt.

        Re-arms the candle aggregator's live epoch FIRST. An SDK-internal
        reconnect is invisible to the liveness watchdog — the socket comes
        back on its own and messages resume, so no stall is ever detected —
        yet the gap is exactly as real, and higher-TF forward-fill would
        carry the pre-gap close straight across it.

        Records the reconnect timestamp and schedules an in-process WS
        restart when more than ``_RECONNECT_LIMIT`` attempts fall inside
        the rolling ``_RECONNECT_WINDOW_S`` window. The publisher process
        itself stays alive; only the WebSocket client is torn down and
        rebuilt via the existing
        ``KrakenExchangeClient.disconnect_websocket`` +
        ``_ensure_ws_connected`` cycle. Per the clean-signal-log rule the
        timestamp deque is cleared after a restart trigger so back-to-back
        storms do not double-fire. A forced restart already in flight is
        not re-scheduled, so a storm cannot spawn overlapping restart
        tasks that race on the same WebSocket client.

        Every attempt — not only the ones that escalate to a restart — opens a
        minute-completion feed break, because the SDK reconnects internally and
        this hook is the only place the publisher learns of it. A minute
        overlapping that window is never asserted and is never retro-filled once
        the socket returns: the resulting hole in the 1m plane is the correct
        record that we were not listening.
        """
        self._on_sdk_reconnect_wait()
        now = time.monotonic()
        self._reconnect_timestamps.append(now)
        cutoff = now - _RECONNECT_WINDOW_S
        recent = [t for t in self._reconnect_timestamps if t >= cutoff]
        if len(recent) >= _RECONNECT_LIMIT:
            if self._force_ws_restart_task is not None and not self._force_ws_restart_task.done():
                return
            logger.error(
                "kraken publisher: {} reconnects in {}s — forcing WS restart",
                len(recent),
                _RECONNECT_WINDOW_S,
            )
            self._reconnect_timestamps.clear()
            self._force_ws_restart_task = asyncio.create_task(self._force_ws_restart())

    async def _force_ws_restart(self) -> None:
        """Tear down the WS client and re-establish via existing lifecycle.

        Uses ``KrakenExchangeClient.disconnect_websocket`` for teardown
        and ``_ensure_ws_connected`` for the rebuild — both are pre-existing
        methods on the exchange client, so no new public surface is
        introduced. A 5-second back-off between disconnect and reconnect
        gives the SDK a moment to settle internal state and gives
        Cloudflare time to release any in-flight 429 tracking against
        the same source IP. The rebuild is skipped when the publisher is
        no longer running so a storm restart that overlaps :meth:`stop`
        cannot re-establish a WebSocket after shutdown has begun.

        Preserve an existing SDK socket during VPN exhaustion. Once the
        slot is empty, let the normal connect path wait in process for a
        public route. Open a minute-completion feed break before teardown.
        """
        async with self._restart_lock:
            client = self._exchange_client
            if client is None:
                return
            if client._ws_client is not None:
                if not self._can_restart_public_ws():
                    return
                self._suspend_candle_synthesis_across_break()
                self._mark_minute_feed_break()
                try:
                    await client.disconnect_websocket()
                except Exception:
                    logger.exception("kraken publisher: disconnect_websocket failed during restart")
                await asyncio.sleep(_FORCE_WS_RESTART_BACKOFF_S)
            if self.running:
                await client._ensure_ws_connected()

    def _can_restart_public_ws(self) -> bool:
        """Leave a waiting SDK client in place during public route exhaustion."""
        return public_egress_pool(get_egress_pool()).has_available(
            exchange=self._get_exchange_name(), traffic_class="public", record_wait=True
        )

    async def stop(self) -> None:
        """Cancel an in-flight forced WS restart, then stop normally.

        The reconnect-storm watchdog schedules ``_force_ws_restart`` as a
        standalone task outside the base recovery-task set; cancel and join
        it here so a restart in progress cannot outlive shutdown or race the
        base teardown.
        """
        task = self._force_ws_restart_task
        if task is not None and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        await super().stop()

    def _check_feed_liveness(self) -> None:
        """Arm the Spot liveness guard only once live consumers exist.

        Startup seeds every higher timeframe from the database before any
        trade subscription is sent, which takes minutes for a wildcard roster.
        Counting that preparation as feed silence restarted an empty socket
        every minute and discarded the warming trade builder. The first check
        after the tick consumer is scheduled rebases both silence clocks;
        later checks keep the unchanged thresholds, so a socket that never
        delivers a message is still recovered.
        """
        if self._tick_consumer_task is None:
            self._startup_liveness_armed = False
            return
        if not self._startup_liveness_armed:
            now = time.monotonic()
            self._last_message_at = now
            self._last_candle_msg_at = now
            self._startup_liveness_armed = True
            return
        super()._check_feed_liveness()

    async def _attempt_liveness_recovery(self, reason: str) -> None:
        """Recover stale market data by forcing a WS restart.

        Args:
            reason: Liveness trigger reason.

        Returns:
            None.
        """
        logger.error("kraken publisher: liveness recovery triggered ({})", reason)
        if self.settings.spot_candle_source == "trade_built" and reason.startswith(
            "no_candles_for_"
        ):
            logger.warning(
                "kraken publisher: skipping candle-only WS restart in trade_built mode; "
                "calculated candles are recovered by trade feed liveness"
            )
            self._mark_candle_liveness_progress()
            return
        await self._force_ws_restart()

    def _get_liveness_recovery_threshold_s(self) -> int:
        """Return the Spot message-silence threshold before recovery fires.

        Returns:
            ``_LIVENESS_RECOVERY_THRESHOLD_S`` seconds.
        """
        return _LIVENESS_RECOVERY_THRESHOLD_S
