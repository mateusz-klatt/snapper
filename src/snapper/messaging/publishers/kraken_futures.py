"""Kraken Futures exchange market data publisher.

This module provides a market data feed publisher for the Kraken Futures
exchange. It streams real-time ticks and trades via Kraken's Futures
WebSocket API, derives 1-minute candles from the live trade stream, and
publishes normalized data to the ZMQ messaging bus.

Kraken Futures has no WebSocket candle channel. The exchange client
aggregates live trades into 1-minute candles; historical and
multi-interval OHLCV still use ``get_ohlcv()`` through REST/CCXT
backfill paths.

Configuration
-------------
Symbols are configured via settings.instruments["kraken_futures"].
The publisher uses public (anonymous) WebSocket connections.
"""

import asyncio
import math
import time
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from functools import partial
from itertools import islice
from time import monotonic
from typing import Any
from typing import Final
from uuid import uuid7

from loguru import logger

from snapper.application.process_manager.process_parameters import PublisherSymbolsParameters
from snapper.application.process_manager.registry import register_process
from snapper.application.process_manager.run_recorder import list_running_strategy_inputs
from snapper.config.settings import AppSettings
from snapper.core.types import ExchangeEnum
from snapper.core.types import MarketDataExchange
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRestartPolicyEnum
from snapper.core.types import ProcessRoleEnum
from snapper.data.models import SymbolMarketDataChannelCapability
from snapper.data.repository import Repository
from snapper.data.repository import Scd2UpsertSpec
from snapper.data.repository import begin_scd2_write
from snapper.data.repository import upsert_scd2
from snapper.data.repository_types import CandleRow
from snapper.infrastructure.exchanges._subscription_health import _SymbolEntry
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)
from snapper.infrastructure.exchanges.kraken_sdk_patches import apply_kraken_futures_pool_routing
from snapper.infrastructure.network.egress_context import _CURRENT_PUBLISHER
from snapper.infrastructure.symbols.functions import get_available_kraken_futures_symbols
from snapper.infrastructure.symbols.functions import kraken_futures_ws_to_native
from snapper.infrastructure.symbols.functions import native_to_kraken_futures_ws
from snapper.infrastructure.symbols.functions import resolve_symbol_public_id
from snapper.messaging.publishers.base import MarketDataPublisherService
from snapper.messaging.publishers.base import _CandleRepairKey
from snapper.messaging.publishers.candle_aggregator import SUPPORTED_SYNTHESIS_TIMEFRAMES
from snapper.messaging.publishers.candle_aggregator import CandleAggregator
from snapper.messaging.publishers.kraken_candle_catchup import CatchupCallbacks
from snapper.messaging.publishers.kraken_candle_catchup import CatchupPolicy
from snapper.messaging.publishers.kraken_candle_catchup import CatchupRepairWindow
from snapper.messaging.publishers.kraken_candle_catchup import KrakenCandleCatchup
from snapper.messaging.publishers.kraken_candle_catchup import complete_repair_windows
from snapper.messaging.publishers.kraken_candle_catchup import repair_read_start
from snapper.messaging.publishers.minute_completion import confirmed_trade_symbols
from snapper.messaging.publishers.minute_completion import live_from_minute
from snapper.messaging.publishers.native_candle_finalizer import window_seconds
from snapper.messaging.schemas.data import SymbolAliasUpdateData
from snapper.messaging.topics.builders import parse_market_topic
from snapper.messaging.topics.builders import system_topic

apply_kraken_futures_pool_routing()

_LIVENESS_RECOVERY_THRESHOLD_S: Final[int] = 60
"""Message-silence threshold (seconds) before Futures liveness recovery fires.

Lowered from the 300 s base default: the Futures trade feed aggregates the
whole perpetuals universe, which trades effectively continuously, so a 60 s
silence reliably indicates a dark feed rather than a quiet market, and a
multi-minute outage is detected and recovered in ~1 minute rather than five."""
_CATCHUP_REPAIR_SOURCE_ROW_LIMIT: Final[int] = 2880
"""Bound a reconciliation expanded to complete enclosing UTC days."""
_STRATEGY_SYMBOL_REFRESH_S: Final[float] = 60.0
_STRATEGY_SYMBOL_FAILURE_RETRY_S: Final[float] = 10.0
_STRATEGY_SYMBOL_READ_TIMEOUT_S: Final[float] = 5.0
_STRATEGY_CATCHUP_PREFIX_LIMIT: Final[int] = 5
_FUTURES_CATCHUP_PRIORITY_SYMBOLS: Final[tuple[str, ...]] = (
    "BTC-USD-PERP",
    "ETH-USD-PERP",
    "SOL-USD-PERP",
    "XRP-USD-PERP",
)
_RUNTIME_CHANNEL_SOURCE: Final[str] = "kraken_futures_publisher_runtime"
_RUNTIME_CHANNEL_REASON: Final[str] = "Learned: trade not confirmed while ticker confirmed"
_RUNTIME_TERMINAL_TRACKER_REASON: Final[str] = "runtime learned trade channel unavailable"


@dataclass(frozen=True)
class _KrakenFuturesStrategySymbols:
    """Native Kraken Futures symbols covered by exact subscriptions or topic prefixes."""

    symbols: frozenset[str] = frozenset()
    prefixes: tuple[str, ...] = ()

    def __contains__(self, symbol: object) -> bool:
        """Match a native symbol on live and Futures-sourced paper candle topics."""
        if not isinstance(symbol, str):
            return False
        return symbol in self.symbols or (
            bool(self.prefixes)
            and (
                f"market.kraken_futures.{symbol}.candles.".startswith(self.prefixes)
                or f"market.paper.kraken_futures.{symbol}.candles.".startswith(self.prefixes)
            )
        )


@register_process(
    "kraken_futures_feed_publisher",
    description="Kraken Futures market data feed publisher",
    priority=20,
    role=ProcessRoleEnum.CORE,
    restart_policy=ProcessRestartPolicyEnum.ALWAYS,
    tags=("market-data", "publisher", "kraken_futures"),
    parameters_model=PublisherSymbolsParameters,
    enabled=True,
    mode=ProcessModeEnum.THREAD,
)
class KrakenFuturesMarketDataPublisher(MarketDataPublisherService[KrakenFuturesExchangeClient]):
    """Kraken Futures exchange market data publisher.

    Streams real-time market data from Kraken Futures WebSocket API and
    publishes normalized messages to ZMQ. Handles symbol conversion between
    native format (BTC-USD-PERP) and Kraken Futures product IDs (PF_XBTUSD).

    Topics Published:
        - market.kraken_futures.{instrument}.ticks
        - market.kraken_futures.{instrument}.trades
        - market.kraken_futures.{instrument}.candles.1m
        - system.heartbeats.feed.kraken_futures

    Attributes:
        Inherits all attributes from MarketDataPublisherService.
    """

    def __init__(self, symbols: list[str]) -> None:
        """Initialize Kraken Futures publisher runtime-learning and catchup state.

        Args:
            symbols: Native symbols selected for this publisher process.
        """
        super().__init__(symbols)
        self._trade_confirmed_products: set[str] = set()
        self._startup_liveness_armed = False
        self._candle_catchup: KrakenCandleCatchup | None = None
        self._strategy_symbols = _KrakenFuturesStrategySymbols()
        self._strategy_symbol_refresh_at = -math.inf
        self._strategy_symbol_refresh_task: asyncio.Task[None] | None = None
        self._strategy_symbol_read_failed = False

    @staticmethod
    def get_default_parameters(settings: AppSettings) -> dict[str, Any]:
        """Get default parameters from settings.

        Args:
            settings: Application settings with instruments config.

        Returns:
            Dictionary with symbols list for Kraken Futures.
        """
        instruments = settings.instruments
        return {
            "symbols": instruments.get(ExchangeEnum.KRAKEN_FUTURES, []),
        }

    def _create_exchange_client(self) -> KrakenFuturesExchangeClient:
        """Create anonymous Kraken Futures client for public data.

        Returns:
            Configured KrakenFuturesExchangeClient (no API keys needed).
        """
        client = KrakenFuturesExchangeClient()
        if self.settings.kraken_quote_funding_capture_enabled is True:
            client.enable_quote_funding_capture()
        return client

    def _get_exchange_name(self) -> MarketDataExchange:
        """Get exchange identifier.

        Returns:
            "kraken_futures" exchange name.
        """
        return ExchangeEnum.KRAKEN_FUTURES

    def _candle_source_for(self, timeframe: str) -> str:
        """Kraken futures builds its 1m bars from the live trade stream.

        Args:
            timeframe: The candle timeframe label.

        Returns:
            ``calculated`` — these 1m bars are Snapper-computed (via
            ``TradeCandleBuilder``), not venue-precomputed OHLC.
        """
        return "calculated"

    def _supports_minute_completion(self) -> bool:
        """Kraken Futures perpetuals never close, so a tradeless minute is true.

        The venue has no WebSocket candle channel at all: every 1m bar here is
        built from the live trade stream, so an instrument with no fill in a
        minute simply has no row. There is no session calendar to make that
        ambiguous, which is exactly what makes a flat carried-close bar for an
        observed tradeless minute an observation rather than a guess.

        Returns:
            ``True``.
        """
        return True

    def _allow_unknown_catchup_statistics(self) -> bool:
        """Kraken Futures Charts 1m history omits VWAP and trade counts."""
        return True

    def _configure_candle_grid(self, aggregator: CandleAggregator) -> None:
        """Require a full minute grid for higher-TF bars once minute completion is on.

        Kraken Futures has bounded Charts REST catchup for lost minutes, so any
        window missing an interior minute fails closed instead of publishing a
        truncated bar and is rebuilt once every minute commits to storage.

        Args:
            aggregator: The freshly built aggregator.
        """
        aggregator.require_full_grid(self._trade_minute_is_live, self._minute_grid_active)

    def _minute_grid_active(self) -> bool:
        """Return whether minute completion is active and producing flat bars."""
        return self._minute_emitter is not None and self._minute_completion_active()

    def _trade_minute_is_live(self, symbol: str, minute_ts: int) -> bool:
        """Return whether a Futures symbol's trade stream was live for the whole minute.

        Args:
            symbol: Native Kraken Futures symbol.
            minute_ts: UNIX start of the minute.

        Returns:
            True when the trade subscription entered its live stretch before ``minute_ts``.
        """
        client = self._exchange_client
        if client is None:
            return False
        try:
            product = native_to_kraken_futures_ws(symbol)
        except ValueError:
            return False
        since = client.trade_live_since(product)
        return since is not None and minute_ts >= live_from_minute(since)

    def _confirmed_trade_roster(self) -> dict[str, int]:
        """Return Futures symbols whose ``trade`` subscription is confirmed now.

        Returns:
            Live native Futures symbols mapped to the first whole minute their
            current live stretch covers; empty before the client exists.
        """
        client = self._exchange_client
        if client is None:
            return {}
        return confirmed_trade_symbols(
            client.subscription_health_snapshot(), kraken_futures_ws_to_native
        )

    async def start(self) -> None:
        """Start the publisher within a connector-registration context.

        Stamps ``_CURRENT_PUBLISHER`` so the patched
        ``kraken.futures.websocket.connect`` shim reads
        ``_get_exchange_name()`` ("kraken_futures") when reserving an
        egress-pool route. This lets ``egress_pool``'s
        ``allowed_exchanges`` filter pin Futures to a specific tunnel
        (e.g. alongside Equities) without affecting Spot.

        Without this override the shim falls back to the legacy
        hardcoded ``"kraken"`` tag — pool routing still works, but
        routes pinned to ``["kraken_futures"]`` would silently
        reject every Futures reservation and force fallback to a
        wildcard tunnel.

        The token is reset in ``finally`` so the ContextVar does not
        leak across publisher restarts.
        """
        token = _CURRENT_PUBLISHER.set(self)
        self._startup_liveness_armed = False
        try:
            await super().start()
        finally:
            _CURRENT_PUBLISHER.reset(token)

    def _validate_symbols(self, symbols: list[str]) -> list[str]:
        """Validate and filter symbols for Kraken Futures.

        Converts symbols to Kraken Futures WS format to validate them.
        Invalid symbols are logged and skipped.

        Wildcard handling: when the caller passes ``["*"]``, the
        method expands to every native Kraken Futures symbol currently
        loaded by the symbol mapper. Kraken Futures' WS has no
        server-side wildcard token (unlike Kraken spot), so expansion
        happens client-side and the resulting list is then chunk-
        subscribed by :meth:`KrakenFuturesExchangeClient._subscribe_in_chunks`.

        Args:
            symbols: Input symbols in native format, or ``["*"]`` to
                subscribe to every available futures symbol.

        Returns:
            Valid symbols that can be streamed from Kraken Futures.
        """
        if symbols == ["*"]:
            expanded = get_available_kraken_futures_symbols()
            logger.info(
                f"KrakenFuturesMarketDataPublisher: wildcard expansion -> "
                f"{len(expanded)} futures symbols"
            )
            return expanded
        native_symbols: list[str] = []
        seen_symbols: set[str] = set()
        for symbol in symbols:
            try:
                native_to_kraken_futures_ws(symbol)
            except ValueError:
                logger.warning(
                    f"KrakenFuturesMarketDataPublisher: Skipping unknown native symbol {symbol}"
                )
                continue
            if symbol in seen_symbols:
                continue
            seen_symbols.add(symbol)
            native_symbols.append(symbol)
        return native_symbols

    def _symbols_for_trade_loop(self, symbols: list[str]) -> list[str]:
        """Filter Kraken Futures trade subscriptions by channel capability.

        Args:
            symbols: Symbol-level market-data universe selected for this
                publisher instance.

        Returns:
            Symbols whose ``trade`` channel is currently allowed.
        """
        allowed = set(get_available_kraken_futures_symbols(channel="trade"))
        return [symbol for symbol in symbols if symbol in allowed]

    def _invalidate_symbol_cache(self) -> None:
        """Refresh mapper caches and re-probe newly allowed trade symbols."""
        super()._invalidate_symbol_cache()
        if not self.running:
            return
        task = asyncio.create_task(self._reprobe_trade_symbols())
        task.add_done_callback(self._log_reprobe_task_result)

    @staticmethod
    def _log_reprobe_task_result(task: asyncio.Task[None]) -> None:
        """Log an unexpected re-probe task failure.

        Args:
            task: Completed async task.

        Returns:
            None.
        """
        try:
            task.result()
        except asyncio.CancelledError:
            return
        except Exception as exc:
            logger.warning("Kraken Futures trade re-probe task failed: {}", exc)

    async def _reprobe_trade_symbols(self) -> None:
        """Re-subscribe trade products whose channel capability reopened."""
        client = self._exchange_client
        if client is None:
            return
        reprobed = 0
        for symbol in self._symbols_for_trade_loop(self.symbols):
            try:
                product = native_to_kraken_futures_ws(symbol)
            except ValueError:
                continue
            if await client.reprobe_public_subscription("trade", product):
                reprobed += 1
        if reprobed:
            logger.info("Kraken Futures re-probed {} trade subscription(s)", reprobed)

    async def _after_feed_health_snapshot(
        self, snapshot: dict[tuple[str, str], _SymbolEntry]
    ) -> None:
        """Learn unsupported trade channels from stable subscription failures.

        Args:
            snapshot: Point-in-time subscription-health entries.

        Returns:
            None.
        """
        self._record_trade_confirmations(snapshot)
        client = self._exchange_client
        repository = self.repository
        if client is None or repository is None:
            return
        learned = False
        for entry in snapshot.values():
            if not self._should_learn_trade_channel_false(
                entry,
                snapshot,
                entry.symbol in self._trade_confirmed_products,
            ):
                continue
            try:
                native_symbol = kraken_futures_ws_to_native(entry.symbol)
                persisted = await self._persist_runtime_trade_channel_false(
                    repository,
                    native_symbol,
                )
            except Exception as exc:
                logger.warning(
                    "Kraken Futures runtime trade capability learning failed for {}: {}",
                    entry.symbol,
                    exc,
                )
                continue
            if not persisted:
                continue
            client.suppress_public_subscription(
                "trade",
                entry.symbol,
                _RUNTIME_TERMINAL_TRACKER_REASON,
            )
            learned = True
        if learned:
            await self._broadcast_runtime_capability_invalidation()

    def _record_trade_confirmations(self, snapshot: dict[tuple[str, str], _SymbolEntry]) -> None:
        """Record trade products that have confirmed in this publisher process.

        Args:
            snapshot: Point-in-time subscription-health entries.

        Returns:
            None.
        """
        for entry in snapshot.values():
            if entry.channel != "trade":
                continue
            if (
                entry.status == "confirmed"
                or entry.last_seen_data_at is not None
                or entry.ever_seen_data
                or entry.ever_confirmed
            ):
                self._trade_confirmed_products.add(entry.symbol)

    @staticmethod
    def _should_learn_trade_channel_false(
        entry: _SymbolEntry,
        snapshot: dict[tuple[str, str], _SymbolEntry],
        trade_confirmed_since_start: bool,
    ) -> bool:
        """Return True when a failed trade entry is safe to persist as false."""
        if entry.ever_confirmed or trade_confirmed_since_start:
            return False
        if entry.channel != "trade":
            return False
        if entry.status != "failed" or entry.last_error != "retry budget exhausted":
            return False
        if entry.slow_retry_count < 1:
            return False
        ticker = snapshot.get(("ticker", entry.symbol))
        return (
            ticker is not None
            and ticker.status == "confirmed"
            and ticker.last_seen_data_at is not None
        )

    async def _persist_runtime_trade_channel_false(
        self,
        repository: Repository,
        native_symbol: str,
    ) -> bool:
        """Persist or confirm a runtime-learned ``trade=False`` channel row.

        Args:
            repository: Async repository used by the publisher.
            native_symbol: Snapper native symbol for the failed product.

        Returns:
            True when the row exists or was written, False when the symbol
            identity cannot be resolved.
        """
        now = datetime.now(UTC)
        symbol_public_id = await resolve_symbol_public_id(repository, native_symbol, now)
        if symbol_public_id is None:
            logger.warning(
                "Kraken Futures runtime trade learning skipped unresolved symbol {}",
                native_symbol,
            )
            return False

        def _decide(
            existing: SymbolMarketDataChannelCapability | None,
        ) -> Mapping[str, object] | None:
            if (
                existing is not None
                and existing.can_market_data is False
                and (
                    existing.source != _RUNTIME_CHANNEL_SOURCE
                    or existing.reason == _RUNTIME_CHANNEL_REASON
                )
            ):
                return None
            return {
                "symbol_public_id": symbol_public_id,
                "exchange": ExchangeEnum.KRAKEN_FUTURES,
                "channel": "trade",
                "can_market_data": False,
                "source": _RUNTIME_CHANNEL_SOURCE,
                "reason": _RUNTIME_CHANNEL_REASON,
                "created_at": existing.created_at if existing is not None else now,
                "session_id": self._tracker.session_id,
                "sequence_id": self._tracker.next_sequence("channel_capabilities"),
            }

        async with repository.session() as session:
            await begin_scd2_write(session)
            result = await upsert_scd2(
                session,
                Scd2UpsertSpec(
                    model=SymbolMarketDataChannelCapability,
                    match_filters=[
                        SymbolMarketDataChannelCapability.symbol_public_id == symbol_public_id,
                        SymbolMarketDataChannelCapability.exchange == ExchangeEnum.KRAKEN_FUTURES,
                        SymbolMarketDataChannelCapability.channel == "trade",
                    ],
                    bus_time=now,
                    decide=_decide,
                ),
            )
            if result.outcome != "unchanged":
                await session.commit()
                logger.info(
                    "Kraken Futures learned trade channel unavailable for {}",
                    native_symbol,
                )
        return True

    async def _broadcast_runtime_capability_invalidation(self) -> None:
        """Broadcast the existing symbol-cache invalidation topic."""
        self._invalidate_symbol_cache()
        publisher = self.msg_publisher
        if publisher is None:
            return
        topic = system_topic("symbol_aliases")
        envelope = SymbolAliasUpdateData(
            public_id=str(uuid7()),
            timestamp=datetime.now(UTC),
            session_id=publisher.tracker.session_id,
            sequence_id=publisher.tracker.next_sequence(topic),
        )
        await publisher.send(topic, envelope)

    def _get_max_symbols_per_connection(self) -> int:
        """Get Kraken Futures WebSocket symbol limit.

        Returns:
            0 (unlimited) — Kraken Futures WS does not document a per-connection limit.
        """
        return 0

    def _feed_break_resume_at(self) -> datetime:
        """Resume at the next whole minute because a break discards its partial minute."""
        return super()._feed_break_resume_at() + timedelta(minutes=1)

    def _mark_trade_replay_pending(self) -> None:
        """Require fresh trade subscribe ACKs across a socket break or rebuild."""
        client = self._exchange_client
        if client is None:
            return
        trade_products = [
            product
            for (channel, product) in client.subscription_health_snapshot()
            if channel == "trade"
        ]
        if trade_products:
            client.await_trade_replay(trade_products)

    def _suspend_candle_synthesis_across_break(self) -> None:
        """Void interrupted higher-TF buckets, reset partial 1m state, and trigger catchup."""
        super()._suspend_candle_synthesis_across_break()
        client = self._exchange_client
        if client is not None:
            client.reset_trade_candle_epoch()
        self._request_candle_catchup()

    def _on_sdk_reconnect_wait(self) -> None:
        """Fence candle synthesis and minute completion when the SDK starts reconnecting."""
        self._mark_trade_replay_pending()
        self._suspend_candle_synthesis_across_break()
        self._mark_minute_feed_break()

    def _request_candle_catchup(self) -> None:
        """Wake the bounded Futures catchup worker after a feed break or recovery."""
        if self._candle_catchup is not None:
            self._candle_catchup.request()

    def _recover_voided_candle_windows(self, voided: list[_CandleRepairKey]) -> None:
        """Queue voided higher-TF windows for repair once Charts catchup fills their minutes.

        Args:
            voided: Windows the live aggregator can no longer emit as complete.
        """
        policy = self._persist_policy
        eligible: list[_CandleRepairKey] = []
        for key in voided:
            if not self._has_futures_history_identity(key.symbol):
                continue
            if policy is not None and not policy.should_persist(
                ExchangeEnum.KRAKEN_FUTURES, "candles", key.symbol
            ):
                continue
            eligible.append(key)
        self._schedule_voided_candle_recoveries(eligible)

    @staticmethod
    def _has_futures_history_identity(symbol: str) -> bool:
        """Return whether ``symbol`` maps to a valid Kraken Futures product identifier."""
        try:
            native_to_kraken_futures_ws(symbol)
        except ValueError:
            return False
        return True

    def _candle_repair_key_protected(self, key: _CandleRepairKey) -> bool:
        """Protect strategy symbols and core Futures perpetuals from queue eviction."""
        return (
            key.symbol in self._strategy_symbols or key.symbol in _FUTURES_CATCHUP_PRIORITY_SYMBOLS
        )

    def _candle_repair_priority_symbols(self) -> _KrakenFuturesStrategySymbols | None:
        """Expose cached Futures strategy subscriptions and refresh when repairs are pending."""
        if self.running and (
            self._strategy_symbol_read_failed
            or not self._pending_candle_repairs.keys().isdisjoint(self._voided_candle_windows)
        ):
            retry_at = self._request_strategy_symbol_refresh()
            if self._strategy_symbol_read_failed:
                self._next_candle_repair_at = min(self._next_candle_repair_at, retry_at)
        return self._strategy_symbols

    def _request_strategy_symbol_refresh(self, *, force: bool = False) -> float:
        """Schedule one bounded Futures strategy-input lookup at a time."""
        now = monotonic()
        task = self._strategy_symbol_refresh_task
        if task is not None and not task.done():
            return math.inf
        if not force and now < self._strategy_symbol_refresh_at:
            return self._strategy_symbol_refresh_at
        self._strategy_symbol_refresh_at = now + _STRATEGY_SYMBOL_REFRESH_S
        task = asyncio.create_task(self._refresh_strategy_symbols())
        self._strategy_symbol_refresh_task = task
        self._recovery_tasks.add(task)
        task.add_done_callback(self._recovery_tasks.discard)
        return math.inf

    def _refresh_catchup_strategy_symbols(self) -> asyncio.Task[None] | None:
        """Refresh Futures strategy symbols on reconnect catchup."""
        if not self.running:
            return None
        self._request_strategy_symbol_refresh(force=True)
        return self._strategy_symbol_refresh_task

    async def _refresh_strategy_symbols(self) -> None:
        """Reload running Futures strategy input symbols from the repository."""
        try:
            async with asyncio.timeout(_STRATEGY_SYMBOL_READ_TIMEOUT_S):
                topics = await list_running_strategy_inputs(self._require_repository())
            symbols = frozenset(
                parsed.instrument
                for topic in topics
                if (parsed := parse_market_topic(topic)) is not None
                and (parsed.source_exchange or parsed.exchange) == ExchangeEnum.KRAKEN_FUTURES
            )
            prefixes = tuple(sorted(topic for topic in topics if topic.endswith(".")))
            refreshed = _KrakenFuturesStrategySymbols(symbols, prefixes)
            if refreshed != self._strategy_symbols:
                self._strategy_symbols = refreshed
                self._reclassify_candle_repair_protection()
            self._strategy_symbol_read_failed = False
        except Exception as error:
            self._strategy_symbol_refresh_at = monotonic() + _STRATEGY_SYMBOL_FAILURE_RETRY_S
            if not self._strategy_symbol_read_failed:
                logger.warning(
                    "Kraken Futures candle recovery strategy lookup failed ({})",
                    type(error).__name__,
                )
            self._strategy_symbol_read_failed = True
            self._candle_repair_event.set()

    def _catchup_strategy_priority(
        self, symbols: list[str], configured: tuple[str, ...]
    ) -> list[str]:
        """Prioritize exact Futures strategy symbols plus bounded prefix matches."""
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

    def _catchup_symbols(self, subscribed: list[str]) -> list[str]:
        """Resolve subscribed Futures symbols eligible for candle persistence and catchup."""
        policy = self._persist_policy
        if policy is None:
            roster = get_available_kraken_futures_symbols() if "*" in subscribed else subscribed
            return sorted(filter(self._has_futures_history_identity, set(roster)))
        selected = {
            symbol
            for exchange, symbol in policy.iter_persisted_instruments("candles")
            if exchange == ExchangeEnum.KRAKEN_FUTURES
        }
        if "*" in selected:
            selected = set(get_available_kraken_futures_symbols())
        return sorted(
            symbol
            for symbol in selected
            if ("*" in subscribed or symbol in subscribed)
            and policy.should_persist(ExchangeEnum.KRAKEN_FUTURES, "candles", symbol)
            and self._has_futures_history_identity(symbol)
        )

    async def _reconcile_catchup_repairs(
        self, symbol: str, start: datetime, end: datetime, changed: frozenset[datetime]
    ) -> None:
        """Schedule historical-only higher-TF repairs once full Futures minute grids commit."""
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
            ExchangeEnum.KRAKEN_FUTURES,
            now,
            limit=_CATCHUP_REPAIR_SOURCE_ROW_LIMIT,
            order="asc",
        )
        windows = complete_repair_windows(
            rows, start, end, timeframes, allow_unknown_statistics=True
        )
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
        """Return unchanged higher-TF windows whose stored row already matches its 1m sources."""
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
                ExchangeEnum.KRAKEN_FUTURES,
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
        """Compare a stored higher-TF row against the exact 1m grid including null provenance."""
        if persisted["source"] != "synthesized":
            return True
        window_end = window.begin + timedelta(seconds=window_seconds(window.timeframe))
        repair_aggregator = CandleAggregator(
            [window.timeframe], live_epoch=window.begin, forward_fill=True
        )
        constituents = [source_by_minute[minute] for minute in sorted(window.minutes)]
        for row in constituents:
            repair_aggregator.fold(self._candle_update_from_row(row, symbol))
        vwap_unknown = any(row["vwap"] is None and row["volume"] > 0 for row in constituents)
        trades_unknown = any(row["trades"] is None for row in constituents)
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
                None if vwap_unknown else candidate.vwap,
                None if trades_unknown else candidate.trades,
            )
            for timeframe, candidate in repair_aggregator.flush(window_end)
        )

    async def _start_extra_background_tasks(
        self, symbols_to_subscribe: list[str]
    ) -> list[asyncio.Task[None]]:
        """Start bounded Kraken Futures Charts 1m catchup alongside live ingestion."""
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
                strategy_priority=self._catchup_strategy_priority,
                refresh_strategy=self._refresh_catchup_strategy_symbols,
            ),
            CatchupPolicy(
                priority_symbols=_FUTURES_CATCHUP_PRIORITY_SYMBOLS,
                allow_unknown_statistics=True,
                notify_unchanged=True,
            ),
        )
        return [asyncio.create_task(self._candle_catchup.run())]

    def _check_feed_liveness(self) -> None:
        """Arm the Futures liveness guard only once live consumers exist.

        Startup seeds higher timeframes from storage before live tick and trade
        consumers are scheduled. Counting seed duration as feed silence triggered
        a 60 s liveness recovery immediately after restart and purged every
        seeded 1h/4h/1d bucket across all contracts (#1098).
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
        """Recover stale market data by rebuilding only the public WS client.

        Fences candle synthesis and minute completion, resets partial 1m state,
        keeps the REST catchup pool alive via :meth:`disconnect_websocket`, and
        triggers catchup once the socket rebuilds.

        Args:
            reason: Liveness trigger reason for log context.

        Returns:
            None.
        """
        logger.error("kraken_futures publisher: liveness recovery triggered ({})", reason)
        self._mark_trade_replay_pending()
        self._suspend_candle_synthesis_across_break()
        self._mark_minute_feed_break()
        client = self._exchange_client
        if client is not None:
            await client.disconnect_websocket()
            await client._ensure_ws_connected()

    def _get_liveness_recovery_threshold_s(self) -> int:
        """Return the Futures message-silence threshold before recovery fires.

        Returns:
            ``_LIVENESS_RECOVERY_THRESHOLD_S`` seconds.
        """
        return _LIVENESS_RECOVERY_THRESHOLD_S
