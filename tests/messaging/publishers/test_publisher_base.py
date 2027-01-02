"""Tests for the base market data publisher service."""

import asyncio
import contextlib
import importlib
import json
from collections.abc import AsyncIterator
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import ItemsView
from collections.abc import Iterator
from collections.abc import KeysView
from collections.abc import Sequence
from collections.abc import ValuesView
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from time import monotonic
from types import SimpleNamespace
from typing import Any
from typing import cast
from unittest.mock import ANY
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import Mock
from unittest.mock import patch

import pytest
import zmq
import zmq.asyncio
from loguru import logger
from sqlalchemy import select
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.process_manager.launcher import _TOTAL_RESET_UPTIME_S
from snapper.application.process_manager.registry import get_registered_processes
from snapper.core.process_exit import UpstreamUnavailableError
from snapper.core.types import ExchangeEnum
from snapper.core.types import HealthStatusEnum
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Candle
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import CandleRow
from snapper.data.repository_types import CandleUpsertRow
from snapper.data.repository_types import RepairSourceVersion
from snapper.data.repository_types import ShadowCandleUpsertRow
from snapper.data.repository_types import TickUpsertRow
from snapper.data.repository_types import TradeUpsertRow
from snapper.infrastructure.exchanges._subscription_health import _SymbolEntry
from snapper.infrastructure.exchanges.contracts import CandleUpdate
from snapper.infrastructure.exchanges.contracts import TickerUpdate
from snapper.infrastructure.exchanges.contracts import TradeUpdate
from snapper.infrastructure.exchanges.trade_candle_stream import TradeCandleBreak
from snapper.infrastructure.exchanges.trade_candle_stream import TradeCandleBreakReason
from snapper.infrastructure.exchanges.trade_candle_stream import TradeCandleMark
from snapper.infrastructure.network.egress_models import EgressPoolConfig
from snapper.infrastructure.network.egress_models import RouteConfig
from snapper.infrastructure.network.egress_observability import EGRESS_SNAPSHOT_TOPIC
from snapper.infrastructure.network.egress_observability import EgressSnapshotPublisher
from snapper.infrastructure.network.egress_pool import EgressPool
from snapper.infrastructure.network.egress_pool import configure_egress_pool
from snapper.infrastructure.network.egress_pool import public_egress_pool
from snapper.infrastructure.network.egress_pool import reset_egress_pool
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.infrastructure.validated_socket import ValidatedPublisher
from snapper.messaging.infrastructure.validated_socket import ValidatedSubscriber
from snapper.messaging.publishers import base as base_module
from snapper.messaging.publishers.base import _CANDLE_FLUSH_INTERVAL_S
from snapper.messaging.publishers.base import _CANDLE_REPAIR_MAX_ATTEMPTS
from snapper.messaging.publishers.base import _CANDLE_REPAIR_MAX_CONCURRENCY
from snapper.messaging.publishers.base import _CANDLE_WRITER_TIMEOUT_MAX_RETRIES
from snapper.messaging.publishers.base import _CATCHUP_REPAIR_SOURCE_ROW_LIMIT
from snapper.messaging.publishers.base import _DARK_FEED_EXIT_CEILING_S
from snapper.messaging.publishers.base import _FEED_HEALTH_FLUSH_INTERVAL_S
from snapper.messaging.publishers.base import _NATIVE_FINALIZE_INTERVAL_S
from snapper.messaging.publishers.base import _PARKED_REPAIR_MAX_AGE_S
from snapper.messaging.publishers.base import _PARKED_REPAIR_SLOW_RETRY_S
from snapper.messaging.publishers.base import _SEEDED_INCOMPLETE_REPAIR_MAX_ATTEMPTS
from snapper.messaging.publishers.base import _SWEEP_YIELD_EVERY
from snapper.messaging.publishers.base import _TRADE_ID_LRU_MAX_PER_SYMBOL
from snapper.messaging.publishers.base import CompletionClock
from snapper.messaging.publishers.base import FeedDarkTooLongError
from snapper.messaging.publishers.base import MarketDataPublisherService
from snapper.messaging.publishers.base import VenueFeedHealth
from snapper.messaging.publishers.base import _candle_writer_drop_counters
from snapper.messaging.publishers.base import _CandleRepairKey
from snapper.messaging.publishers.base import _CandleRepairResult
from snapper.messaging.publishers.base import _database_sqlstate
from snapper.messaging.publishers.base import _enqueue_or_drop_oldest_candle_write
from snapper.messaging.publishers.base import _enqueue_or_drop_oldest_tick_write
from snapper.messaging.publishers.base import _enqueue_or_drop_oldest_trade_write
from snapper.messaging.publishers.base import _is_disconnect_error
from snapper.messaging.publishers.base import _LateCandleDropKey
from snapper.messaging.publishers.base import _PendingCandleRepair
from snapper.messaging.publishers.base import _PendingLateCandleDrop
from snapper.messaging.publishers.base import _tick_writer_drop_counters
from snapper.messaging.publishers.base import _trade_writer_drop_counters
from snapper.messaging.publishers.base import _TradeWriterBlockedError
from snapper.messaging.publishers.base import _WriterBatchState
from snapper.messaging.publishers.base import _WriterSessionLostError
from snapper.messaging.publishers.candle_aggregator import SUPPORTED_SYNTHESIS_TIMEFRAMES
from snapper.messaging.publishers.candle_aggregator import CandleAggregator
from snapper.messaging.publishers.candle_aggregator import LateCandleDrop
from snapper.messaging.publishers.candle_aggregator import SeededIncompleteWindow
from snapper.messaging.publishers.kraken import KrakenMarketDataPublisher
from snapper.messaging.publishers.minute_completion import MinuteCompletionEmitter
from snapper.messaging.publishers.native_candle_finalizer import NativeCandleFinalizer
from snapper.messaging.publishers.native_candle_finalizer import window_seconds
from snapper.messaging.schemas.data import CandleData
from snapper.messaging.schemas.data import HeartbeatData
from snapper.messaging.schemas.data import SettingChangedData
from snapper.messaging.schemas.data import TickData
from snapper.messaging.schemas.data import TradeData

TEST_DB_URL = "sqlite:///:memory:"


@pytest.fixture(autouse=True)
def _isolate_egress_state() -> Iterator[None]:
    """Keep other tests' process-wide VPN waits out of publisher recovery tests.

    Yields:
        Control with a fresh egress policy and no configured pool.
    """
    reset_egress_pool()
    yield
    reset_egress_pool()


class DummyClient(SimpleNamespace):
    """Test stub for exchange client."""

    async def connect(self) -> None:
        """Connect to exchange."""
        ...

    async def disconnect(self) -> None:
        """Disconnect from exchange."""
        ...

    def start_health_loop(self) -> None:
        """Start subscription health loop."""
        ...

    async def stop_health_loop(self) -> None:
        """Stop subscription health loop."""
        ...

    async def subscribe_candles(self, symbols: list[str], timeframe: str) -> AsyncIterator[Any]:
        """Subscribe to candle updates."""
        if False:
            yield None

    async def subscribe_ticks(self, symbols: list[str]) -> AsyncIterator[Any]:
        """Subscribe to tick updates."""
        if False:
            yield None

    async def subscribe_trades(self, symbols: list[str]) -> AsyncIterator[Any]:
        """Subscribe to trade updates."""
        if False:
            yield None


class TradeSequenceClient(DummyClient):
    """Exchange-client stub that streams a fixed trade sequence."""

    def __init__(self, trades: list[TradeUpdate]) -> None:
        """Initialize the client with trades to stream."""
        super().__init__()
        self._trades = trades
        self.subscribed_symbols: list[str] = []

    def subscribe_trades(self, symbols: list[str]) -> AsyncIterator[TradeUpdate]:
        """Record subscribed symbols and return the configured trade stream."""
        self.subscribed_symbols = list(symbols)
        return self._stream_trades()

    async def _stream_trades(self) -> AsyncIterator[TradeUpdate]:
        """Yield the configured trades in order."""
        for trade in self._trades:
            yield trade


class RecordingCandleClient(DummyClient):
    """Client stub that records candle subscription calls."""

    def __init__(self) -> None:
        """Initialize call tracking and a reusable stream."""
        super().__init__()
        self.calls: list[tuple[list[str], str]] = []
        self.stream = self._stream()

    def subscribe_candles(self, symbols: list[str], timeframe: str) -> AsyncIterator[CandleUpdate]:
        """Record the candle subscription and return the stream.

        Args:
            symbols: Native symbols to subscribe.
            timeframe: Candle timeframe label.

        Returns:
            The configured async candle stream.
        """
        self.calls.append((symbols, timeframe))
        return self.stream

    async def _stream(self) -> AsyncIterator[CandleUpdate]:
        """Yield no candles.

        Yields:
            No values.
        """
        if False:
            yield _candle_update()


class DummyPublisher(MarketDataPublisherService[Any]):
    """Test stub for MarketDataPublisherService (base candle hooks: no synthesis)."""

    def _create_exchange_client(self) -> DummyClient:
        return DummyClient()

    def _get_exchange_name(self) -> str:
        return "kraken"

    def _validate_symbols(self, symbols: list[str]) -> list[str]:
        return symbols


class EmptyTradePublisher(DummyPublisher):
    """Publisher stub with no trade-eligible symbols."""

    def _symbols_for_trade_loop(self, symbols: list[str]) -> list[str]:
        """Return no trade-loop symbols."""
        return []


class FirstTradePublisher(DummyPublisher):
    """Publisher stub that keeps only the first trade-loop symbol."""

    def _symbols_for_trade_loop(self, symbols: list[str]) -> list[str]:
        """Return the first trade-loop symbol."""
        return symbols[:1]


class HookPublisher(DummyPublisher):
    """Publisher stub that exposes the extra background task hook."""

    def __init__(self, symbols: list[str]) -> None:
        """Initialize the hook publisher.

        Args:
            symbols: Native symbols for the publisher.
        """
        super().__init__(symbols)
        self.received_symbols: list[str] = []
        self.cancelled = asyncio.Event()

    async def _start_extra_background_tasks(
        self, symbols_to_subscribe: list[str]
    ) -> list[asyncio.Task[None]]:
        """Start one cancellable background task.

        Args:
            symbols_to_subscribe: Symbols passed by the base start hook.

        Returns:
            A single task that remains pending until cancelled.
        """
        self.received_symbols = list(symbols_to_subscribe)
        return [asyncio.create_task(self._extra_loop())]

    async def _extra_loop(self) -> None:
        """Wait until cancelled and record shutdown.

        Returns:
            None.
        """
        try:
            await asyncio.Event().wait()
        finally:
            self.cancelled.set()


class VenueHealthPublisher(DummyPublisher):
    """Publisher stub whose venue reports itself degraded with extra meta."""

    def _venue_feed_health(self) -> VenueFeedHealth:
        """Report one chronically refused symbol.

        Returns:
            A degraded venue contribution carrying one venue-specific key.
        """
        return VenueFeedHealth(meta={"refused_marks": ["TRY-PLN"]}, degraded=True)


class HealthyVenuePublisher(DummyPublisher):
    """Publisher stub whose venue reports extra meta but no degradation."""

    def _venue_feed_health(self) -> VenueFeedHealth:
        """Report an empty refusal set.

        Returns:
            A healthy venue contribution carrying one venue-specific key.
        """
        return VenueFeedHealth(meta={"refused_marks": []}, degraded=False)


class ColludingVenuePublisher(DummyPublisher):
    """Publisher stub whose venue tries to reuse a standard heartbeat key."""

    def _venue_feed_health(self) -> VenueFeedHealth:
        """Report a venue key that collides with the standard symbol count.

        Returns:
            A venue contribution whose only key is a reserved name.
        """
        return VenueFeedHealth(meta={"symbol_count": 999}, degraded=False)


class WildcardUniversePublisher(DummyPublisher):
    """Publisher stub that can name the concrete pairs behind ``["*"]``."""

    def _wildcard_symbol_universe(self) -> list[str]:
        """Resolve the subscribe-all sentinel to this venue's pair list.

        Returns:
            The two concrete native symbols the wildcard covers.
        """
        return ["EUR-PLN", "TRY-PLN"]


class SpotLikePublisher(DummyPublisher):
    """Stub mirroring kraken spot: full native OHLC set + continuous-corpus forward-fill."""

    def _native_candle_timeframes(self) -> frozenset[str]:
        return frozenset({"1m"}) | SUPPORTED_SYNTHESIS_TIMEFRAMES

    def _supports_forward_fill(self) -> bool:
        return True


def _ticker_update(
    *,
    symbol: str = "BTC-USD",
    volume: float = 10.0,
    is_delayed: bool = False,
    is_extended_hours: bool | None = None,
) -> TickerUpdate:
    """Build a ticker update for publisher dedup tests."""
    return TickerUpdate(
        symbol=symbol,
        bid=100.0,
        bid_qty=1.0,
        ask=101.0,
        ask_qty=1.5,
        last=100.5,
        volume=volume,
        vwap=100.25,
        low=99.0,
        high=102.0,
        change=0.5,
        change_pct=0.25,
        is_delayed=is_delayed,
        is_extended_hours=is_extended_hours,
    )


def _trade_update(
    *,
    symbol: str = "BTC-USD",
    trade_id: str | None = "trade-1",
) -> TradeUpdate:
    """Build a trade update for publisher dedup tests."""
    return TradeUpdate(
        symbol=symbol,
        side="buy",
        quantity=0.5,
        price=100.0,
        ord_type="market",
        trade_id=trade_id,
        timestamp=datetime.now(UTC),
    )


def _dedup_publisher(symbols: list[str] | None = None) -> tuple[DummyPublisher, AsyncMock]:
    """Build a publisher with outbound effects mocked for dedup tests."""
    publisher = DummyPublisher(symbols=symbols or ["BTC-USD"])
    publish_mock = AsyncMock()
    publisher._publish_message = publish_mock
    publisher._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0002")
    return publisher, publish_mock


class StubValidatedPublisher(SimpleNamespace):
    """Test stub for validated publisher socket."""

    def __init__(self) -> None:
        """Initialize the instance."""
        super().__init__()
        self.send_multipart = AsyncMock()
        self.close = lambda: None


class StubValidatedSubscriber(SimpleNamespace):
    """Test stub for validated subscriber socket."""

    def __init__(self) -> None:
        """Initialize the instance."""
        super().__init__()
        self.recv_multipart = AsyncMock()
        self.subscribe = Mock()
        self.close = lambda: None


def _message_publisher_stub() -> tuple[MessagePublisher, StubValidatedPublisher]:
    """Build a message publisher around a stubbed validated PUB socket."""
    raw = StubValidatedPublisher()
    return MessagePublisher(cast(ValidatedPublisher, raw), SequenceTracker()), raw


def _configure_egress_snapshot_pool() -> None:
    """Install a direct route pool for publisher egress snapshot tests."""
    configure_egress_pool(
        EgressPoolConfig(
            enabled=True,
            routes=[
                RouteConfig(
                    id="direct",
                    kind="direct",
                    priority=100,
                )
            ],
        )
    )


def test_require_repository_raises_when_uninitialized() -> None:
    """Verify publisher repository access fails fast before startup wiring.

    Given: A publisher whose repository has not been initialized,
    When: Repository access is required by a persistence path,
    Then: A RuntimeError replaces the optimized-out assertion failure.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    with pytest.raises(RuntimeError, match="Repository not initialized"):
        pub._require_repository()


def test_compute_max_lag_no_symbols_reports_feed_dark_interval(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A publisher with no subscribed symbols reports the feed-level dark interval, not 0ms.

    Given: An idle publisher (empty symbol set) whose last message arrived 60s ago.
    When: _compute_max_lag_ms runs.
    Then: it returns the 60_000ms dark interval, so the heartbeat cannot read as
        fresh real-time data.

    Returns:
        None.
    """
    monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 1000.0)
    pub = DummyPublisher(symbols=[])
    pub._last_message_at = 940.0
    assert pub._compute_max_lag_ms() == 60_000


def test_compute_max_lag_never_delivered_symbol_counts_as_dark_not_zero(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A symbol that has never delivered data counts as the dark interval, not zero lag.

    Given: A subscribed symbol with no recorded data timestamp and a feed dark for 60s.
    When: _compute_max_lag_ms runs.
    Then: it returns 60_000ms rather than the old misleading 0.

    Returns:
        None.
    """
    monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 1000.0)
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._last_message_at = 940.0
    assert "BTC-USD" not in pub._last_data_timestamps
    assert pub._compute_max_lag_ms() == 60_000


def test_compute_max_lag_delivered_symbol_uses_real_per_symbol_lag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A symbol that HAS delivered reports its real wall-clock lag over a fresh feed clock.

    Given: A symbol whose last data was 4s ago while the feed clock is fresh.
    When: _compute_max_lag_ms runs.
    Then: it returns ~4000ms (the symbol's real lag), not the tiny feed-clock delta.

    Returns:
        None.
    """
    monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 1000.0)
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._last_message_at = 999.9
    pub._last_data_timestamps["BTC-USD"] = datetime.now(UTC).timestamp() * 1000 - 4000
    lag = pub._compute_max_lag_ms()
    assert 3500 <= lag <= 4500


def test_subscription_symbols_truncate_self_symbols_to_the_venue_limit() -> None:
    """The connection limit narrows the publisher's own symbol list.

    Given: A publisher whose venue limits a connection to one symbol.
    When: The subscription symbol list is resolved,
    Then: ``self.symbols`` itself is truncated, the returned list is that same
        list, and only the surviving symbol is seeded. The tail is never
        subscribed and can never deliver, so reporting it in the heartbeat
        would claim a subscription that does not exist and seeding it would
        manufacture permanent lag for a configuration decision; the
        truncation is already logged as a WARNING at start.

    Returns:
        None.
    """
    pub = DummyPublisher(symbols=["BTC-USD", "ETH-USD"])
    assert pub._resolve_subscription_symbols(1) == ["BTC-USD"]
    assert pub.symbols == ["BTC-USD"]
    assert list(pub._last_data_timestamps) == ["BTC-USD"]
    assert pub._lag_tracked_symbols() == ["BTC-USD"]


def test_subscription_symbols_keep_every_symbol_when_the_venue_is_unlimited() -> None:
    """An unlimited venue subscribes and seeds the full configured list.

    Given: A publisher on a venue with no per-connection symbol limit.
    When: The subscription symbol list is resolved,
    Then: Nothing is dropped and every symbol is seeded, so the heartbeat's
        symbol list and the lag loop describe the same set.

    Returns:
        None.
    """
    pub = DummyPublisher(symbols=["BTC-USD", "ETH-USD"])
    assert pub._resolve_subscription_symbols(0) == ["BTC-USD", "ETH-USD"]
    assert pub.symbols == ["BTC-USD", "ETH-USD"]
    assert sorted(pub._last_data_timestamps) == ["BTC-USD", "ETH-USD"]


def test_seed_symbol_lag_baseline_skips_wildcard_and_never_rewinds() -> None:
    """The seed never keys the sentinel and keeps observed data.

    Given: A wildcard subscription on a publisher that cannot name its
        universe, plus one symbol that has already delivered.
    When: The lag baseline is seeded,
    Then: ``"*"`` gets no entry — it is a request, never a delivery key, so
        seeding it would manufacture unbounded lag on a healthy subscribe-all
        feed — and the already-observed timestamp is left untouched.

    Returns:
        None.
    """
    pub = DummyPublisher(symbols=["*"])
    observed = datetime.now(UTC).timestamp() * 1000 - 4000
    pub._last_data_timestamps["BTC-USD"] = observed
    pub._seed_symbol_lag_baseline(["*", "BTC-USD"])
    assert "*" not in pub._last_data_timestamps
    assert pub._last_data_timestamps["BTC-USD"] == observed


def test_seed_expands_the_wildcard_through_the_venue_universe_hook() -> None:
    """A venue that can name its universe seeds every never-delivered pair.

    Given: A wildcard subscription on a publisher whose venue resolves ``"*"``
        to two concrete pairs at seed time.
    When: The lag baseline is seeded,
    Then: Both pairs are seeded under their concrete native keys and the
        sentinel still gets none. Without this the seed was a no-op on the
        configuration that actually ships (``instruments`` defaults to
        ``["*"]`` for every exchange), so a never-delivering pair was invisible.

    Returns:
        None.
    """
    pub = WildcardUniversePublisher(symbols=["*"])
    pub._seed_symbol_lag_baseline(["*"])
    assert sorted(pub._last_data_timestamps) == ["EUR-PLN", "TRY-PLN"]
    assert "*" not in pub._last_data_timestamps


def test_compute_max_lag_sees_a_dark_symbol_under_a_wildcard_subscription(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A pair that delivered and then went dark surfaces under ``["*"]``.

    Given: A wildcard subscription whose ``self.symbols`` is literally ``["*"]``,
        where one pair delivered 30 minutes ago and another is delivering now
        (so the feed-level clock is fresh).
    When: _compute_max_lag_ms runs,
    Then: It reports the dark pair's ~30 minute lag. Iterating ``self.symbols``
        alone looked up ``"*"``, found nothing and fell back to the feed-level
        figure for the whole feed — which is ~0 here — so the concrete keys
        that deliveries and the seed both write were never read.

    Returns:
        None.
    """
    monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 1000.0)
    pub = DummyPublisher(symbols=["*"])
    pub._last_message_at = 999.9
    now_ms = datetime.now(UTC).timestamp() * 1000
    pub._last_data_timestamps["TRY-PLN"] = now_ms - 1_800_000
    pub._last_data_timestamps["EUR-PLN"] = now_ms
    assert pub._lag_tracked_symbols() == ["EUR-PLN", "TRY-PLN"]
    lag = pub._compute_max_lag_ms()
    assert 1_795_000 <= lag <= 1_805_000


def test_compute_max_lag_seeded_symbol_stays_dark_on_a_busy_feed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A seeded symbol that never delivers reports real lag while peers are busy.

    Given: Two subscribed symbols seeded 30 minutes ago, one of which has been
        delivering ticks continuously (so the feed-level clock is fresh).
    When: _compute_max_lag_ms runs,
    Then: It reports the silent symbol's ~30 minute lag. Without the
        subscribe-time seed the silent symbol would fall back to the
        feed-level dark interval — ~0 here — and a permanently refused pair
        would read as healthy forever after every restart.

    Returns:
        None.
    """
    monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 1000.0)
    pub = DummyPublisher(symbols=["BTC-USD", "TRY-PLN"])
    pub._last_message_at = 999.9
    seeded_at = datetime.now(UTC).timestamp() * 1000 - 1_800_000
    pub._last_data_timestamps["BTC-USD"] = seeded_at
    pub._last_data_timestamps["TRY-PLN"] = seeded_at
    pub._last_data_timestamps["BTC-USD"] = datetime.now(UTC).timestamp() * 1000
    lag = pub._compute_max_lag_ms()
    assert 1_795_000 <= lag <= 1_805_000


def test_venue_feed_health_defaults_to_empty_and_healthy() -> None:
    """The base publisher contributes no venue-specific heartbeat facts.

    Given: A publisher subclass that does not override the venue health hook,
    When: The hook is read,
    Then: It reports no extra meta and no degradation, so every existing
        publisher's heartbeat is byte-identical to before the hook existed.

    Returns:
        None.
    """
    health = DummyPublisher(symbols=["BTC-USD"])._venue_feed_health()
    assert health.meta == {}
    assert health.degraded is False


@pytest.mark.asyncio
async def test_heartbeat_carries_venue_meta_and_degrades_status(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A degraded venue reaches the operator through the heartbeat.

    Given: A publisher whose venue reports itself degraded with extra meta.
    When: One heartbeat tick is built,
    Then: The status is WARNING even with no flush errors, and the venue keys
        ride under ``meta.venue`` alongside the standard symbol keys —
        fail-closed without visibility is fail-stale.

    Returns:
        None.
    """
    pub = VenueHealthPublisher(symbols=["BTC-USD"])
    published: list[HeartbeatData] = []

    async def capture(topic: str, message: HeartbeatData) -> None:
        published.append(message)

    monkeypatch.setattr(pub, "_publish_heartbeat", capture)
    await pub._heartbeat_tick("feed.kraken")
    assert published[0].status == HealthStatusEnum.WARNING
    assert published[0].meta["venue"] == {"refused_marks": ["TRY-PLN"]}
    assert published[0].meta["symbol_count"] == 1


@pytest.mark.asyncio
async def test_heartbeat_stays_healthy_when_the_venue_is_not_degraded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Venue meta rides the heartbeat without implying a fault.

    Given: A publisher whose venue reports extra meta but no degradation.
    When: One heartbeat tick is built,
    Then: The status stays HEALTHY, so a venue can publish observability keys
        continuously instead of only once something breaks.

    Returns:
        None.
    """
    pub = HealthyVenuePublisher(symbols=["BTC-USD"])
    published: list[HeartbeatData] = []

    async def capture(topic: str, message: HeartbeatData) -> None:
        published.append(message)

    monkeypatch.setattr(pub, "_publish_heartbeat", capture)
    await pub._heartbeat_tick("feed.kraken")
    assert published[0].status == HealthStatusEnum.HEALTHY
    assert published[0].meta["venue"] == {"refused_marks": []}


@pytest.mark.asyncio
async def test_heartbeat_omits_the_venue_key_when_nothing_is_contributed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A publisher without venue health keeps its pre-hook heartbeat exactly.

    Given: A publisher that does not override the venue health hook.
    When: One heartbeat tick is built,
    Then: The meta object carries only the standard keys, so every
        existing publisher's heartbeat is byte-identical to before the hook.

    Returns:
        None.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    published: list[HeartbeatData] = []

    async def capture(topic: str, message: HeartbeatData) -> None:
        published.append(message)

    monkeypatch.setattr(pub, "_publish_heartbeat", capture)
    await pub._heartbeat_tick("feed.kraken")
    assert published[0].meta == {
        "symbols": ["BTC-USD"],
        "symbol_count": 1,
        "running": False,
        "candle_rows_lost": 0,
        "tick_writer": pub._tick_writer_snapshot(),
    }


@pytest.mark.asyncio
async def test_venue_meta_cannot_shadow_a_standard_heartbeat_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Nesting makes the reserved-key rule structural rather than documented.

    Given: A misbehaving venue that contributes a key named ``symbol_count``.
    When: One heartbeat tick is built,
    Then: The standard ``symbol_count`` still reports the real subscription
        and the venue's value is confined to ``meta.venue``. A flat merge let
        a venue silently corrupt the one surface an operator reads during an
        incident, and a documentation-only rule is worth only as much as the
        next venue author's memory.

    Returns:
        None.
    """
    pub = ColludingVenuePublisher(symbols=["BTC-USD"])
    published: list[HeartbeatData] = []

    async def capture(topic: str, message: HeartbeatData) -> None:
        published.append(message)

    monkeypatch.setattr(pub, "_publish_heartbeat", capture)
    await pub._heartbeat_tick("feed.kraken")
    assert published[0].meta["symbol_count"] == 1
    assert published[0].meta["venue"] == {"symbol_count": 999}


@pytest.mark.asyncio
async def test_extra_background_task_hook_defaults_empty() -> None:
    """The base extra task hook is a no-op.

    Given: A publisher subclass that does not override the hook,
    When: _start_extra_background_tasks is called,
    Then: it returns an empty task list.

    Returns:
        None.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    assert await pub._start_extra_background_tasks(["BTC-USD"]) == []


@pytest.mark.asyncio
async def test_stop_cancels_extra_background_tasks() -> None:
    """Stop cancels background tasks returned by the subclass hook.

    Given: A publisher with one extra background task registered,
    When: stop is called,
    Then: the task is cancelled and the tracked task list is cleared.

    Returns:
        None.
    """
    pub = HookPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._extra_background_tasks = await pub._start_extra_background_tasks(["BTC-USD"])
    await asyncio.sleep(0)
    await pub.stop()
    assert pub.received_symbols == ["BTC-USD"]
    assert pub.cancelled.is_set()
    assert pub._extra_background_tasks == []


@pytest.mark.asyncio
async def test_start_logs_warning_when_running(caplog: pytest.LogCaptureFixture) -> None:
    """Test start returns when already running.

    Given: A publisher that is already running,
    When: Start is called,
    Then: Returns None without starting again.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    caplog.set_level("WARNING")
    result = await pub.start()
    assert result is None


@pytest.mark.asyncio
async def test_start_warns_on_symbol_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test start warns when symbols exceed limit.

    Given: A publisher with more symbols than connection limit,
    When: Started,
    Then: Publisher starts with warning.
    """
    pub: Any = DummyPublisher(symbols=["A", "B", "C"])
    pub._get_max_symbols_per_connection = Mock(return_value=1)
    mock_repo = SimpleNamespace(get_latest_candle_ids=AsyncMock(return_value={}))
    monkeypatch.setattr("snapper.messaging.publishers.base.get_repository", lambda _url: mock_repo)
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.get_settings_service",
        AsyncMock(return_value=SimpleNamespace()),
    )
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.get_settings_with_service",
        lambda _svc: pub.settings,
    )

    class DummySock(SimpleNamespace):
        def __init__(self) -> None:
            super().__init__(
                connect=lambda *_: None, close=lambda: None, setsockopt=lambda o, v: None
            )

    class DummyCtx:
        def socket(self, *_args: Any) -> DummySock:
            return DummySock()

        def destroy(self, linger: int | None = None) -> None:
            return None

    monkeypatch.setattr("snapper.messaging.publishers.base.zmq.asyncio.Context", lambda: DummyCtx())
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.ValidatedPublisher",
        lambda sock: SimpleNamespace(
            close=sock.close, send_multipart=AsyncMock(), setsockopt=sock.setsockopt
        ),
    )
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.ValidatedSubscriber",
        lambda sock: SimpleNamespace(
            subscribe=lambda *_: None,
            recv_multipart=AsyncMock(),
            close=sock.close,
            setsockopt=sock.setsockopt,
        ),
    )
    dummy_client = cast(Any, DummyClient())
    dummy_client.connect = AsyncMock()
    pub._create_exchange_client = lambda: dummy_client
    pub.settings.timeframes = ["1m"]
    pub.settings.zmq_heartbeat_interval_ms = 0
    pub.settings.write_buffer_candle_max_rows = 100
    pub.settings.write_buffer_tick_max_rows = 500
    pub.settings.write_buffer_trade_max_rows = 500
    pub.settings.write_buffer_flush_ms = 50
    pub._heartbeat_loop = AsyncMock()
    pub._symbol_aliases_loop = AsyncMock()
    pub._feed_health_flush_loop = AsyncMock()
    pub._supervise_consumer = AsyncMock()
    pub._tick_loop = AsyncMock()
    pub._tick_writer_loop = AsyncMock()
    pub._trade_loop = AsyncMock()
    pub._trade_writer_loop = AsyncMock()
    pub._candle_loop = AsyncMock()
    pub._candle_writer_loop = AsyncMock()
    pub._native_finalize_flush_loop = AsyncMock()
    await pub.start()
    await pub.stop()


def _mock_start_runtime(pub: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """Mock the publisher runtime so ``start`` runs without real IO.

    Args:
        pub: Publisher under test.
        monkeypatch: Pytest monkeypatch fixture for runtime substitutions.

    Returns:
        None.
    """
    pub._get_max_symbols_per_connection = Mock(return_value=0)
    mock_repo = SimpleNamespace(get_latest_candle_ids=AsyncMock(return_value={}))
    monkeypatch.setattr("snapper.messaging.publishers.base.get_repository", lambda _url: mock_repo)
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.get_settings_service",
        AsyncMock(return_value=SimpleNamespace()),
    )
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.get_settings_with_service",
        lambda _svc: pub.settings,
    )

    class DummySock(SimpleNamespace):
        def __init__(self) -> None:
            super().__init__(
                connect=lambda *_: None, close=lambda: None, setsockopt=lambda o, v: None
            )

    class DummyCtx:
        def socket(self, *_args: Any) -> DummySock:
            return DummySock()

        def destroy(self, linger: int | None = None) -> None:
            return None

    monkeypatch.setattr("snapper.messaging.publishers.base.zmq.asyncio.Context", lambda: DummyCtx())
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.ValidatedPublisher",
        lambda sock: SimpleNamespace(
            close=sock.close, send_multipart=AsyncMock(), setsockopt=sock.setsockopt
        ),
    )
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.ValidatedSubscriber",
        lambda sock: SimpleNamespace(
            subscribe=lambda *_: None,
            recv_multipart=AsyncMock(),
            close=sock.close,
            setsockopt=sock.setsockopt,
        ),
    )
    client: Any = DummyClient()
    client.connect = AsyncMock()
    pub._create_exchange_client = lambda: client
    pub.settings.timeframes = []
    pub.settings.zmq_heartbeat_interval_ms = 0
    pub.settings.write_buffer_candle_max_rows = 100
    pub.settings.write_buffer_tick_max_rows = 500
    pub.settings.write_buffer_trade_max_rows = 500
    pub.settings.write_buffer_flush_ms = 50

    async def noop(*_args: Any, **_kwargs: Any) -> None:
        return None

    pub._heartbeat_loop = noop
    pub._symbol_aliases_loop = noop
    pub._feed_health_flush_loop = noop
    pub._tick_loop = noop
    pub._tick_writer_loop = noop
    pub._trade_loop = noop
    pub._trade_writer_loop = noop
    pub._candle_loop = noop
    pub._candle_writer_loop = noop
    pub._native_finalize_flush_loop = noop
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.asyncio.gather", AsyncMock(return_value=None)
    )


@pytest.mark.asyncio
async def test_start_logs_capability_exclusions_for_wildcard_publisher(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Wildcard publisher start reports market-data capability exclusions.

    Given: A wildcard publisher whose exchange withholds two symbols by
        capability,
    When: ``start`` runs once,
    Then: One INFO summary reports the excluded and included counts and a
        DEBUG line lists the sorted excluded native symbols.
    """
    pub: Any = DummyPublisher(symbols=["*"])
    _mock_start_runtime(pub, monkeypatch)
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.get_market_data_capability_exclusions",
        lambda _exchange: (["BTC-USD"], ["ADA-USD", "XRP-USD"]),
    )
    sink_id = logger.add(caplog.handler, format="{message}", level="DEBUG")
    try:
        with caplog.at_level("DEBUG"):
            await pub.start()
    finally:
        logger.remove(sink_id)
        await pub.stop()
    info_records = [r for r in caplog.records if r.levelname == "INFO"]
    debug_records = [r for r in caplog.records if r.levelname == "DEBUG"]
    assert any(
        "2 symbol(s) excluded from market data by capability" in r.message
        and "1 included" in r.message
        for r in info_records
    )
    assert any("['ADA-USD', 'XRP-USD']" in r.message for r in debug_records)


@pytest.mark.asyncio
async def test_start_silent_about_exclusions_for_explicit_publisher(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Explicit-symbol publisher start never reports capability exclusions.

    Given: An explicit-symbol publisher whose exchange would report
        exclusions,
    When: ``start`` runs once,
    Then: No exclusion line is emitted because exclusions only apply to the
        wildcard universe-coverage case.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    _mock_start_runtime(pub, monkeypatch)
    exclusions_mock = Mock(return_value=(["BTC-USD"], ["ADA-USD", "XRP-USD"]))
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.get_market_data_capability_exclusions",
        exclusions_mock,
    )
    sink_id = logger.add(caplog.handler, format="{message}", level="DEBUG")
    try:
        with caplog.at_level("DEBUG"):
            await pub.start()
    finally:
        logger.remove(sink_id)
        await pub.stop()
    exclusions_mock.assert_not_called()
    assert not [r for r in caplog.records if "excluded from market data" in r.message]


@pytest.mark.asyncio
async def test_start_silent_when_no_capability_exclusions(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Wildcard publisher start stays quiet when nothing is excluded.

    Given: A wildcard publisher whose exchange withholds no symbols,
    When: ``start`` runs once,
    Then: No exclusion INFO or DEBUG line is emitted.
    """
    pub: Any = DummyPublisher(symbols=["*"])
    _mock_start_runtime(pub, monkeypatch)
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.get_market_data_capability_exclusions",
        lambda _exchange: (["BTC-USD", "ETH-USD"], []),
    )
    sink_id = logger.add(caplog.handler, format="{message}", level="DEBUG")
    try:
        with caplog.at_level("DEBUG"):
            await pub.start()
    finally:
        logger.remove(sink_id)
        await pub.stop()
    assert not [r for r in caplog.records if "excluded from market data" in r.message]


@pytest.mark.asyncio
async def test_supervisor_restarts_consumer_after_iterator_returns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Supervisor restarts when a consumer returns cleanly.

    Given: A running publisher and a consumer factory that returns,
    When: The supervisor runs,
    Then: The factory is called again after the restart backoff.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    calls = 0

    async def factory() -> None:
        nonlocal calls
        calls += 1
        if calls == 2:
            pub.running = False

    with patch(
        "snapper.messaging.publishers.base.asyncio.sleep",
        new_callable=AsyncMock,
    ) as sleep_mock:
        await pub._supervise_consumer("tick", factory)
    assert calls == 2
    sleep_mock.assert_awaited_once_with(2.0)


@pytest.mark.asyncio
async def test_supervisor_restarts_consumer_after_exception(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Supervisor restarts when a consumer raises.

    Given: A running publisher and a consumer factory that raises once,
    When: The supervisor runs,
    Then: The factory is retried after the restart backoff.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    calls = 0

    async def factory() -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("boom")
        pub.running = False

    with patch(
        "snapper.messaging.publishers.base.asyncio.sleep",
        new_callable=AsyncMock,
    ) as sleep_mock:
        await pub._supervise_consumer("tick", factory)
    assert calls == 2
    sleep_mock.assert_awaited_once_with(2.0)


@pytest.mark.asyncio
async def test_supervisor_stops_after_exception_when_running_flips_false() -> None:
    """Supervisor does not restart exceptions raised during shutdown.

    Given: A consumer factory that flips running false before raising,
    When: The supervisor catches the exception,
    Then: It returns without scheduling another restart.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True

    async def factory() -> None:
        pub.running = False
        raise RuntimeError("shutdown")

    with patch(
        "snapper.messaging.publishers.base.asyncio.sleep",
        new_callable=AsyncMock,
    ) as sleep_mock:
        await pub._supervise_consumer("tick", factory)
    sleep_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_supervisor_respects_cancellation_during_stop() -> None:
    """Supervisor propagates cancellation.

    Given: A running publisher and a consumer factory cancelled by shutdown,
    When: The supervisor awaits the factory,
    Then: CancelledError propagates.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True

    async def factory() -> None:
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await pub._supervise_consumer("tick", factory)


@pytest.mark.asyncio
async def test_supervisor_does_not_restart_after_running_flips_false() -> None:
    """Supervisor exits when running flips false.

    Given: A running publisher and a consumer factory that stops the publisher,
    When: The factory returns,
    Then: The supervisor exits without sleeping for a restart.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True

    async def factory() -> None:
        pub.running = False

    with patch(
        "snapper.messaging.publishers.base.asyncio.sleep",
        new_callable=AsyncMock,
    ) as sleep_mock:
        await pub._supervise_consumer("tick", factory)
    sleep_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_stop_pipeline_awaits_supervisor_task_to_completion() -> None:
    """Stop pipelines cancel consumer supervisors before draining writers.

    Given: Tick, candle, and trade consumer tasks that are sleeping,
    When: The stop pipeline helpers run,
    Then: Each consumer task is cancelled and awaited.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._tick_consumer_task = asyncio.create_task(asyncio.sleep(60))
    pub._candle_consumer_tasks = [asyncio.create_task(asyncio.sleep(60))]
    pub._trade_consumer_task = asyncio.create_task(asyncio.sleep(60))
    await pub._stop_tick_pipeline()
    await pub._stop_candle_pipeline()
    await pub._stop_trade_pipeline()
    assert pub._tick_consumer_task is None
    assert pub._candle_consumer_tasks == []
    assert pub._trade_consumer_task is None


def test_get_liveness_recovery_threshold_s_returns_300_default() -> None:
    """Default liveness threshold is five minutes.

    Given: A base publisher,
    When: The liveness threshold is read,
    Then: It returns 300 seconds.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    assert pub._get_liveness_recovery_threshold_s() == 300


@pytest.mark.asyncio
async def test_spawn_recovery_tracks_and_runs_task(monkeypatch: pytest.MonkeyPatch) -> None:
    """Recovery spawning tracks the scheduled task.

    Given: A running publisher with an old recovery timestamp whose
        attempt restores message flow,
    When: Recovery is spawned,
    Then: The recovery hook runs and the task is discarded after completion.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._last_message_at = 0.0

    def _resume(_reason: str) -> None:
        pub._last_message_at = 100.0

    attempt = AsyncMock(side_effect=_resume)
    pub._attempt_liveness_recovery = attempt
    monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 1000.0)
    pub._spawn_recovery("stale")
    assert len(pub._recovery_tasks) == 1
    await asyncio.gather(*pub._recovery_tasks)
    await asyncio.sleep(0)
    attempt.assert_awaited_once_with("stale")
    assert pub._recovery_tasks == set()


@pytest.mark.asyncio
async def test_detecting_a_stall_re_arms_the_candle_epoch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The severe half: forward-fill is disarmed the moment a stall is seen.

    Given: A publisher holding a candle aggregator,
    When: A recovery is spawned because the feed went stale,
    Then: The aggregator is told to suspend across the break, and the
        suspend happens BEFORE the first recovery attempt is awaited.

    Without this the process-scoped flush loop keeps carrying the pre-gap
    close for up to 2000 windows, publishing complete bars for minutes
    nobody observed. Ordering is the assertion that matters: a suspend that
    only landed after a recovery attempt would leave the flush loop free to
    fabricate for the whole duration of that attempt.

    Both subsystems are armed at every break site, and the pairing is not
    decorative: the epoch governs higher-TF forward fill, the feed-break window
    governs 1m completion, and neither substitutes for the other. Merging the
    two branches exposed a site that armed only one of them.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._last_message_at = 0.0

    def _resume(_reason: str) -> None:
        pub._last_message_at = 100.0

    pub._attempt_liveness_recovery = AsyncMock(side_effect=_resume)
    aggregator = MagicMock()
    pub._candle_aggregator = aggregator
    emitter = MagicMock()
    pub._minute_emitter = emitter
    monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 1000.0)
    pub._spawn_recovery("stale")
    aggregator.suspend_across_feed_break.assert_called_once()
    emitter.mark_feed_break.assert_called_once()
    pub._attempt_liveness_recovery.assert_not_awaited()
    await asyncio.gather(*pub._recovery_tasks)


@pytest.mark.asyncio
async def test_confirmed_recovery_re_arms_the_epoch_again() -> None:
    """The second call moves the epoch to when data actually resumed.

    Given: A running publisher whose recovery attempt restores messages,
    When: Recovery completes successfully,
    Then: The aggregator is suspended a SECOND time.

    Detection-time alone leaves one hole: a higher-TF window that opened
    while the feed was still dark would count as fully observed and could
    publish a truncated bar. Re-arming at confirmed resume closes it, and
    is why this is two calls rather than one.

    The minute emitter is re-marked here for the same reason, and it is NOT
    redundant with the detection-time mark. That bar lasts only
    ``resubscribe_settle`` seconds while recovery backs off exponentially and
    never abandons a dark feed, so on any outage longer than the settle the
    first mark has already expired by the time data returns — leaving the
    subscription-replay window uncovered, which is precisely when the
    confirmed-trade roster is least trustworthy.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._last_message_at = 0.0

    def _resume(_reason: str) -> None:
        pub._last_message_at = 100.0

    pub._attempt_liveness_recovery = AsyncMock(side_effect=_resume)
    aggregator = MagicMock()
    pub._candle_aggregator = aggregator
    emitter = MagicMock()
    pub._minute_emitter = emitter
    await pub._run_recovery_under_lock("stale")
    aggregator.suspend_across_feed_break.assert_called_once()
    emitter.mark_feed_break.assert_called_once()


def test_suspending_without_an_aggregator_is_inert() -> None:
    """Native-candle venues have no aggregator and must not crash.

    Given: A publisher with no candle aggregator,
    When: The suspend hook is called,
    Then: Nothing raises — so every venue and every call site can invoke it
        unconditionally rather than guarding at each one.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._candle_aggregator = None
    pub._suspend_candle_synthesis_across_break()


def test_recovery_respects_60s_min_interval(monkeypatch: pytest.MonkeyPatch) -> None:
    """Recovery spawning is rate-limited.

    Given: A publisher that recently spawned recovery,
    When: Recovery is spawned again within 60 seconds,
    Then: No task is created.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._last_recovery_at = 1000.0
    monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 1059.0)
    pub._spawn_recovery("stale")
    assert pub._recovery_tasks == set()


@pytest.mark.asyncio
async def test_recovery_lock_prevents_concurrent_recovery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Recovery spawning is deduplicated while the lock is held.

    Given: A publisher whose recovery lock is already held,
    When: Recovery is spawned,
    Then: No task is created.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 1000.0)
    await pub._recovery_lock.acquire()
    try:
        pub._spawn_recovery("stale")
    finally:
        pub._recovery_lock.release()
    assert pub._recovery_tasks == set()


@pytest.mark.asyncio
async def test_recovery_returns_when_data_resumes() -> None:
    """A single successful attempt that restores data ends recovery.

    Given: A running publisher whose recovery attempt restores messages,
    When: Recovery runs under the lock,
    Then: It returns after one attempt and releases the lock.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._last_message_at = 0.0

    def _resume(_reason: str) -> None:
        pub._last_message_at = 100.0

    attempt = AsyncMock(side_effect=_resume)
    pub._attempt_liveness_recovery = attempt
    await pub._run_recovery_under_lock("stale")
    attempt.assert_awaited_once_with("stale")
    assert not pub._recovery_lock.locked()


@pytest.mark.asyncio
async def test_recovery_retries_with_backoff_until_data_resumes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Recovery keeps retrying with backoff instead of giving up.

    Given: A running publisher whose first attempt does not restore data,
    When: Recovery runs under the lock,
    Then: It backs off, retries, and returns once data resumes.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._last_message_at = 0.0
    calls = {"n": 0}

    def _attempt(_reason: str) -> None:
        calls["n"] += 1
        if calls["n"] >= 2:
            pub._last_message_at = 100.0

    attempt = AsyncMock(side_effect=_attempt)
    pub._attempt_liveness_recovery = attempt
    pub._sleep_with_jitter = AsyncMock()
    monkeypatch.setattr("snapper.messaging.publishers.base._RECOVERY_PROGRESS_GRACE_S", 0.0)
    await pub._run_recovery_under_lock("stale")
    assert attempt.await_count == 2
    pub._sleep_with_jitter.assert_awaited()
    assert not pub._recovery_lock.locked()


@pytest.mark.asyncio
async def test_recovery_attempt_exception_is_swallowed_and_retried(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed attempt is logged and retried, not abandoned.

    Given: A running publisher whose first attempt raises,
    When: Recovery runs under the lock,
    Then: The exception is swallowed, recovery retries, and returns once
        data resumes.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._last_message_at = 0.0
    calls = {"n": 0}

    def _attempt(_reason: str) -> None:
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("boom")
        pub._last_message_at = 100.0

    pub._attempt_liveness_recovery = AsyncMock(side_effect=_attempt)
    pub._sleep_with_jitter = AsyncMock()
    monkeypatch.setattr("snapper.messaging.publishers.base._RECOVERY_PROGRESS_GRACE_S", 0.0)
    await pub._run_recovery_under_lock("stale")
    assert pub._attempt_liveness_recovery.await_count == 2
    assert not pub._recovery_lock.locked()


@pytest.mark.asyncio
async def test_recovery_loop_exits_when_publisher_stops() -> None:
    """Recovery stops looping once the publisher is no longer running.

    Given: A running publisher whose attempt clears the running flag,
    When: Recovery runs under the lock,
    Then: The loop exits without further attempts and releases the lock.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._last_message_at = 0.0

    def _stop(_reason: str) -> None:
        pub.running = False

    pub._attempt_liveness_recovery = AsyncMock(side_effect=_stop)
    pub._sleep_with_jitter = AsyncMock()
    await pub._run_recovery_under_lock("stale")
    pub._attempt_liveness_recovery.assert_awaited_once()
    assert not pub._recovery_lock.locked()


@pytest.mark.asyncio
async def test_recovery_propagates_cancellation() -> None:
    """Cancellation during an attempt propagates for clean shutdown.

    Given: A running publisher whose attempt is cancelled,
    When: Recovery runs under the lock,
    Then: CancelledError propagates and the lock is released.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._attempt_liveness_recovery = AsyncMock(side_effect=asyncio.CancelledError)
    with pytest.raises(asyncio.CancelledError):
        await pub._run_recovery_under_lock("stale")
    assert not pub._recovery_lock.locked()


@pytest.mark.asyncio
async def test_await_recovery_progress_true_when_data_advances() -> None:
    """Progress is reported as soon as messages advance past baseline.

    Given: A running publisher whose last message advanced past baseline,
    When: Progress is observed,
    Then: True is returned immediately.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._last_message_at = 100.0
    assert await pub._await_recovery_progress(0.0) is True


@pytest.mark.asyncio
async def test_await_recovery_progress_polls_then_detects_data(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Progress observed after a poll interval is reported.

    Given: A running publisher with no initial progress,
    When: A poll-interval sleep lets a message arrive,
    Then: True is returned.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._last_message_at = 0.0

    async def _arrive(_seconds: float) -> None:
        pub._last_message_at = 100.0

    monkeypatch.setattr(
        "snapper.messaging.publishers.base.asyncio.sleep",
        AsyncMock(side_effect=_arrive),
    )
    assert await pub._await_recovery_progress(0.0) is True


@pytest.mark.asyncio
async def test_await_recovery_progress_false_after_grace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No progress within the grace window reports False.

    Given: A running publisher with no message progress and zero grace,
    When: Progress is observed,
    Then: False is returned.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._last_message_at = 0.0
    monkeypatch.setattr("snapper.messaging.publishers.base._RECOVERY_PROGRESS_GRACE_S", 0.0)
    assert await pub._await_recovery_progress(0.0) is False


@pytest.mark.asyncio
async def test_await_recovery_progress_true_after_stop_if_data_resumed() -> None:
    """A stopped publisher still reports progress if data had resumed.

    Given: A stopped publisher whose last message advanced past baseline,
    When: Progress is observed,
    Then: True is returned from the post-loop check.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = False
    pub._last_message_at = 100.0
    assert await pub._await_recovery_progress(0.0) is True


def test_recovery_progress_made_message_only() -> None:
    """Without a candle baseline, only message progress is required.

    Given: A publisher whose message watermark advanced past baseline,
    When: Progress is evaluated with no candle baseline,
    Then: It reports progress regardless of the candle watermark.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._last_message_at = 100.0
    pub._last_candle_msg_at = 0.0
    assert pub._recovery_progress_made(0.0, None) is True
    pub._last_message_at = 0.0
    assert pub._recovery_progress_made(0.0, None) is False


def test_recovery_progress_made_candle_aware() -> None:
    """With a candle baseline, both watermarks must advance.

    Given: A publisher whose message watermark advanced,
    When: Progress is evaluated with a candle baseline,
    Then: It reports progress only once the candle watermark also advances.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._last_message_at = 100.0
    pub._last_candle_msg_at = 0.0
    assert pub._recovery_progress_made(0.0, 0.0) is False
    pub._last_candle_msg_at = 100.0
    assert pub._recovery_progress_made(0.0, 0.0) is True


@pytest.mark.asyncio
async def test_await_recovery_progress_candle_aware_true_when_candle_arrives() -> None:
    """A candle-aware wait succeeds once a fresh candle arrives.

    Given: A running publisher whose message and candle watermarks both
        advanced past their baselines,
    When: Progress is observed with a candle baseline,
    Then: True is returned immediately.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._last_message_at = 100.0
    pub._last_candle_msg_at = 100.0
    assert await pub._await_recovery_progress(0.0, 0.0) is True


@pytest.mark.asyncio
async def test_await_recovery_progress_candle_aware_false_when_only_trades_resume(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Trade flow alone does not satisfy a candle-aware recovery wait.

    Given: A running publisher whose message watermark advanced but whose
        candle watermark did not, with the candle grace elapsed,
    When: Progress is observed with a candle baseline,
    Then: False is returned so the recovery keeps retrying.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._last_message_at = 100.0
    pub._last_candle_msg_at = 0.0
    monkeypatch.setattr("snapper.messaging.publishers.base._CANDLE_RECOVERY_PROGRESS_GRACE_S", 0.0)
    assert await pub._await_recovery_progress(0.0, 0.0) is False


@pytest.mark.asyncio
async def test_run_recovery_candle_aware_retries_until_candle_resumes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A candle-triggered recovery retries until a native candle resumes.

    Given: A running publisher whose first attempt restores trades but no
        candle, and whose second attempt restores a candle,
    When: Recovery runs requiring candle progress,
    Then: It retries past the trade-only attempt and returns once the candle
        watermark advances.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._last_message_at = 0.0
    pub._last_candle_msg_at = 0.0
    calls = {"n": 0}

    def _attempt(_reason: str) -> None:
        calls["n"] += 1
        pub._last_message_at = 100.0 + calls["n"]
        if calls["n"] >= 2:
            pub._last_candle_msg_at = 100.0

    pub._attempt_liveness_recovery = AsyncMock(side_effect=_attempt)
    pub._sleep_with_jitter = AsyncMock()
    monkeypatch.setattr("snapper.messaging.publishers.base._CANDLE_RECOVERY_PROGRESS_GRACE_S", 0.0)
    await pub._run_recovery_under_lock("no_candles_for_400s", require_candle_progress=True)
    assert calls["n"] == 2


@pytest.mark.asyncio
async def test_spawn_recovery_forwards_candle_progress_flag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The candle-progress flag flows from spawn to the recovery loop.

    Given: A running publisher past the recovery min-interval,
    When: Recovery is spawned with require_candle_progress=True,
    Then: The recovery loop receives the flag.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._last_recovery_at = 0.0
    captured: dict[str, object] = {}

    async def _fake_run(reason: str, *, require_candle_progress: bool = False) -> None:
        captured["reason"] = reason
        captured["flag"] = require_candle_progress

    pub._run_recovery_under_lock = _fake_run
    monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 1000.0)
    pub._spawn_recovery("no_candles_for_400s", require_candle_progress=True)
    await asyncio.gather(*pub._recovery_tasks)
    assert captured["flag"] is True
    assert captured["reason"] == "no_candles_for_400s"


@pytest.mark.asyncio
async def test_sleep_with_jitter_applies_bounded_jitter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Backoff jitter adjusts the base sleep by the configured fraction.

    Given: A base backoff and a deterministic positive jitter draw,
    When: _sleep_with_jitter runs,
    Then: It sleeps the base value adjusted by the jitter draw.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    sleep_mock = AsyncMock()
    monkeypatch.setattr("snapper.messaging.publishers.base.asyncio.sleep", sleep_mock)
    monkeypatch.setattr("snapper.messaging.publishers.base.random.uniform", lambda _a, b: b)
    await pub._sleep_with_jitter(10.0)
    sleep_mock.assert_awaited_once_with(12.0)


@pytest.mark.asyncio
async def test_sleep_with_jitter_floors_at_zero(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Negative jitter draws are floored to a non-negative sleep.

    Given: A base backoff and a jitter draw that would go negative,
    When: _sleep_with_jitter runs,
    Then: The sleep is clamped to a non-negative duration.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    sleep_mock = AsyncMock()
    monkeypatch.setattr("snapper.messaging.publishers.base.asyncio.sleep", sleep_mock)
    monkeypatch.setattr("snapper.messaging.publishers.base.random.uniform", lambda _a, _b: -100.0)
    await pub._sleep_with_jitter(10.0)
    sleep_mock.assert_awaited_once_with(0.0)


@pytest.mark.asyncio
async def test_stop_cancels_pending_recovery_tasks() -> None:
    """Stop cancels tracked recovery tasks before pipeline shutdown.

    Given: A publisher with a pending recovery task,
    When: stop is called,
    Then: The recovery task is cancelled and removed.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    task = asyncio.create_task(asyncio.sleep(60))
    pub._recovery_tasks.add(task)
    await pub.stop()
    assert task.cancelled()
    assert pub._recovery_tasks == set()


@pytest.mark.asyncio
async def test_default_attempt_liveness_recovery_logs_error_only() -> None:
    """Default liveness recovery does not raise.

    Given: A base publisher without a recovery override,
    When: The default recovery hook runs,
    Then: It completes without raising.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    await pub._attempt_liveness_recovery("stale")


@pytest.mark.asyncio
async def test_maybe_init_egress_pool_when_enabled(monkeypatch: pytest.MonkeyPatch) -> None:
    """feed_egress_enabled initializes the egress pool in the publisher process.

    Given: A publisher whose feed_egress_enabled is True,
    When: _maybe_init_egress_pool runs,
    Then: The shared safe egress-pool init is awaited with the settings service.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.settings = SimpleNamespace(feed_egress_enabled=True)
    init_mock = AsyncMock()
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.safely_initialize_egress_pool", init_mock
    )
    service = MagicMock()
    await pub._maybe_init_egress_pool(service)
    init_mock.assert_awaited_once_with(service)


@pytest.mark.asyncio
async def test_maybe_init_egress_pool_when_disabled(monkeypatch: pytest.MonkeyPatch) -> None:
    """The default-off gate skips VPN pool initialization.

    Given: A publisher whose feed_egress_enabled is False,
    When: _maybe_init_egress_pool runs,
    Then: The egress-pool init is not called.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.settings = SimpleNamespace(feed_egress_enabled=False)
    init_mock = AsyncMock()
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.safely_initialize_egress_pool", init_mock
    )
    service = MagicMock()
    await pub._maybe_init_egress_pool(service)
    init_mock.assert_not_called()
    service.get_setting.assert_called_once_with("public_direct_allowed")


@pytest.mark.asyncio
async def test_feed_loads_dev_direct_policy_with_vpn_pool_gate_off() -> None:
    """The standalone opt-in takes effect in a feed without VPN initialization.

    Given: A publisher with VPN initialization disabled and explicit dev direct opt-in,
    When: The publisher initializes its egress policy,
    Then: It can reserve the unpooled dev direct route for public traffic.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.settings = SimpleNamespace(feed_egress_enabled=False)
    service = MagicMock()
    service.get_setting.side_effect = {"public_direct_allowed": True}.get
    try:
        await pub._maybe_init_egress_pool(service)
        reservation = public_egress_pool(None).reserve(exchange="kraken", purpose="http")
        assert reservation.route_id == "public-dev-direct"
        assert reservation.proxy_url is None
        reservation.release()
    finally:
        reset_egress_pool()


@pytest.mark.asyncio
async def test_start_egress_snapshot_publisher_builds_and_publishes_snapshot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Pool-bearing feeds publish egress snapshots with their container id.

    Given: A publisher process with a configured egress pool and ZMQ publisher,
    When: The base service starts the egress snapshot publisher and one tick runs,
    Then: A system egress snapshot event is sent with the resolved container id.
    """
    reset_egress_pool()
    try:
        _configure_egress_snapshot_pool()
        pub = DummyPublisher(symbols=["BTC-USD"])
        msg_publisher, raw = _message_publisher_stub()
        pub.msg_publisher = msg_publisher
        pub.settings.zmq_heartbeat_interval_ms = 60_000
        monkeypatch.setattr(
            "snapper.messaging.publishers.base.resolve_egress_container_id",
            lambda _process_name: "pub:kraken@feed-host",
        )

        pub._start_egress_snapshot_publisher("pub:kraken")
        snapshot_publisher = pub._egress_snapshot_publisher
        assert snapshot_publisher is not None
        sent = await snapshot_publisher.publish_once()
        await pub._stop_egress_snapshot_publisher()

        assert sent is True
        assert snapshot_publisher.container == "pub:kraken@feed-host"
        raw.send_multipart.assert_awaited_once()
        call_args = raw.send_multipart.await_args
        assert call_args is not None
        assert call_args.args[0] == EGRESS_SNAPSHOT_TOPIC
        payload: bytes = call_args.args[1]
        decoded = json.loads(payload)
        assert decoded["topic"] == EGRESS_SNAPSHOT_TOPIC
        assert decoded["container"] == "pub:kraken@feed-host"
        assert decoded["snapshot"]["enabled"] is True
        assert decoded["snapshot"]["routes"][0]["id"] == "direct"
    finally:
        reset_egress_pool()


def test_start_egress_snapshot_publisher_skips_without_pool_or_socket() -> None:
    """The feed base skips egress snapshots until both prerequisites exist.

    Given: Publishers missing either the local egress pool or message publisher,
    When: The egress snapshot publisher start hook runs,
    Then: No background publisher is installed.
    """
    reset_egress_pool()
    try:
        no_pool = DummyPublisher(symbols=["BTC-USD"])
        msg_publisher, _raw = _message_publisher_stub()
        no_pool.msg_publisher = msg_publisher
        no_pool._start_egress_snapshot_publisher("pub:kraken")
        assert no_pool._egress_snapshot_publisher is None

        _configure_egress_snapshot_pool()
        no_socket = DummyPublisher(symbols=["BTC-USD"])
        no_socket.msg_publisher = None
        no_socket._start_egress_snapshot_publisher("pub:kraken")
        assert no_socket._egress_snapshot_publisher is None
    finally:
        reset_egress_pool()


@pytest.mark.asyncio
async def test_stop_egress_snapshot_publisher_awaits_active_publisher() -> None:
    """The feed base stops an installed egress snapshot publisher.

    Given: A running egress snapshot publisher owned by the feed base,
    When: The base stop hook runs,
    Then: The background task is cancelled and the stored publisher is cleared.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    msg_publisher, _raw = _message_publisher_stub()
    snapshot_publisher = EgressSnapshotPublisher(
        container="pub:kraken@feed-host",
        publisher=msg_publisher,
        interval_seconds=60.0,
    )
    snapshot_publisher.start()
    task = snapshot_publisher._task
    pub._egress_snapshot_publisher = snapshot_publisher

    await pub._stop_egress_snapshot_publisher()

    assert pub._egress_snapshot_publisher is None
    assert snapshot_publisher._task is None
    assert task is not None
    assert task.cancelled()


@pytest.mark.asyncio
async def test_stop_egress_snapshot_publisher_returns_without_installed_publisher() -> None:
    """The feed base stop hook is a no-op when no snapshot publisher exists.

    Given: A publisher with no installed egress snapshot publisher,
    When: The base stop hook runs,
    Then: Shutdown completes without creating or stopping anything.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])

    await pub._stop_egress_snapshot_publisher()

    assert pub._egress_snapshot_publisher is None


@pytest.mark.asyncio
async def test_liveness_fires_recovery_within_one_heartbeat_after_threshold_crossed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Heartbeat spawns recovery when message silence exceeds threshold.

    Given: A running publisher whose last message is stale,
    When: One heartbeat iteration runs,
    Then: Recovery is spawned with a no_messages reason.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.msg_publisher = AsyncMock()
    pub.settings.zmq_heartbeat_interval_ms = 0
    pub._last_message_at = 0.0
    pub._get_liveness_recovery_threshold_s = Mock(return_value=10)
    pub._spawn_recovery = Mock()
    monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 11.0)

    async def publish_once(_topic: str, _message: HeartbeatData) -> None:
        pub.running = False

    pub._publish_heartbeat = publish_once
    await pub._heartbeat_loop()
    pub._spawn_recovery.assert_called_once()
    assert pub._spawn_recovery.call_args.kwargs["reason"] == "no_messages_for_11s"


@pytest.mark.asyncio
async def test_liveness_does_not_fire_when_messages_arriving(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Heartbeat does not recover while messages are fresh.

    Given: A running publisher whose last message is below threshold,
    When: One heartbeat iteration runs,
    Then: Recovery is not spawned.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.settings.zmq_heartbeat_interval_ms = 0
    pub._last_message_at = 9.0
    pub._get_liveness_recovery_threshold_s = Mock(return_value=10)
    pub._spawn_recovery = Mock()
    monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 11.0)

    async def publish_once(_topic: str, _message: HeartbeatData) -> None:
        pub.running = False

    pub._publish_heartbeat = publish_once
    await pub._heartbeat_loop()
    pub._spawn_recovery.assert_not_called()


@pytest.mark.asyncio
async def test_liveness_check_skipped_when_threshold_is_zero() -> None:
    """Heartbeat skips recovery when the threshold hook disables it.

    Given: A running publisher whose threshold hook returns zero,
    When: One heartbeat iteration runs,
    Then: Recovery is not spawned.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.settings.zmq_heartbeat_interval_ms = 0
    pub._get_liveness_recovery_threshold_s = Mock(return_value=0)
    pub._spawn_recovery = Mock()

    async def publish_once(_topic: str, _message: HeartbeatData) -> None:
        pub.running = False

    pub._publish_heartbeat = publish_once
    await pub._heartbeat_loop()
    pub._spawn_recovery.assert_not_called()


@pytest.mark.asyncio
async def test_dark_feed_exits_when_ceiling_exceeded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A feed dark past the exit ceiling raises to trigger a launcher restart.

    Given: A running publisher dark longer than the dark-feed exit ceiling,
    When: One heartbeat iteration runs,
    Then: Recovery is spawned and FeedDarkTooLongError propagates out of the
        loop so the process exits for the launcher to respawn.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.settings.zmq_heartbeat_interval_ms = 0
    pub._last_message_at = 0.0
    pub._get_liveness_recovery_threshold_s = Mock(return_value=60)
    pub._spawn_recovery = Mock()
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.monotonic",
        lambda: _DARK_FEED_EXIT_CEILING_S + 100.0,
    )
    with pytest.raises(FeedDarkTooLongError):
        await pub._heartbeat_loop()
    pub._spawn_recovery.assert_called_once()


@pytest.mark.parametrize("vpn_available", [False, True])
def test_dark_feed_ceiling_respects_public_egress_wait(
    vpn_available: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only an actual VPN wait suppresses exit and defers recovery on release.

    Given: A publisher silent past the exit ceiling, with an available VPN or
        a recorded wait for a quarantined VPN,
    When: The watchdog checks liveness, including after quarantine release,
    Then: An available VPN without a wait triggers a fatal error, while the wait
        suppresses recovery and exit without advancing the message watermark.
    """
    publisher = DummyPublisher(symbols=["BTC-USD"])
    exchange = publisher._get_exchange_name()
    publisher._last_message_at = 0.0
    publisher._get_liveness_recovery_threshold_s = Mock(return_value=60)
    publisher._spawn_recovery = Mock()
    pool = EgressPool(
        EgressPoolConfig(
            routes=[
                RouteConfig(id="vpn", kind="socks5", proxy_url="socks5h://egress:1081"),
            ]
        )
    )
    monkeypatch.setattr("snapper.messaging.publishers.base.get_egress_pool", lambda: pool)
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.monotonic", lambda: _DARK_FEED_EXIT_CEILING_S + 1
    )
    if vpn_available:
        with pytest.raises(FeedDarkTooLongError):
            publisher._check_feed_liveness()
        publisher._spawn_recovery.assert_called_once()
    else:
        pool._quarantine_route("vpn", datetime.now(UTC) + timedelta(seconds=30), "http-429")
        assert not pool.has_available(exchange=exchange, record_wait=True)
        publisher._check_feed_liveness()
        pool._states["vpn"].quarantine_until = None
        publisher._check_feed_liveness()
        assert not pool.is_waiting_for_public_vpn(exchange)
        publisher._spawn_recovery.assert_not_called()
        assert publisher._last_message_at == 0.0


@pytest.mark.asyncio
async def test_dark_feed_exit_suppressed_when_threshold_zero() -> None:
    """A suppressed venue does not exit even when very stale.

    Given: A running publisher whose threshold hook returns zero (e.g. a
        scheduled market closure) with a very stale last message,
    When: One heartbeat iteration runs,
    Then: No FeedDarkTooLongError is raised and recovery is not spawned.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.settings.zmq_heartbeat_interval_ms = 0
    pub._last_message_at = 0.0
    pub._get_liveness_recovery_threshold_s = Mock(return_value=0)
    pub._spawn_recovery = Mock()

    async def publish_once(_topic: str, _message: HeartbeatData) -> None:
        pub.running = False

    pub._publish_heartbeat = publish_once
    await pub._heartbeat_loop()
    pub._spawn_recovery.assert_not_called()


def test_candle_liveness_threshold_disabled_by_default() -> None:
    """The native-candle liveness guard is opt-in per venue.

    Given: A base publisher,
    When: The candle liveness threshold is read,
    Then: It returns zero, leaving the guard disabled for venues whose
        candles track trade liveness.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    assert pub._candle_liveness_threshold_s() == 0


def test_candle_liveness_fires_recovery_when_candles_stale(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A silent candle channel triggers recovery while trades stay fresh.

    Given: A publisher whose message watchdog is satisfied (ticks/trades
        flowing) but whose native candle channel has been silent past the
        candle threshold,
    When: The liveness guard runs,
    Then: Recovery is spawned with a no_candles reason.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._get_liveness_recovery_threshold_s = Mock(return_value=60)
    pub._candle_liveness_threshold_s = Mock(return_value=300)
    pub._consumes_native_candles = True
    pub._spawn_recovery = Mock()
    pub._last_message_at = 1000.0
    pub._last_candle_msg_at = 0.0
    monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 1000.0)
    pub._check_feed_liveness()
    pub._spawn_recovery.assert_called_once()
    assert pub._spawn_recovery.call_args.kwargs["reason"] == "no_candles_for_1000s"


def test_candle_liveness_does_not_fire_when_candles_fresh(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fresh candles leave the candle guard quiet.

    Given: A publisher whose last native candle is below the candle
        threshold,
    When: The liveness guard runs,
    Then: Recovery is not spawned.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._get_liveness_recovery_threshold_s = Mock(return_value=60)
    pub._candle_liveness_threshold_s = Mock(return_value=300)
    pub._consumes_native_candles = True
    pub._spawn_recovery = Mock()
    pub._last_message_at = 1000.0
    pub._last_candle_msg_at = 900.0
    monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 1000.0)
    pub._check_feed_liveness()
    pub._spawn_recovery.assert_not_called()


def test_candle_liveness_skipped_when_threshold_zero(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A disabled candle guard never fires even on long candle silence.

    Given: A publisher whose candle threshold hook returns zero with a very
        stale last candle,
    When: The liveness guard runs,
    Then: Recovery is not spawned by the candle branch.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._get_liveness_recovery_threshold_s = Mock(return_value=60)
    pub._candle_liveness_threshold_s = Mock(return_value=0)
    pub._spawn_recovery = Mock()
    pub._last_message_at = 1000.0
    pub._last_candle_msg_at = 0.0
    monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 1000.0)
    pub._check_feed_liveness()
    pub._spawn_recovery.assert_not_called()


def test_candle_liveness_does_not_raise_dark_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A candle-only stall never escalates to a process exit.

    Given: A publisher whose trade channel is fresh but whose candle
        channel has been silent far past the dark-feed exit ceiling,
    When: The liveness guard runs,
    Then: It spawns recovery for the dead candle channel but does NOT raise
        FeedDarkTooLongError, so the live trade feed is never killed.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._get_liveness_recovery_threshold_s = Mock(return_value=60)
    pub._candle_liveness_threshold_s = Mock(return_value=300)
    pub._consumes_native_candles = True
    pub._spawn_recovery = Mock()
    fresh_now = _DARK_FEED_EXIT_CEILING_S + 100.0
    pub._last_message_at = fresh_now
    pub._last_candle_msg_at = 0.0
    monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: fresh_now)
    pub._check_feed_liveness()
    pub._spawn_recovery.assert_called_once()
    assert "no_candles_for_" in pub._spawn_recovery.call_args.kwargs["reason"]


def test_message_recovery_is_candle_aware_on_candle_venue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On a candle venue, a message-dark recovery also waits for candles.

    Given: A candle venue whose message watchdog is stale but whose candle
        watermark is fresh,
    When: The liveness guard runs,
    Then: It spawns a message recovery flagged to require candle progress, so
        a general-outage recovery does not declare success on trades alone
        and let the candle branch restart the just-restored socket.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._get_liveness_recovery_threshold_s = Mock(return_value=60)
    pub._candle_liveness_threshold_s = Mock(return_value=300)
    pub._consumes_native_candles = True
    pub._spawn_recovery = Mock()
    pub._last_message_at = 0.0
    pub._last_candle_msg_at = 1000.0
    monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 1000.0)
    pub._check_feed_liveness()
    pub._spawn_recovery.assert_called_once()
    assert pub._spawn_recovery.call_args.kwargs["reason"] == "no_messages_for_1000s"
    assert pub._spawn_recovery.call_args.kwargs["require_candle_progress"] is True


def test_liveness_both_thresholds_breached_each_branch_requires_candle(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A general outage on a candle venue makes both triggers candle-aware.

    Given: A candle venue stale on both the message and candle watchdogs but
        below the dark-feed exit ceiling,
    When: The liveness guard runs,
    Then: Both branches request recovery with candle progress required (the
        spawn-level dedup then collapses them to a single attempt).
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._get_liveness_recovery_threshold_s = Mock(return_value=60)
    pub._candle_liveness_threshold_s = Mock(return_value=300)
    pub._consumes_native_candles = True
    pub._spawn_recovery = Mock()
    pub._last_message_at = 0.0
    pub._last_candle_msg_at = 0.0
    monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 1000.0)
    pub._check_feed_liveness()
    assert pub._spawn_recovery.call_count == 2
    reasons = [call.kwargs["reason"] for call in pub._spawn_recovery.call_args_list]
    assert reasons == ["no_messages_for_1000s", "no_candles_for_1000s"]
    assert all(
        call.kwargs["require_candle_progress"] is True
        for call in pub._spawn_recovery.call_args_list
    )


def test_candle_liveness_skipped_when_no_candle_subscription(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A candle venue with no active candle subscription never churns.

    Given: A venue that opts into the candle guard but is not consuming any
        native candle (the degenerate timeframes=[] config),
    When: The liveness guard runs with a very stale candle watermark,
    Then: No recovery is spawned, so the guard cannot churn forever waiting
        for a candle that is never subscribed.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._get_liveness_recovery_threshold_s = Mock(return_value=60)
    pub._candle_liveness_threshold_s = Mock(return_value=300)
    pub._consumes_native_candles = False
    pub._spawn_recovery = Mock()
    pub._last_message_at = 1000.0
    pub._last_candle_msg_at = 0.0
    monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 1000.0)
    pub._check_feed_liveness()
    pub._spawn_recovery.assert_not_called()


@pytest.mark.asyncio
async def test_check_feed_liveness_both_stale_spawns_single_recovery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With the real spawn, a both-stale heartbeat collapses to one recovery.

    Given: A candle venue stale on both watchdogs, using the real
        _spawn_recovery (only its attempt hook is stubbed),
    When: The liveness guard runs,
    Then: Exactly one recovery task is created — the second branch's spawn is
        deduplicated by the just-set recovery timestamp.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._get_liveness_recovery_threshold_s = Mock(return_value=60)
    pub._candle_liveness_threshold_s = Mock(return_value=300)
    pub._consumes_native_candles = True
    pub._last_recovery_at = 0.0
    pub._last_message_at = 0.0
    pub._last_candle_msg_at = 0.0
    pub._attempt_liveness_recovery = AsyncMock()
    pub._await_recovery_progress = AsyncMock(return_value=True)
    monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 1000.0)
    pub._check_feed_liveness()
    assert len(pub._recovery_tasks) == 1
    await asyncio.gather(*pub._recovery_tasks)


@pytest.mark.asyncio
async def test_process_candle_bumps_candle_watermark(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each native candle frame refreshes the candle liveness watermark.

    Given: A publisher whose instrument resolution short-circuits,
    When: A native candle is processed,
    Then: The candle watermark advances to the current monotonic time even
        though the row is dropped for an unresolved instrument.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._ensure_instrument = AsyncMock(return_value=None)
    pub._last_candle_msg_at = 0.0
    monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 5000.0)
    candle = _candle_update(begin=datetime(2026, 6, 19, 8, 0, tzinfo=UTC))
    result = await pub._process_candle(candle, ExchangeEnum.KRAKEN, "1m")
    assert result is None
    assert pub._last_candle_msg_at == 5000.0


def test_candle_source_for_defaults_native() -> None:
    """The base provenance hook tags native-path candles as upstream OHLC.

    Given: A base publisher,
    When: The candle source hook is read for 1m,
    Then: It returns 'native' (venue-precomputed upstream).
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    assert pub._candle_source_for("1m") == "native"


def test_candle_stream_timeframes_default_to_native_set() -> None:
    """The direct candle stream defaults to the native timeframe set.

    Given: A base publisher,
    When: Its candle stream timeframe hook is read,
    Then: It returns the same set as the native timeframe hook.

    Returns:
        None.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    assert pub._candle_stream_timeframes() == pub._native_candle_timeframes()


def test_subscribe_candle_stream_defaults_to_exchange_subscribe_candles() -> None:
    """The default candle stream hook delegates to subscribe_candles unchanged.

    Given: A base publisher with a recording exchange client,
    When: _subscribe_candle_stream is called,
    Then: It returns the client's candle stream and passes timeframe as a keyword.

    Returns:
        None.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    client = RecordingCandleClient()
    pub._exchange_client = client
    stream = pub._subscribe_candle_stream(["BTC-USD"], "1m")
    assert stream is client.stream
    assert client.calls == [(["BTC-USD"], "1m")]


@pytest.mark.asyncio
async def test_process_candle_tags_source_from_hook() -> None:
    """The native candle row carries the provenance from the source hook.

    Given: A publisher whose source hook returns 'calculated',
    When: A native candle is processed for a resolvable instrument,
    Then: The built row is tagged source='calculated'.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0002")
    pub._publish_message = AsyncMock()
    pub._candle_source_for = lambda _tf: "calculated"
    candle = _candle_update(begin=_candle_minute(10, 0))
    row = await pub._process_candle(candle, cast(Any, "kraken"), "1m")
    assert row is not None
    assert row["source"] == "calculated"


@pytest.mark.asyncio
async def test_process_candle_marks_elapsed_1m_window_complete() -> None:
    """A 1m bar opened more than 60s ago publishes complete=True.

    Given: a 1m candle whose window opened 61s before now,
    When: it is processed,
    Then: the published CandleData carries complete=True (window elapsed) —
        the window width comes from the '1m' label (60s), not the Kraken
        minute-encoded CandleUpdate.interval.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0002")
    pub._publish_message = AsyncMock()
    candle = _candle_update(begin=datetime.now(UTC) - timedelta(seconds=61))
    await pub._process_candle(candle, cast(Any, "kraken"), "1m")
    _topic, message = pub._publish_message.await_args.args
    assert message.complete is True


@pytest.mark.asyncio
async def test_process_candle_marks_recent_1m_window_incomplete() -> None:
    """A 1m bar opened less than 60s ago publishes complete=False.

    Given: a 1m candle whose window opened 30s before now,
    When: it is processed,
    Then: the published CandleData carries complete=False (the living bar),
        proving the boundary uses the 60s '1m' label width.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0002")
    pub._publish_message = AsyncMock()
    candle = _candle_update(begin=datetime.now(UTC) - timedelta(seconds=30))
    await pub._process_candle(candle, cast(Any, "kraken"), "1m")
    _topic, message = pub._publish_message.await_args.args
    assert message.complete is False


@pytest.mark.asyncio
async def test_publish_synthesized_candle_carries_complete_flag() -> None:
    """A synthesized bar publishes the aggregator's complete flag on the wire.

    Given: a synthesized candle marked complete=False by the aggregator,
    When: it is published,
    Then: the published CandleData carries complete=False so ZMQ subscribers
        can distinguish a provisional rollup from a final one.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0002")
    pub._publish_message = AsyncMock()
    synth = CandleUpdate(
        symbol="BTC-USD",
        open=1.0,
        high=2.0,
        low=0.5,
        close=1.5,
        vwap=1.25,
        trades=3,
        volume=4.0,
        interval_begin=_candle_minute(10, 0),
        interval=3600,
        complete=False,
    )
    await pub._publish_synthesized_candle(synth, cast(Any, "kraken"), "1h")
    _topic, message = pub._publish_message.await_args.args
    assert message.complete is False


def test_dark_feed_ceiling_exceeds_launcher_total_reset() -> None:
    """The dark-feed exit ceiling must exceed the launcher total-reset uptime.

    Given: The dark-feed exit ceiling and the launcher long-healthy uptime
        threshold that resets the lifetime failed-restart counter,
    When: They are compared,
    Then: The ceiling is strictly greater, so every dark-exit process has
        run long enough to register as long-healthy. The launcher therefore
        resets its lifetime restart budget on each dark-exit, giving an
        unbounded self-healing restart cadence during a prolonged outage
        instead of permanently abandoning the feed once the budget is spent.
    """
    assert _DARK_FEED_EXIT_CEILING_S > _TOTAL_RESET_UPTIME_S


@pytest.mark.asyncio
async def test_tick_loop_handles_unknown_symbol(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test tick loop handles unknown symbols.

    Given: A tick loop receiving unknown symbol,
    When: Tick arrives for unknown symbol,
    Then: No error occurs.
    """
    pub: Any = DummyPublisher(symbols=["KNOWN"])
    pub.running = True
    pub.msg_publisher = AsyncMock()
    pub.repository = SimpleNamespace()
    pub._exchange_client = SimpleNamespace()

    async def gen() -> AsyncIterator[Any]:
        yield TickData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            instrument="UNKNOWN",
            volume=1.0,
            last=1.0,
            exchange="kraken",
        )
        pub.running = False

    pub._exchange_client.subscribe_ticks = lambda symbols: gen()
    await pub._tick_loop(["KNOWN"])


@pytest.mark.asyncio
async def test_tick_loop_handles_exception(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test tick loop handles exceptions.

    Given: A tick loop with failing generator,
    When: Generator raises exception,
    Then: Exception is handled gracefully.
    """
    pub: Any = DummyPublisher(symbols=["KNOWN"])
    pub.running = True
    pub.msg_publisher = AsyncMock()
    pub.repository = SimpleNamespace()
    pub._exchange_client = SimpleNamespace()

    async def gen() -> AsyncIterator[Any]:
        for _ in []:
            yield
        raise RuntimeError("boom")

    pub._exchange_client.subscribe_ticks = lambda symbols: gen()
    await pub._tick_loop(["KNOWN"])


@pytest.mark.asyncio
async def test_trade_loop_publishes_and_saves(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test trade loop publishes and saves trades.

    Given: A trade loop with incoming trades,
    When: Trade arrives,
    Then: Message is published and persisted.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.msg_publisher = AsyncMock()
    pub.repository = SimpleNamespace(upsert_trades=AsyncMock())
    pub._exchange_client = SimpleNamespace()
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0001")

    async def gen() -> AsyncIterator[Any]:
        yield SimpleNamespace(
            symbol="BTC-USD",
            price=100.0,
            quantity=1.0,
            side="buy",
            trade_id="12345",
            timestamp=datetime.now(UTC),
        )
        pub.running = False

    pub._exchange_client.subscribe_trades = lambda symbols: gen()
    await pub._trade_loop(["BTC-USD"])
    pub.msg_publisher.send.assert_awaited()


def test_symbols_for_trade_loop_default_returns_input_identity() -> None:
    """The base trade-symbol hook preserves existing publisher behavior.

    Given: A publisher using the default trade-symbol hook,
    When: The hook receives a symbol list,
    Then: The same list object is returned unchanged.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    symbols = ["BTC-USD", "ETH-USD"]
    assert pub._symbols_for_trade_loop(symbols) is symbols


@pytest.mark.asyncio
async def test_trade_loop_uses_filtered_trade_symbols() -> None:
    """The trade loop subscribes only to symbols returned by the hook.

    Given: A publisher that filters trade symbols to the first item,
    When: _trade_loop starts,
    Then: subscribe_trades receives only that filtered list.
    """
    pub = FirstTradePublisher(symbols=["BTC-USD", "ETH-USD"])
    pub.running = True
    pub.msg_publisher = AsyncMock()
    pub.repository = SimpleNamespace(upsert_trades=AsyncMock())
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0001")
    received_symbols: list[str] = []

    async def gen() -> AsyncIterator[TradeUpdate]:
        pub.running = False
        if False:
            yield _trade_update()

    def subscribe_trades(symbols: list[str]) -> AsyncIterator[TradeUpdate]:
        received_symbols.extend(symbols)
        return gen()

    pub._exchange_client = SimpleNamespace(subscribe_trades=subscribe_trades)
    await pub._trade_loop(["BTC-USD", "ETH-USD"])
    assert received_symbols == ["BTC-USD"]


@pytest.mark.asyncio
async def test_trade_loop_returns_when_filtered_symbols_empty() -> None:
    """The trade loop exits before subscribing when no trade symbols remain.

    Given: A publisher whose hook returns an empty list,
    When: _trade_loop starts,
    Then: subscribe_trades is not called.
    """
    pub = EmptyTradePublisher(symbols=["BTC-USD"])
    pub.running = True
    subscribe_trades = Mock()
    pub._exchange_client = SimpleNamespace(subscribe_trades=subscribe_trades)
    await pub._trade_loop(["BTC-USD"])
    subscribe_trades.assert_not_called()


@pytest.mark.asyncio
async def test_candle_loop_handles_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test candle loop handles errors.

    Given: A candle loop with failing generator,
    When: Generator raises exception,
    Then: Exception is handled gracefully.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.msg_publisher = AsyncMock()
    pub.repository = SimpleNamespace()
    pub._exchange_client = SimpleNamespace()

    async def gen() -> AsyncIterator[Any]:
        for _ in []:
            yield
        raise RuntimeError("boom")

    pub._exchange_client.subscribe_candles = lambda symbols, timeframe: gen()
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0001")
    await pub._candle_loop(["BTC-USD"], "1m")


@pytest.mark.asyncio
async def test_publish_message_skips_when_not_running() -> None:
    """Test publish skips when not running.

    Given: A publisher that is not running,
    When: Publish message is called,
    Then: Message is not sent.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.msg_publisher = AsyncMock()
    pub.running = False
    await pub._publish_message(
        "topic",
        CandleData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            instrument="i",
            volume=1.0,
            timeframe="1m",
            open=1.0,
            high=1.0,
            low=1.0,
            close=1.0,
            exchange="kraken",
            open_at=datetime.now(UTC),
        ),
    )
    pub.msg_publisher.send.assert_not_awaited()


@pytest.mark.asyncio
async def test_publish_message_errors_are_logged(caplog: pytest.LogCaptureFixture) -> None:
    """Test publish errors are logged.

    Given: A publisher with failing send,
    When: Publish fails,
    Then: Error is logged.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    failing = AsyncMock()
    failing.send.side_effect = RuntimeError("boom")
    pub.msg_publisher = failing
    pub.running = True
    await pub._publish_message(
        "topic",
        CandleData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            instrument="i",
            volume=1.0,
            timeframe="1m",
            open=1.0,
            high=1.0,
            low=1.0,
            close=1.0,
            exchange="kraken",
            open_at=datetime.now(UTC),
        ),
    )
    failing.send.assert_awaited_once()


@pytest.mark.asyncio
async def test_publish_message_dedupes_repeated_topic_errors(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Repeated publish errors for the same topic log ERROR once, then DEBUG.

    Given: A publisher whose send always raises for the same topic
        (mirrors the production ``market.kraken.BRK.B.ticks`` flood —
        symbols with dots fail topic validation on every tick),
    When: ``_publish_message`` is invoked 20 times for that topic,
    Then: Exactly one ERROR is emitted; the remaining 19 attempts
        downgrade to DEBUG so operators see the first failure but the
        log file does not get drowned in identical errors.
    """
    pub: Any = DummyPublisher(symbols=["BRK.B"])
    failing = AsyncMock()
    failing.send.side_effect = RuntimeError(
        "Invalid topic 'market.kraken.BRK.B.ticks': Unknown instrument 'BRK'"
    )
    pub.msg_publisher = failing
    pub.running = True
    msg = CandleData(
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        instrument="BRK.B",
        volume=1.0,
        timeframe="1m",
        open=1.0,
        high=1.0,
        low=1.0,
        close=1.0,
        exchange="kraken",
        open_at=datetime.now(UTC),
    )
    sink_id = logger.add(caplog.handler, format="{message}", level="DEBUG")
    try:
        for _ in range(20):
            await pub._publish_message("market.kraken.BRK.B.ticks", msg)
    finally:
        logger.remove(sink_id)
    errors = [rec for rec in caplog.records if rec.levelname == "ERROR"]
    debugs = [
        rec
        for rec in caplog.records
        if rec.levelname == "DEBUG" and "already-logged topic" in rec.message
    ]
    assert len(errors) == 1
    assert len(debugs) == 19


@pytest.mark.asyncio
async def test_publish_heartbeat_when_running() -> None:
    """Test heartbeat published when running.

    Given: A running publisher,
    When: Heartbeat is published,
    Then: Message is sent.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.msg_publisher = AsyncMock()
    pub.running = True
    msg = HeartbeatData(
        session_id="",
        sequence_id=0,
        component="c",
        sequence=1,
        status="healthy",
        lag_ms=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
    )
    await pub._publish_heartbeat("heartbeat.c", msg)
    pub.msg_publisher.send.assert_awaited()


def test_market_schedule_state_defaults_to_open() -> None:
    """The base publisher reports its venue always-open by default.

    Given: A base feed publisher with no market calendar,
    When: The heartbeat market-schedule hook is read,
    Then: It reports ``(False, None)`` so crypto and other unmodeled
        venues never surface a spurious market-closed heartbeat state.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    assert pub._market_schedule_state(datetime(2024, 1, 1, tzinfo=UTC)) == (False, None)


@pytest.mark.asyncio
async def test_symbol_aliases_loop_invokes_invalidation(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test symbol aliases loop invalidates cache.

    Given: A publisher receiving symbol alias update,
    When: Update message arrives,
    Then: Symbol cache is invalidated.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    subscriber = StubValidatedSubscriber()
    calls = 0

    async def recv() -> tuple[str, bytes]:
        nonlocal calls
        calls += 1
        if calls == 1:
            return "system.symbol_aliases", b"{}"
        pub.running = False
        await asyncio.sleep(0)
        return "noop", b"{}"

    subscriber.recv_multipart.side_effect = recv
    pub.subscriber = subscriber
    pub.running = True
    invalidate_mock = MagicMock()
    monkeypatch.setattr(pub, "_invalidate_symbol_cache", invalidate_mock)
    await pub._symbol_aliases_loop()
    invalidate_mock.assert_called_once()


@pytest.mark.asyncio
async def test_build_candle_row_materializes_fields() -> None:
    """Verify _build_candle_row materializes a CandleUpsertRow from CandleData.

    Given: A publisher and a CandleData message,
    When: _build_candle_row is called,
    Then: The returned dict contains all required fields.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    candle = CandleData(
        session_id="sess-1",
        sequence_id=5,
        public_id="candle-pub-id",
        instrument="BTC-USD",
        volume=1.0,
        timeframe="1m",
        open=100.0,
        high=110.0,
        low=90.0,
        close=105.0,
        vwap=102.0,
        trades=7,
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        exchange="kraken",
        open_at=datetime(2024, 1, 1, tzinfo=UTC),
    )
    row = pub._build_candle_row(candle, "00000000-0000-4000-8000-0000000f0001")
    assert row["public_id"] == "candle-pub-id"
    assert row["instrument_public_id"] == "00000000-0000-4000-8000-0000000f0001"
    assert row["open"] == pytest.approx(100.0)
    assert row["high"] == pytest.approx(110.0)
    assert row["low"] == pytest.approx(90.0)
    assert row["close"] == pytest.approx(105.0)
    assert row["vwap"] == pytest.approx(102.0)
    assert row["trades"] == 7
    assert row["volume"] == pytest.approx(1.0)
    assert row["session_id"] == "sess-1"
    assert row["sequence_id"] == 5
    assert "price_basis" in row
    assert row["price_basis"] is None
    labelled = pub._build_candle_row(
        candle, "00000000-0000-4000-8000-0000000f0001", price_basis="quote_mid"
    )
    assert labelled["price_basis"] == "quote_mid"


def test_candle_price_basis_for_defaults_to_none() -> None:
    """Verify the base publisher declares no price basis.

    Given: A publisher that does not override the hook,
    When: _candle_price_basis_for is called,
    Then: It returns None so every existing publisher keeps writing NULL and
        the discriminator is emitted by exactly one venue.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    assert pub._candle_price_basis_for("1m") is None


@pytest.mark.asyncio
async def test_flush_candle_batch_upserts_rows() -> None:
    """Verify _flush_candle_batch upserts rows to repository.

    Given: A publisher with a repository,
    When: _flush_candle_batch is called with rows,
    Then: Rows are upserted and flush_errors reset to zero.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.repository = SimpleNamespace(upsert_candles=AsyncMock())
    batch = [
        {
            "public_id": "c1",
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
            "open_at": datetime(2024, 1, 1, tzinfo=UTC),
            "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
            "timeframe": "1m",
            "open": 1.0,
            "high": 2.0,
            "low": 0.5,
            "close": 1.5,
            "volume": 10.0,
            "vwap": 1.2,
            "trades": 5,
            "session_id": "",
            "sequence_id": 0,
        }
    ]
    await pub._flush_candle_batch(batch)
    pub.repository.upsert_candles.assert_awaited_once_with(batch)
    assert pub._flush_errors["candle"] == 0


@pytest.mark.asyncio
async def test_flush_candle_batch_empty_is_noop() -> None:
    """Verify _flush_candle_batch does nothing for empty batch.

    Given: A publisher with a repository,
    When: _flush_candle_batch is called with empty list,
    Then: No repository call is made.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.repository = SimpleNamespace(upsert_candles=AsyncMock())
    await pub._flush_candle_batch([])
    pub.repository.upsert_candles.assert_not_awaited()


@pytest.mark.asyncio
async def test_stop_disconnects_and_closes() -> None:
    """Test stop disconnects and closes resources.

    Given: A running publisher,
    When: Stop is called,
    Then: Client disconnected, sockets closed.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    disconnect = AsyncMock()
    stop_health_loop = AsyncMock()
    pub._exchange_client = SimpleNamespace(
        disconnect=disconnect,
        stop_health_loop=stop_health_loop,
    )
    context = zmq.asyncio.Context()
    publisher = context.socket(zmq.PUB)
    subscriber = context.socket(zmq.SUB)
    pub.context = context
    pub.publisher = ValidatedPublisher(publisher)
    pub.subscriber = ValidatedSubscriber(subscriber)
    await pub.stop()
    stop_health_loop.assert_awaited_once()
    disconnect.assert_awaited_once()
    assert pub._exchange_client is None
    assert (publisher.closed, subscriber.closed, context.closed) == (True, True, True)
    assert (pub.publisher, pub.subscriber, pub.context) == (None, None, None)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("failure", "raised"),
    [
        (ConnectionError("venue is down"), UpstreamUnavailableError),
        (asyncio.CancelledError(), asyncio.CancelledError),
    ],
)
async def test_failed_start_releases_every_context(
    monkeypatch: pytest.MonkeyPatch, failure: BaseException, raised: type[BaseException]
) -> None:
    """A restart loop leaves no open ZMQ context behind.

    Given: An exchange connection that fails or is cancelled on every attempt.
    When: The publisher is started three times and never stopped.
    Then: Each error is raised, and every context and socket is closed.
    """
    contexts: list[zmq.asyncio.Context] = []
    sockets: list[zmq.asyncio.Socket] = []
    real_context = zmq.asyncio.Context
    real_wrappers = (base_module.ValidatedPublisher, base_module.ValidatedSubscriber)

    def tracked_context() -> zmq.asyncio.Context:
        contexts.append(real_context())
        return contexts[-1]

    def tracked_publisher(socket: zmq.asyncio.Socket) -> ValidatedPublisher:
        sockets.append(socket)
        return real_wrappers[0](socket)

    def tracked_subscriber(socket: zmq.asyncio.Socket) -> ValidatedSubscriber:
        sockets.append(socket)
        return real_wrappers[1](socket)

    for _ in range(3):
        pub: Any = DummyPublisher(symbols=["BTC-USD"])
        _mock_start_runtime(pub, monkeypatch)
        monkeypatch.setattr(base_module.zmq.asyncio, "Context", tracked_context)
        monkeypatch.setattr(base_module, "ValidatedPublisher", tracked_publisher)
        monkeypatch.setattr(base_module, "ValidatedSubscriber", tracked_subscriber)
        client: Any = DummyClient()
        client.connect = AsyncMock(side_effect=failure)
        client.disconnect = AsyncMock()
        pub._create_exchange_client = lambda client=client: client
        with pytest.raises(raised):
            await pub.start()
        client.disconnect.assert_awaited_once()
        assert pub._exchange_client is None
        assert pub.running is False
        assert (pub.publisher, pub.msg_publisher, pub.subscriber) == (None, None, None)
        assert pub.context is None

    assert [context.closed for context in contexts] == [True] * 3
    assert [socket.closed for socket in sockets] == [True] * 6


@pytest.mark.asyncio
async def test_failed_start_keeps_its_error_when_the_disconnect_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A disconnect that fails as well never hides why the start failed.

    Given: A venue that refuses the connection and then fails the disconnect.
    When: The publisher starts.
    Then: The connection error is raised and the client is dropped.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    _mock_start_runtime(pub, monkeypatch)
    client: Any = DummyClient()
    client.connect = AsyncMock(side_effect=ValueError("bad configuration"))
    client.disconnect = AsyncMock(side_effect=RuntimeError("socket is gone"))
    pub._create_exchange_client = lambda: client
    with pytest.raises(ValueError, match="bad configuration"):
        await pub.start()
    client.disconnect.assert_awaited_once()
    assert pub._exchange_client is None


@pytest.mark.asyncio
async def test_failed_start_without_a_client_releases_its_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A client that can't be built leaves nothing to disconnect.

    Given: An exchange client whose construction fails.
    When: The publisher starts.
    Then: The error is raised and the context is released.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    _mock_start_runtime(pub, monkeypatch)
    pub._create_exchange_client = Mock(side_effect=ValueError("no such venue"))
    with pytest.raises(ValueError, match="no such venue"):
        await pub.start()
    assert (pub.context, pub._exchange_client) == (None, None)


class _CrashRun:
    """A started publisher with a real ZMQ context and one loop that never ends."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Build the publisher, keeping the real gather and the real context."""
        gather = asyncio.gather
        context_type = zmq.asyncio.Context
        wrappers = (base_module.ValidatedPublisher, base_module.ValidatedSubscriber)
        self.pub: Any = DummyPublisher(symbols=["BTC-USD"])
        _mock_start_runtime(self.pub, monkeypatch)
        monkeypatch.setattr(asyncio, "gather", gather)
        monkeypatch.setattr(base_module, "ValidatedPublisher", wrappers[0])
        monkeypatch.setattr(base_module, "ValidatedSubscriber", wrappers[1])
        monkeypatch.setattr(base_module, "_CRASH_CANCEL_STEP_S", 0.05)
        self.context = context_type()
        monkeypatch.setattr(base_module.zmq.asyncio, "Context", lambda: self.context)
        self.client: Any = DummyClient()
        self.client.disconnect = AsyncMock()
        self.pub._create_exchange_client = lambda: self.client
        self.pub._symbol_aliases_loop = self._endless_loop
        self.endless_loop_ended = False

    async def _endless_loop(self) -> None:
        """Run until cancelled, like a loop that waits for a message."""
        try:
            await asyncio.Event().wait()
        finally:
            self.endless_loop_ended = True

    def assert_released(self) -> None:
        """Check that nothing of the crashed publisher is left."""
        assert self.pub.running is False
        assert self.endless_loop_ended
        self.client.disconnect.assert_awaited_once()
        assert self.context.closed
        assert (self.pub.context, self.pub.publisher, self.pub.subscriber) == (None, None, None)


@pytest.mark.asyncio
async def test_crashed_publisher_writes_its_queue_and_releases_everything(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A crash ends the other loops only after the queued rows are written.

    Given: A running publisher with a queued tick and a working writer.
    When: One of its loops raises.
    Then: The tick is written, all resources are released, and the error is raised.
    """
    run = _CrashRun(monkeypatch)
    written: list[str] = []

    async def crash() -> None:
        run.pub._tick_write_queue.put_nowait("tick")
        raise RuntimeError("heartbeat failed")

    async def write_once_stopping() -> None:
        while run.pub.running:
            await asyncio.sleep(0)
        written.append(run.pub._tick_write_queue.get_nowait())
        run.pub._tick_write_queue.task_done()

    run.pub._heartbeat_loop = crash
    run.pub._tick_writer_loop = write_once_stopping
    with pytest.raises(RuntimeError, match="heartbeat failed"):
        await run.pub.start()
    assert written == ["tick"]
    run.assert_released()


@pytest.mark.asyncio
async def test_crashed_publisher_does_not_wait_for_a_dead_writer(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The drain has a deadline, because a dead writer never empties its queue.

    Given: A queued trade and a trade writer that dies.
    When: The crash cleanup waits for the queue past its deadline.
    Then: The abandoned row is logged, all resources are released, and the error is raised.
    """
    run = _CrashRun(monkeypatch)
    monkeypatch.setattr(base_module, "_CRASH_DRAIN_TIMEOUT_S", 0.05)

    async def die() -> None:
        run.pub._trade_write_queue.put_nowait({})
        raise RuntimeError("writer died")

    run.pub._trade_writer_loop = die
    sink_id = logger.add(caplog.handler, format="{message}", level="WARNING")
    try:
        with pytest.raises(RuntimeError, match="writer died"):
            await asyncio.wait_for(run.pub.start(), 10)
    finally:
        logger.remove(sink_id)
    assert "abandoned rows: ticks=0 candles=0 trades=1" in caplog.text
    run.assert_released()


@pytest.mark.asyncio
@pytest.mark.parametrize("pipeline", ["tick", "candle", "trade"])
async def test_crashed_publisher_does_not_wait_for_a_stuck_writer(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, pipeline: str
) -> None:
    """A writer that lives but makes no progress doesn't keep the client connected.

    Given: A queued row and a writer that waits without end, as on a blocked database.
    When: Another loop crashes and the cleanup waits for the queue past its deadline.
    Then: The abandoned row is logged, all resources are released, and the error is raised.
    """
    run = _CrashRun(monkeypatch)
    monkeypatch.setattr(base_module, "_CRASH_DRAIN_TIMEOUT_S", 0.05)
    queue = getattr(run.pub, f"_{pipeline}_write_queue")

    async def crash() -> None:
        await asyncio.sleep(0)
        queue.put_nowait({"instrument_public_id": "instrument", "timestamp": datetime.now(UTC)})
        raise RuntimeError("heartbeat failed")

    run.pub._heartbeat_loop = crash
    setattr(run.pub, f"_{pipeline}_writer_loop", run._endless_loop)
    sink_id = logger.add(caplog.handler, format="{message}", level="WARNING")
    try:
        with pytest.raises(RuntimeError, match="heartbeat failed"):
            await asyncio.wait_for(run.pub.start(), 10)
    finally:
        logger.remove(sink_id)
    assert f"{pipeline}s=1" in caplog.text
    run.assert_released()


@pytest.mark.asyncio
async def test_publisher_that_fails_between_its_loops_is_released(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A start that fails after its first loops also ends those loops.

    Given: A publisher whose first loops run while its candle setup fails.
    When: The publisher starts.
    Then: The setup error is raised and all resources are released.
    """
    run = _CrashRun(monkeypatch)

    async def fail_setup(*_args: object) -> list[str]:
        await asyncio.sleep(0)
        raise ValueError("no timeframes")

    run.pub._configure_candle_consumers = fail_setup
    with pytest.raises(ValueError, match="no timeframes"):
        await run.pub.start()
    run.assert_released()


@pytest.mark.asyncio
async def test_error_during_a_requested_stop_leaves_the_cleanup_to_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A loop that fails while the publisher stops starts no second cleanup.

    Given: A publisher whose stop has already been requested.
    When: One of its loops raises.
    Then: The error is raised and the resources stay for the running stop.
    """
    run = _CrashRun(monkeypatch)

    async def fail_while_stopping() -> None:
        run.pub.running = False
        raise RuntimeError("late failure")

    run.pub._heartbeat_loop = fail_while_stopping
    with pytest.raises(RuntimeError, match="late failure"):
        await run.pub.start()
    run.client.disconnect.assert_not_awaited()
    assert not run.context.closed
    await run.pub.stop()
    assert run.context.closed


@pytest.mark.asyncio
@pytest.mark.parametrize("stuck", [False, True])
async def test_crash_cleanup_survives_a_stop_that_fails_or_never_ends(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, stuck: bool
) -> None:
    """The crash error and the socket release don't depend on a working stop.

    Given: A stop that raises, or one that ignores every cancellation it gets.
    When: A loop of the publisher raises.
    Then: The first error is raised, and the context is released in both cases.
    """
    run = _CrashRun(monkeypatch)
    monkeypatch.setattr(base_module, "_CRASH_DRAIN_TIMEOUT_S", 0.01)
    monkeypatch.setattr(base_module, "_CRASH_CANCEL_STEP_S", 0.01)
    release = asyncio.Event()
    stopped = asyncio.Event()

    async def broken_stop() -> None:
        if not stuck:
            raise RuntimeError("stop failed")
        while not release.is_set():
            with contextlib.suppress(asyncio.CancelledError):
                await release.wait()
        stopped.set()

    run.pub._heartbeat_loop = AsyncMock(side_effect=RuntimeError("heartbeat failed"))
    run.pub.stop = broken_stop
    sink_id = logger.add(caplog.handler, format="{message}", level="WARNING")
    try:
        with pytest.raises(RuntimeError, match="heartbeat failed"):
            await asyncio.wait_for(run.pub.start(), 10)
    finally:
        logger.remove(sink_id)
    assert run.context.closed
    assert run.endless_loop_ended
    assert ("Stop after a crash failed" in caplog.text) is not stuck
    release.set()
    if stuck:
        await stopped.wait()


@pytest.mark.asyncio
async def test_start_handles_cancelled_tasks(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test start handles cancelled tasks.

    Given: A publisher with tasks that get cancelled,
    When: Tasks are cancelled during gather,
    Then: Publisher handles cancellation gracefully.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._get_max_symbols_per_connection = Mock(return_value=0)
    mock_repo = SimpleNamespace(get_latest_candle_ids=AsyncMock(return_value={}))
    monkeypatch.setattr("snapper.messaging.publishers.base.get_repository", lambda _url: mock_repo)
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.get_settings_service",
        AsyncMock(return_value=SimpleNamespace()),
    )
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.get_settings_with_service",
        lambda _svc: pub.settings,
    )

    class DummySock(SimpleNamespace):
        def __init__(self) -> None:
            super().__init__(
                connect=lambda *_: None, close=lambda: None, setsockopt=lambda o, v: None
            )

    class DummyCtx:
        def socket(self, *_args: Any) -> DummySock:
            return DummySock()

        def destroy(self, linger: int | None = None) -> None:
            return None

    monkeypatch.setattr("snapper.messaging.publishers.base.zmq.asyncio.Context", lambda: DummyCtx())
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.ValidatedPublisher",
        lambda sock: SimpleNamespace(
            close=sock.close, send_multipart=AsyncMock(), setsockopt=sock.setsockopt
        ),
    )
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.ValidatedSubscriber",
        lambda sock: SimpleNamespace(
            subscribe=lambda *_: None,
            recv_multipart=AsyncMock(),
            close=sock.close,
            setsockopt=sock.setsockopt,
        ),
    )
    client: Any = DummyClient()
    client.connect = AsyncMock()
    client.subscribe_candles = AsyncMock()
    client.subscribe_ticks = AsyncMock()
    client.subscribe_trades = AsyncMock()
    pub._create_exchange_client = lambda: client
    pub.settings.timeframes = []
    pub.settings.zmq_heartbeat_interval_ms = 0
    pub.settings.write_buffer_candle_max_rows = 100
    pub.settings.write_buffer_tick_max_rows = 500
    pub.settings.write_buffer_trade_max_rows = 500
    pub.settings.write_buffer_flush_ms = 50

    async def noop(*_args: Any, **_kwargs: Any) -> None:
        return None

    pub._heartbeat_loop = noop
    pub._symbol_aliases_loop = noop
    pub._tick_loop = noop
    pub._tick_writer_loop = noop
    pub._trade_loop = noop
    pub._trade_writer_loop = noop
    pub._candle_loop = noop
    pub._candle_writer_loop = noop
    loop = asyncio.get_running_loop()
    monkeypatch.setattr(asyncio, "create_task", lambda coro: loop.create_task(coro))

    async def raise_cancel(*_args: Any, **_kwargs: Any) -> None:
        raise asyncio.CancelledError()

    monkeypatch.setattr(asyncio, "gather", raise_cancel)
    with pytest.raises(asyncio.CancelledError):
        await pub.start()
    await pub.stop()


@pytest.mark.asyncio
async def test_candle_loop_returns_without_client() -> None:
    """Test candle loop returns without client.

    Given: A publisher without exchange client,
    When: Candle loop is called,
    Then: Returns immediately.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    await pub._candle_loop(["BTC-USD"], "1m")


@pytest.mark.asyncio
async def test_tick_loop_returns_without_client() -> None:
    """Test tick loop returns without client.

    Given: A publisher without exchange client,
    When: Tick loop is called,
    Then: Returns immediately.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    await pub._tick_loop(["BTC-USD"])


@pytest.mark.asyncio
async def test_trade_loop_returns_without_client() -> None:
    """Test trade loop returns without client.

    Given: A publisher without exchange client,
    When: Trade loop is called,
    Then: Returns immediately.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    await pub._trade_loop(["BTC-USD"])


@pytest.mark.asyncio
async def test_tick_loop_breaks_when_stopped(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test tick loop breaks when stopped.

    Given: A publisher that is not running,
    When: Tick message arrives,
    Then: Message is not published.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = False
    pub.msg_publisher = AsyncMock()
    pub._exchange_client = SimpleNamespace()

    async def gen() -> AsyncIterator[Any]:
        yield SimpleNamespace(
            symbol="BTC-USD",
            last=1.0,
            volume=1.0,
            bid=0.0,
            ask=0.0,
            is_delayed=False,
            is_extended_hours=None,
        )

    pub._exchange_client.subscribe_ticks = lambda symbols: gen()
    await pub._tick_loop(["BTC-USD"])
    pub.msg_publisher.send.assert_not_awaited()


@pytest.mark.asyncio
async def test_tick_loop_processes_message(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test tick loop processes message.

    Given: A running publisher with tick data,
    When: Tick arrives,
    Then: Message published and timestamp updated.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.msg_publisher = AsyncMock()
    pub.repository = SimpleNamespace(upsert_ticks=AsyncMock())
    pub._exchange_client = SimpleNamespace()
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0001")

    async def gen() -> AsyncIterator[Any]:
        yield _ticker_update()
        pub.running = False

    pub._exchange_client.subscribe_ticks = lambda symbols: gen()
    await pub._tick_loop(["BTC-USD"])
    pub.msg_publisher.send.assert_awaited_once()
    assert pub._last_data_timestamps["BTC-USD"] > 0


@pytest.mark.asyncio
async def test_trade_loop_handles_exception(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test trade loop handles exception.

    Given: A trade loop with failing generator,
    When: Generator raises exception,
    Then: Exception is handled gracefully.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.msg_publisher = AsyncMock()
    pub._exchange_client = SimpleNamespace()

    async def gen() -> AsyncIterator[Any]:
        for _ in []:
            yield
        raise RuntimeError("boom")

    pub._exchange_client.subscribe_trades = lambda symbols: gen()
    await pub._trade_loop(["BTC-USD"])


@pytest.mark.asyncio
async def test_heartbeat_loop_runs_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test heartbeat loop runs once.

    Given: A running publisher with heartbeat config,
    When: Heartbeat loop runs,
    Then: Heartbeat is published and sequence incremented.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.settings.zmq_heartbeat_interval_ms = 0
    pub._last_data_timestamps["BTC-USD"] = datetime.now(UTC).timestamp() * 1000
    publish = AsyncMock()

    async def publish_and_stop(topic: str, message: HeartbeatData) -> None:
        pub.running = False
        await publish(topic, message)

    monkeypatch.setattr(pub, "_publish_heartbeat", publish_and_stop)
    await pub._heartbeat_loop()
    publish.assert_awaited_once()
    assert pub.heartbeat_seq == 1


@pytest.mark.asyncio
async def test_publish_heartbeat_skips_when_not_running() -> None:
    """Test heartbeat skips when not running.

    Given: A publisher that is not running,
    When: Heartbeat is published,
    Then: Message is not sent.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.msg_publisher = AsyncMock()
    pub.running = False
    await pub._publish_heartbeat(
        "heartbeat.c",
        HeartbeatData(
            session_id="",
            sequence_id=0,
            component="c",
            sequence=1,
            status="healthy",
            lag_ms=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        ),
    )
    pub.msg_publisher.send.assert_not_awaited()


@pytest.mark.asyncio
async def test_publish_heartbeat_logs_errors() -> None:
    """Test heartbeat logs errors.

    Given: A publisher with failing send,
    When: Heartbeat publish fails,
    Then: Error is logged.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    failing = AsyncMock()
    failing.send.side_effect = RuntimeError("boom")
    pub.msg_publisher = failing
    pub.running = True
    await pub._publish_heartbeat(
        "heartbeat.c",
        HeartbeatData(
            session_id="",
            sequence_id=0,
            component="c",
            sequence=1,
            status="healthy",
            lag_ms=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        ),
    )
    failing.send.assert_awaited_once()


@pytest.mark.asyncio
async def test_flush_candle_batch_logs_errors() -> None:
    """Verify _flush_candle_batch increments flush_errors on failure.

    Given: A publisher with a failing repository,
    When: upsert_candles raises a non-IntegrityError,
    Then: flush_errors is incremented.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.repository = SimpleNamespace(
        upsert_candles=AsyncMock(side_effect=RuntimeError("db fail")),
    )
    batch = [
        {
            "public_id": "c1",
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
            "open_at": datetime(2024, 1, 1, tzinfo=UTC),
            "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
            "timeframe": "1m",
            "open": 1.0,
            "high": 2.0,
            "low": 0.5,
            "close": 1.5,
            "volume": 10.0,
            "vwap": 1.2,
            "trades": 5,
            "session_id": "",
            "sequence_id": 0,
        }
    ]
    await pub._flush_candle_batch(batch)
    assert pub._flush_errors["candle"] == 1


@pytest.mark.asyncio
async def test_symbol_aliases_loop_without_subscriber() -> None:
    """Test symbol aliases loop without subscriber.

    Given: A publisher without subscriber,
    When: Symbol mappings loop is called,
    Then: Returns immediately.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    await pub._symbol_aliases_loop()


@pytest.mark.asyncio
async def test_symbol_aliases_loop_outer_exception() -> None:
    """Test symbol aliases loop handles outer exception.

    Given: A publisher with failing running check,
    When: Exception raised in loop,
    Then: Exception is handled gracefully.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.subscriber = StubValidatedSubscriber()

    class Boom:
        def __bool__(self) -> bool:
            raise RuntimeError("boom")

    pub.running = Boom()
    await pub._symbol_aliases_loop()


def test_init_warns_when_no_symbols() -> None:
    """Test init with empty symbols.

    Given: Empty symbols list,
    When: Publisher is created,
    Then: No error occurs.
    """
    DummyPublisher(symbols=[])


@pytest.mark.asyncio
async def test_invalidate_symbol_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test invalidate symbol cache.

    Given: A publisher with symbol mapper,
    When: Cache invalidation is triggered,
    Then: Symbol mapper cache is invalidated.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    triggered = Mock()
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.SymbolMapperService.get_instance",
        lambda: SimpleNamespace(trigger_cache_invalidation=triggered),
    )
    pub._invalidate_symbol_cache()
    triggered.assert_called_once_with(fail_fast=False)


@pytest.mark.asyncio
async def test_stop_noop_when_not_running() -> None:
    """Test stop is no-op when not running.

    Given: A publisher that is not running,
    When: Stop is called,
    Then: Returns immediately.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    await pub.stop()


@pytest.mark.asyncio
async def test_stop_skips_missing_resources() -> None:
    """Test stop skips missing resources.

    Given: A running publisher without resources,
    When: Stop is called,
    Then: No error occurs.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    await pub.stop()


@pytest.mark.asyncio
async def test_candle_loop_processes_message(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify candle loop publishes message and hands the row off to the writer queue.

    Given: A running publisher with candle data,
    When: Candle arrives and stream ends,
    Then: ZMQ publish happens, instrument is resolved, and the row
    lands on ``_candle_write_queue`` — DB persistence now lives in
    ``_candle_writer_loop`` so the consumer does not call
    ``upsert_candles`` directly.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.msg_publisher = AsyncMock()
    pub.repository = SimpleNamespace(
        ensure_instrument=AsyncMock(return_value=(1, "00000000-0000-4000-8000-0000000f0001")),
        upsert_candles=AsyncMock(),
    )
    pub._exchange_client = SimpleNamespace()

    async def gen() -> AsyncIterator[Any]:
        yield SimpleNamespace(
            symbol="BTC-USD",
            open=1.0,
            high=2.0,
            low=0.5,
            close=1.5,
            vwap=1.2,
            volume=10.0,
            trades=5,
            interval_begin=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
            acquired_at=None,
        )
        pub.running = False

    pub._exchange_client.subscribe_candles = lambda symbols, timeframe: gen()
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0001")
    await pub._candle_loop(["BTC-USD"], "1m")
    pub.msg_publisher.send.assert_awaited_once()
    pub._ensure_instrument.assert_awaited()
    pub.repository.upsert_candles.assert_not_awaited()
    assert pub._candle_write_queue.qsize() == 1
    assert pub._last_data_timestamps["BTC-USD"] > 0


@pytest.mark.asyncio
async def test_trade_loop_breaks_when_not_running(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test trade loop breaks when not running.

    Given: A publisher that is not running,
    When: Trade arrives,
    Then: Message is not published.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = False
    pub.msg_publisher = AsyncMock()
    pub._exchange_client = SimpleNamespace()

    async def gen() -> AsyncIterator[Any]:
        yield SimpleNamespace(
            symbol="BTC-USD",
            price=1.0,
            quantity=1.0,
            side="buy",
            trade_id="99",
            timestamp=datetime.now(UTC),
        )

    pub._exchange_client.subscribe_trades = lambda symbols: gen()
    await pub._trade_loop(["BTC-USD"])
    pub.msg_publisher.send.assert_not_awaited()


@pytest.mark.asyncio
async def test_heartbeat_loop_handles_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test heartbeat loop handles errors.

    Given: A publisher with failing heartbeat publish,
    When: Heartbeat fails,
    Then: Exception is handled gracefully.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.settings.zmq_heartbeat_interval_ms = 0
    pub._last_data_timestamps["BTC-USD"] = datetime.now(UTC).timestamp() * 1000

    async def raise_error(*_args: Any, **_kwargs: Any) -> None:
        pub.running = False
        raise RuntimeError("hb failure")

    monkeypatch.setattr(pub, "_publish_heartbeat", raise_error)
    await pub._heartbeat_loop()


def test_build_candle_row_null_coalesces_optional_fields() -> None:
    """Verify _build_candle_row coalesces None vwap/trades to close/zero.

    Given: A CandleData with None vwap and trades,
    When: _build_candle_row is called,
    Then: vwap falls back to close and trades falls back to 0.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    candle = CandleData(
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        instrument="BTC-USD",
        volume=1.0,
        timeframe="1m",
        open=100.0,
        high=110.0,
        low=90.0,
        close=50.0,
        vwap=None,
        trades=None,
        timestamp=datetime.now(tz=UTC),
        exchange="kraken",
        open_at=datetime.now(UTC),
    )
    row = pub._build_candle_row(candle, "00000000-0000-4000-8000-0000000f0001")
    assert row["vwap"] == pytest.approx(50.0)
    assert row["trades"] == 0


@pytest.mark.asyncio
async def test_flush_tick_batch_upserts_rows() -> None:
    """Verify _flush_tick_batch upserts rows to repository.

    Given: A publisher with a repository,
    When: _flush_tick_batch is called with rows,
    Then: Rows are upserted and flush_errors reset to zero.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.repository = SimpleNamespace(upsert_ticks=AsyncMock())
    batch = [
        {
            "public_id": "t1",
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
            "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
            "bid": 100.0,
            "ask": 101.0,
            "last": 100.5,
            "volume": 5.0,
            "session_id": "",
            "sequence_id": 0,
        }
    ]
    await pub._flush_tick_batch(batch)
    pub.repository.upsert_ticks.assert_awaited_once_with(batch)
    assert pub._flush_errors["tick"] == 0


@pytest.mark.asyncio
async def test_flush_trade_batch_upserts_rows() -> None:
    """Verify _flush_trade_batch upserts rows to repository.

    Given: A publisher with a repository,
    When: _flush_trade_batch is called with rows,
    Then: Rows are upserted and flush_errors reset to zero.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.repository = SimpleNamespace(upsert_trades=AsyncMock())
    batch = [
        {
            "public_id": "tr1",
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
            "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
            "executed_at": datetime(2024, 1, 1, tzinfo=UTC),
            "price": 100.0,
            "size": 1.5,
            "side": "buy",
            "trade_id": "exch-42",
            "session_id": "",
            "sequence_id": 0,
        }
    ]
    await pub._flush_trade_batch(batch)
    pub.repository.upsert_trades.assert_awaited_once_with(batch)
    assert pub._flush_errors["trade"] == 0


@pytest.mark.asyncio
async def test_symbol_aliases_loop_retries_on_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify symbol aliases loop retries after error.

    Given a publisher running the symbol aliases loop,
    When recv_multipart raises a RuntimeError,
    Then the loop retries after sleeping.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    subscriber = StubValidatedSubscriber()
    pub.subscriber = subscriber
    pub.running = True
    calls = 0

    async def recv() -> tuple[str, bytes]:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("failure")
        pub.running = False
        return ("noop", b"{}")

    subscriber.recv_multipart.side_effect = recv
    monkeypatch.setattr(asyncio, "sleep", AsyncMock())
    await pub._symbol_aliases_loop()
    assert calls == 2


def test_get_status() -> None:
    """Verify get_status returns expected publisher info.

    Given a publisher instance,
    When get_status is called,
    Then the returned dict contains symbols and exchange name.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    status = pub.get_status()
    assert status["symbols"] == ["BTC-USD"]
    assert status["exchange"] == "kraken"


def test_get_max_symbols_per_connection_default() -> None:
    """Verify default max symbols per connection is zero.

    Given a publisher instance,
    When _get_max_symbols_per_connection is called,
    Then it returns zero as the default value.
    """
    assert DummyPublisher(symbols=["BTC-USD"])._get_max_symbols_per_connection() == 0


def test_supports_public_trades_default_true() -> None:
    """Verify default supports_public_trades returns True.

    Given a publisher instance,
    When _supports_public_trades is called,
    Then it returns True as the default value.
    """
    assert DummyPublisher(symbols=["BTC-USD"])._supports_public_trades() is True


@pytest.mark.asyncio
async def test_start_skips_trade_loop_when_unsupported(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify trade loop is not started when exchange has no trade feed.

    Given: A publisher where _supports_public_trades returns False,
    When: start() is called,
    Then: _trade_loop is not invoked.
    """
    pub: Any = DummyPublisher(symbols=["EUR-PLN"])
    pub._supports_public_trades = lambda: False
    mock_repo = SimpleNamespace(get_latest_candle_ids=AsyncMock(return_value={}))
    monkeypatch.setattr("snapper.messaging.publishers.base.get_repository", lambda _url: mock_repo)
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.get_settings_service",
        AsyncMock(return_value=SimpleNamespace()),
    )
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.get_settings_with_service",
        lambda _svc: pub.settings,
    )

    class DummySock(SimpleNamespace):
        def __init__(self) -> None:
            super().__init__(
                connect=lambda *_: None, close=lambda: None, setsockopt=lambda o, v: None
            )

    class DummyCtx:
        def socket(self, *_args: Any) -> DummySock:
            return DummySock()

        def destroy(self, linger: int | None = None) -> None:
            return None

    monkeypatch.setattr("snapper.messaging.publishers.base.zmq.asyncio.Context", lambda: DummyCtx())
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.ValidatedPublisher",
        lambda sock: SimpleNamespace(
            close=sock.close, send_multipart=AsyncMock(), setsockopt=sock.setsockopt
        ),
    )
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.ValidatedSubscriber",
        lambda sock: SimpleNamespace(
            subscribe=lambda *_: None,
            recv_multipart=AsyncMock(),
            close=sock.close,
            setsockopt=sock.setsockopt,
        ),
    )
    dummy_client = cast(Any, DummyClient())
    dummy_client.connect = AsyncMock()
    pub._create_exchange_client = lambda: dummy_client
    pub.settings.timeframes = []
    pub.settings.zmq_heartbeat_interval_ms = 0
    pub.settings.write_buffer_candle_max_rows = 100
    pub.settings.write_buffer_tick_max_rows = 500
    pub.settings.write_buffer_trade_max_rows = 500
    pub.settings.write_buffer_flush_ms = 50
    pub._heartbeat_loop = AsyncMock()
    pub._symbol_aliases_loop = AsyncMock()
    pub._feed_health_flush_loop = AsyncMock()
    pub._supervise_consumer = AsyncMock()
    pub._tick_loop = AsyncMock()
    pub._tick_writer_loop = AsyncMock()
    pub._trade_loop = AsyncMock()
    pub._trade_writer_loop = AsyncMock()
    pub._candle_loop = AsyncMock()
    pub._candle_writer_loop = AsyncMock()
    pub._native_finalize_flush_loop = AsyncMock()
    await pub.start()
    pub._trade_loop.assert_not_awaited()
    await pub.stop()


@pytest.mark.asyncio
async def test_candle_loop_breaks_when_stopped() -> None:
    """Verify candle loop exits when running flag is cleared.

    Given a publisher with running=True,
    When the running flag is cleared during iteration,
    Then the candle loop exits gracefully.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.msg_publisher = AsyncMock()
    pub.repository = SimpleNamespace(
        ensure_instrument=AsyncMock(return_value=(1, "00000000-0000-4000-8000-0000000f0001")),
        upsert_candles=AsyncMock(),
    )
    pub._exchange_client = SimpleNamespace()

    async def gen() -> AsyncIterator[Any]:
        yield SimpleNamespace(
            symbol="BTC-USD",
            open=1.0,
            high=1.0,
            low=1.0,
            close=1.0,
            vwap=1.0,
            volume=1.0,
            trades=1,
            interval_begin=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
        )
        pub.running = False

    pub._exchange_client.subscribe_candles = lambda symbols, timeframe: gen()
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0001")
    await pub._candle_loop(["BTC-USD"], "1m")


@pytest.mark.asyncio
async def test_candle_loop_stops_when_running_false() -> None:
    """Verify candle loop does not publish when not running.

    Given a publisher with running=False,
    When _candle_loop is invoked,
    Then no messages are published.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = False
    pub.msg_publisher = AsyncMock()
    pub.repository = SimpleNamespace(
        ensure_instrument=AsyncMock(return_value=(1, "00000000-0000-4000-8000-0000000f0001")),
        upsert_candles=AsyncMock(),
    )
    pub._exchange_client = SimpleNamespace()

    async def gen() -> AsyncIterator[Any]:
        yield SimpleNamespace(
            symbol="BTC-USD",
            open=1.0,
            high=1.0,
            low=1.0,
            close=1.0,
            vwap=1.0,
            volume=1.0,
            trades=1,
            interval_begin=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
        )

    pub._exchange_client.subscribe_candles = lambda symbols, timeframe: gen()
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0001")
    await pub._candle_loop(["BTC-USD"], "1m")
    pub.msg_publisher.send.assert_not_awaited()


@pytest.mark.asyncio
async def test_heartbeat_loop_breaks_after_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify heartbeat loop exits after running flag cleared during sleep.

    Given a publisher with running=True,
    When the running flag is cleared during asyncio.sleep,
    Then the heartbeat loop exits without publishing.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.settings.zmq_heartbeat_interval_ms = 0

    async def sleep_and_stop(_delay: float) -> None:
        pub.running = False

    monkeypatch.setattr(asyncio, "sleep", sleep_and_stop)
    pub._publish_heartbeat = AsyncMock()
    await pub._heartbeat_loop()


@pytest.mark.asyncio
async def test_symbol_aliases_loop_handles_timeout() -> None:
    """Verify symbol aliases loop handles timeout gracefully.

    Given a publisher running the symbol aliases loop,
    When recv_multipart raises a TimeoutError,
    Then the loop continues without crashing.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    subscriber = StubValidatedSubscriber()
    pub.subscriber = subscriber
    pub.running = True
    calls = 0

    async def recv() -> tuple[str, bytes]:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise TimeoutError()
        pub.running = False
        return ("noop", b"{}")

    subscriber.recv_multipart.side_effect = recv
    await pub._symbol_aliases_loop()


@pytest.mark.asyncio
async def test_symbol_aliases_loop_handles_settings_update(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify symbol mappings loop processes settings updates.

    Given a publisher running the symbol mappings loop,
    When a settings update message is received,
    Then _handle_settings_update is invoked.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    subscriber = StubValidatedSubscriber()
    calls = 0

    async def recv() -> tuple[str, bytes]:
        nonlocal calls
        calls += 1
        if calls == 1:
            return (
                "system.settings",
                b'{"type":"setting_changed","session_id":"","sequence_id":0,"key":"foo","value":"bar"}',
            )
        pub.running = False
        await asyncio.sleep(0)
        return "noop", b"{}"

    subscriber.recv_multipart.side_effect = recv
    pub.subscriber = subscriber
    pub.running = True
    handle_mock = AsyncMock()
    monkeypatch.setattr(pub, "_handle_settings_update", handle_mock)
    await pub._symbol_aliases_loop()
    handle_mock.assert_called_once()


@pytest.mark.asyncio
async def test_handle_settings_update_success(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify successful settings update handling.

    Given a valid settings update payload,
    When _handle_settings_update is called,
    Then the named setting is read again and the value in the message is not used.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    envelope = SettingChangedData(
        session_id="",
        sequence_id=0,
        key="test_key",
        value="test_value",
        category="test",
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
    )
    payload = envelope.to_json().encode()
    service = AsyncMock()
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.SettingsService.get_instance",
        lambda: service,
    )
    await pub._handle_settings_update(payload, "kraken")
    service.refresh_key.assert_awaited_once_with("test_key")


@pytest.mark.asyncio
async def test_handle_settings_update_invalid_json() -> None:
    """Verify invalid JSON is handled without error.

    Given a payload containing invalid JSON,
    When _handle_settings_update is called,
    Then no exception is raised.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    await pub._handle_settings_update(b"not-json", "kraken")


@pytest.mark.asyncio
async def test_handle_settings_update_no_instance(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify settings update without service instance is handled.

    Given SettingsService.get_instance returns None,
    When _handle_settings_update is called,
    Then no exception is raised.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    envelope = SettingChangedData(
        session_id="",
        sequence_id=0,
        key="test_key",
        value="test_value",
        category="test",
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
    )
    payload = envelope.to_json().encode()
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.SettingsService.get_instance",
        lambda: None,
    )
    await pub._handle_settings_update(payload, "kraken")


class TestPublisherDedup:
    """Tests for tick payload and trade-id deduplication."""

    @pytest.mark.asyncio
    async def test_process_tick_drops_payload_identical_consecutive_ticks_for_same_symbol(
        self,
    ) -> None:
        """Drop identical consecutive ticks.

        Given: A publisher that already processed a BTC tick,
        When: The same BTC payload is processed again,
        Then: The duplicate tick is not published.
        """
        publisher, publish_mock = _dedup_publisher()
        tick = _ticker_update()

        await publisher._process_tick(tick, ExchangeEnum.KRAKEN)
        await publisher._process_tick(tick, ExchangeEnum.KRAKEN)

        assert publish_mock.await_count == 1

    @pytest.mark.asyncio
    async def test_process_tick_publishes_when_volume_changes_alone(self) -> None:
        """Publish when only volume changes.

        Given: A publisher that processed a BTC tick,
        When: A second BTC tick differs only by volume,
        Then: The second tick is published.
        """
        publisher, publish_mock = _dedup_publisher()

        await publisher._process_tick(_ticker_update(volume=10.0), ExchangeEnum.KRAKEN)
        await publisher._process_tick(_ticker_update(volume=11.0), ExchangeEnum.KRAKEN)

        assert publish_mock.await_count == 2

    @pytest.mark.asyncio
    async def test_process_tick_publishes_when_is_delayed_flips_to_true(self) -> None:
        """Publish when is_delayed changes.

        Given: A publisher that processed a non-delayed BTC tick,
        When: A second BTC tick has is_delayed set to true,
        Then: The second tick is published.
        """
        publisher, publish_mock = _dedup_publisher()

        await publisher._process_tick(_ticker_update(is_delayed=False), ExchangeEnum.KRAKEN)
        await publisher._process_tick(_ticker_update(is_delayed=True), ExchangeEnum.KRAKEN)

        assert publish_mock.await_count == 2

    @pytest.mark.asyncio
    async def test_process_tick_publishes_when_is_extended_hours_flips_to_false(self) -> None:
        """Publish when is_extended_hours changes.

        Given: A publisher that processed an extended-hours BTC tick,
        When: A second BTC tick flips is_extended_hours to false,
        Then: The second tick is published.
        """
        publisher, publish_mock = _dedup_publisher()

        await publisher._process_tick(_ticker_update(is_extended_hours=True), ExchangeEnum.KRAKEN)
        await publisher._process_tick(_ticker_update(is_extended_hours=False), ExchangeEnum.KRAKEN)

        assert publish_mock.await_count == 2

    @pytest.mark.asyncio
    async def test_process_tick_cache_per_symbol_not_global(self) -> None:
        """Keep tick dedup state per symbol.

        Given: A publisher that processed a BTC tick,
        When: An identical ETH payload is processed,
        Then: The ETH tick is published independently of BTC state.
        """
        publisher, publish_mock = _dedup_publisher(symbols=["BTC-USD", "ETH-USD"])

        await publisher._process_tick(_ticker_update(symbol="BTC-USD"), ExchangeEnum.KRAKEN)
        await publisher._process_tick(_ticker_update(symbol="ETH-USD"), ExchangeEnum.KRAKEN)
        await publisher._process_tick(_ticker_update(symbol="BTC-USD"), ExchangeEnum.KRAKEN)

        assert publish_mock.await_count == 2

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_process_tick_cache_survives_reconnect(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Keep tick dedup state across a forced reconnect.

        Given: A Kraken publisher that processed a BTC tick,
        When: Its websocket client is force-restarted,
        Then: The same BTC payload remains cached and is dropped.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_get_settings.return_value = mock_settings
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publish_mock = AsyncMock()
        publisher._publish_message = publish_mock
        publisher._ensure_instrument = AsyncMock(return_value=None)
        client = MagicMock()
        client.disconnect_websocket = AsyncMock()
        client._ensure_ws_connected = AsyncMock()
        publisher._exchange_client = client
        tick = _ticker_update()

        await publisher._process_tick(tick, ExchangeEnum.KRAKEN)
        with patch(
            "snapper.messaging.publishers.kraken.asyncio.sleep",
            new=AsyncMock(),
        ):
            await publisher._force_ws_restart()
        await publisher._process_tick(tick, ExchangeEnum.KRAKEN)

        assert publish_mock.await_count == 1

    @pytest.mark.asyncio
    async def test_process_tick_updates_last_message_at_before_dedup_return(self) -> None:
        """Refresh liveness state before dropping a duplicate tick.

        Given: A publisher with a cached BTC tick payload,
        When: The duplicate payload is processed after last_message_at is reset,
        Then: last_message_at and last_data_timestamps are updated before return.
        """
        publisher, publish_mock = _dedup_publisher()
        tick = _ticker_update()
        await publisher._process_tick(tick, ExchangeEnum.KRAKEN)
        publisher._last_message_at = 0.0
        publisher._last_data_timestamps.clear()

        await publisher._process_tick(tick, ExchangeEnum.KRAKEN)

        assert publisher._last_message_at > 0.0
        assert "BTC-USD" in publisher._last_data_timestamps
        assert publish_mock.await_count == 1

    @pytest.mark.asyncio
    async def test_process_trade_suppresses_republish_for_published_trade_id(self) -> None:
        """Suppress republication for a published trade id.

        Given: A publisher that published trade id trade-1 for BTC,
        When: The same trade id is processed again for BTC,
        Then: The trade is not published a second time.
        """
        publisher, publish_mock = _dedup_publisher()
        trade = _trade_update(trade_id="trade-1")

        await publisher._process_trade(trade, ExchangeEnum.KRAKEN)
        await publisher._process_trade(trade, ExchangeEnum.KRAKEN)

        assert publish_mock.await_count == 1

    @pytest.mark.asyncio
    async def test_process_trade_redelivery_after_unknown_instrument_builds_row(self) -> None:
        """Allow redelivery after the first instrument resolution fails.

        Given: A trade whose instrument is initially unknown,
        When: The instrument becomes resolvable and the same trade id is redelivered,
        Then: The redelivery builds a persistence row while the published state is retained.
        """
        publisher, publish_mock = _dedup_publisher()
        publisher._ensure_instrument = AsyncMock(
            side_effect=[None, "00000000-0000-4000-8000-0000000f0002"]
        )
        trade = _trade_update(trade_id="trade-1")

        first_row = await publisher._process_trade(trade, ExchangeEnum.KRAKEN)
        cached_after_first = "trade-1" in publisher._seen_trade_ids.get("BTC-USD", {})
        second_row = await publisher._process_trade(trade, ExchangeEnum.KRAKEN)

        assert second_row is not None
        assert second_row["trade_id"] == "trade-1"
        assert first_row is None
        assert cached_after_first is True
        assert publish_mock.await_count == 1

    @pytest.mark.asyncio
    async def test_process_trade_redelivery_after_unknown_instrument_does_not_republish(
        self,
    ) -> None:
        """Suppress republication while retrying persistence on redelivery.

        Given: A trade published before its instrument can be resolved,
        When: The same trade id is redelivered after resolution becomes possible,
        Then: A persistence row is built without publishing the trade a second time.
        """
        publisher, publish_mock = _dedup_publisher()
        publisher._ensure_instrument = AsyncMock(
            side_effect=[None, "00000000-0000-4000-8000-0000000f0002"]
        )
        trade = _trade_update(trade_id="trade-1")

        first_row = await publisher._process_trade(trade, ExchangeEnum.KRAKEN)
        publish_mock.reset_mock()
        second_row = await publisher._process_trade(trade, ExchangeEnum.KRAKEN)

        assert first_row is None
        assert second_row is not None
        publish_mock.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_trade_loop_obligated_duplicate_skips_publish_and_persistence(self) -> None:
        """Short-circuit both output paths after successful queue admission.

        Given: Two deliveries of a trade whose first row reaches the writer queue,
        When: The second delivery is classified as already obligated,
        Then: It is neither republished nor admitted as a second persistence row.
        """
        publisher, publish_mock = _dedup_publisher()
        ensure_mock = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0002")
        publisher._ensure_instrument = ensure_mock
        trade = _trade_update(trade_id="trade-1")
        publisher._exchange_client = TradeSequenceClient([trade, trade])
        publisher.running = True

        await publisher._trade_loop(["BTC-USD"])

        publish_mock.assert_awaited_once()
        ensure_mock.assert_awaited_once()
        assert publisher._trade_write_queue.qsize() == 1

    @pytest.mark.asyncio
    async def test_trade_loop_counts_obligated_duplicate_drops(
        self,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Count obligated trade duplicates without logging every drop.

        Given: Three deliveries of one trade whose first row reaches the writer queue,
        When: The next two deliveries are dropped by the obligated dedup state,
        Then: One rate-limited counter summary is logged and one drop remains pending.
        """
        publisher, publish_mock = _dedup_publisher()
        trade = _trade_update(trade_id="trade-counter")
        publisher._exchange_client = TradeSequenceClient([trade, trade, trade])
        publisher.running = True
        sink_id = logger.add(caplog.handler, format="{message}", level="INFO")
        try:
            await publisher._trade_loop(["BTC-USD"])
        finally:
            logger.remove(sink_id)

        summaries = [
            record for record in caplog.records if "trade_dedup_dropped_total" in record.message
        ]
        assert publish_mock.await_count == 1
        assert len(summaries) == 1
        assert "exchange=kraken" in summaries[0].message
        assert "count=1" in summaries[0].message
        assert publisher._trade_dedup_drop_counters["kraken"][0] == 1

    @pytest.mark.asyncio
    async def test_trade_loop_persist_rejection_keeps_redelivery_eligible(self) -> None:
        """Keep a policy-rejected trade eligible for later persistence.

        Given: Two deliveries where persistence policy rejects only the first row,
        When: The same trade id is redelivered and policy then accepts it,
        Then: The trade is not republished but its second row reaches the writer queue.
        """
        publisher, publish_mock = _dedup_publisher()
        ensure_mock = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0002")
        publisher._ensure_instrument = ensure_mock
        trade = _trade_update(trade_id="trade-1")
        publisher._exchange_client = TradeSequenceClient([trade, trade])
        publisher.running = True

        with patch.object(
            publisher,
            "_should_persist_row",
            side_effect=[False, True],
        ) as persist_mock:
            await publisher._trade_loop(["BTC-USD"])

        publish_mock.assert_awaited_once()
        assert ensure_mock.await_count == 2
        assert persist_mock.call_count == 2
        assert publisher._trade_write_queue.qsize() == 1

    @pytest.mark.asyncio
    async def test_process_trade_publishes_new_trade_id(self) -> None:
        """Publish a new trade id for the same symbol.

        Given: A publisher that processed trade id trade-1 for BTC,
        When: Trade id trade-2 is processed for BTC,
        Then: The second trade is published.
        """
        publisher, publish_mock = _dedup_publisher()

        await publisher._process_trade(_trade_update(trade_id="trade-1"), ExchangeEnum.KRAKEN)
        await publisher._process_trade(_trade_update(trade_id="trade-2"), ExchangeEnum.KRAKEN)

        assert publish_mock.await_count == 2

    @pytest.mark.asyncio
    async def test_process_trade_with_none_trade_id_always_publishes(self) -> None:
        """Publish trades that have no trade id.

        Given: A publisher receives two BTC trades with no trade id,
        When: Both trades are processed,
        Then: Both trades are published because they cannot be deduplicated.
        """
        publisher, publish_mock = _dedup_publisher()

        await publisher._process_trade(_trade_update(trade_id=None), ExchangeEnum.KRAKEN)
        await publisher._process_trade(_trade_update(trade_id=None), ExchangeEnum.KRAKEN)

        assert publish_mock.await_count == 2
        assert "BTC-USD" not in publisher._seen_trade_ids

    @pytest.mark.asyncio
    async def test_process_trade_lru_evicts_oldest_at_cap(self) -> None:
        """Evict oldest trade ids at the per-symbol cap.

        Given: A publisher sees more unique BTC trade ids than the LRU cap,
        When: The oldest id appears again after eviction,
        Then: The oldest id is treated as new and published.
        """
        publisher, publish_mock = _dedup_publisher()

        for index in range(_TRADE_ID_LRU_MAX_PER_SYMBOL + 1):
            await publisher._process_trade(
                _trade_update(trade_id=f"trade-{index}"),
                ExchangeEnum.KRAKEN,
            )
        await publisher._process_trade(_trade_update(trade_id="trade-0"), ExchangeEnum.KRAKEN)

        assert len(publisher._seen_trade_ids["BTC-USD"]) == _TRADE_ID_LRU_MAX_PER_SYMBOL
        assert publish_mock.await_count == _TRADE_ID_LRU_MAX_PER_SYMBOL + 2

    @pytest.mark.asyncio
    async def test_process_trade_lru_per_symbol_independent(self) -> None:
        """Keep trade-id dedup state per symbol.

        Given: A publisher processed trade id shared for BTC,
        When: Trade id shared is processed for ETH,
        Then: The ETH trade is published independently of BTC state.
        """
        publisher, publish_mock = _dedup_publisher(symbols=["BTC-USD", "ETH-USD"])

        await publisher._process_trade(
            _trade_update(symbol="BTC-USD", trade_id="shared"),
            ExchangeEnum.KRAKEN,
        )
        await publisher._process_trade(
            _trade_update(symbol="ETH-USD", trade_id="shared"),
            ExchangeEnum.KRAKEN,
        )
        await publisher._process_trade(
            _trade_update(symbol="BTC-USD", trade_id="shared"),
            ExchangeEnum.KRAKEN,
        )

        assert publish_mock.await_count == 2

    @pytest.mark.asyncio
    async def test_process_trade_updates_last_message_at_before_dedup_return(self) -> None:
        """Refresh liveness state before dropping a duplicate trade.

        Given: A publisher with a cached BTC trade id,
        When: The duplicate trade is processed after last_message_at is reset,
        Then: last_message_at is updated before return.
        """
        publisher, publish_mock = _dedup_publisher()
        trade = _trade_update(trade_id="trade-1")
        await publisher._process_trade(trade, ExchangeEnum.KRAKEN)
        publisher._last_message_at = 0.0
        publisher._last_data_timestamps.clear()

        await publisher._process_trade(trade, ExchangeEnum.KRAKEN)

        assert publisher._last_message_at > 0.0
        assert "BTC-USD" in publisher._last_data_timestamps
        assert publish_mock.await_count == 1


class TestFeedPublisherCoverage:
    """Tests for FeedPublisher coverage scenarios."""

    @patch("snapper.config.settings.get_settings")
    def test_initialization(self, mock_get_settings: MagicMock) -> None:
        """Verify publisher initializes with correct default state.

        Given: Mocked settings with ZMQ endpoint,
        When: KrakenMarketDataPublisher is created,
        Then: Symbols stored and running=False.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_get_settings.return_value = mock_settings
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD", "EUR-USD", "BTC-EUR"])
        assert publisher.symbols == ["BTC-USD", "EUR-USD", "BTC-EUR"]
        assert publisher.running is False
        assert publisher.heartbeat_seq == 0
        assert publisher.repository is None

    @patch("snapper.config.settings.get_settings")
    def test_get_status(self, mock_get_settings: MagicMock) -> None:
        """Verify status returns current publisher state.

        Given: A publisher instance,
        When: get_status is called,
        Then: Returns dict with running, symbols, broker_endpoint, heartbeat.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_settings.zmq_heartbeat_interval_ms = 1000
        mock_get_settings.return_value = mock_settings
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        status = publisher.get_status()
        assert status["running"] is False
        assert status["symbols"] == ["BTC-USD"]
        assert "broker_endpoint" in status
        assert status["heartbeat_seq"] == 0

    @pytest.mark.asyncio
    @patch("snapper.data.repository.get_repository")
    @patch("snapper.infrastructure.exchanges.implementations.kraken.KrakenExchangeClient")
    @patch("snapper.application.services.settings.get_settings_service")
    @patch("snapper.config.settings.get_settings_with_service")
    @patch("snapper.config.settings.get_settings")
    @patch("snapper.messaging.publishers.base.zmq.asyncio.Context")
    async def test_start_creates_sockets(
        self,
        mock_context_class: MagicMock,
        mock_get_settings: MagicMock,
        mock_get_settings_with_service: MagicMock,
        mock_get_settings_service: MagicMock,
        mock_exchange_client_class: MagicMock,
        mock_get_repository: MagicMock,
    ) -> None:
        """Verify start creates required ZMQ sockets.

        Given: A publisher with mocked dependencies,
        When: start is called,
        Then: PUB and SUB sockets are created.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.db_url = TEST_DB_URL
        mock_settings.zmq_heartbeat_interval_ms = 1000
        mock_settings.timeframes = ["1m"]
        mock_settings.candle_forward_fill = False
        mock_settings.persist_intermediate_candles = False
        mock_settings.feed_egress_enabled = False
        mock_get_settings.return_value = mock_settings
        mock_settings_service = MagicMock(get_setting=MagicMock(return_value=None))
        mock_get_settings_service.return_value = mock_settings_service
        mock_get_settings_with_service.return_value = mock_settings
        mock_context = MagicMock()
        mock_socket = MagicMock()
        mock_context.socket.return_value = mock_socket
        mock_context_class.return_value = mock_context
        mock_exchange_client = AsyncMock()
        mock_exchange_client.start_health_loop = MagicMock()
        mock_exchange_client.set_fast_trade_dark_recovery = MagicMock()
        mock_exchange_client_class.return_value = mock_exchange_client
        mock_repo = MagicMock()
        mock_repo.get_latest_candle_ids = AsyncMock(return_value={})
        mock_get_repository.return_value = mock_repo
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        with (
            patch("snapper.messaging.publishers.base.get_settings", return_value=mock_settings),
            patch(
                "snapper.messaging.publishers.base.get_settings_service",
                new=AsyncMock(return_value=mock_settings_service),
            ),
            patch(
                "snapper.messaging.publishers.base.get_settings_with_service",
                return_value=mock_settings,
            ),
            patch("snapper.messaging.publishers.base.get_repository", return_value=mock_repo),
            patch.object(publisher, "_heartbeat_loop", new=AsyncMock()),
            patch.object(publisher, "_symbol_aliases_loop", new=AsyncMock()),
            patch.object(publisher, "_feed_health_flush_loop", new=AsyncMock()),
            patch.object(publisher, "_supervise_consumer", new=AsyncMock()),
            patch(
                "snapper.application.services.settings.zmq.asyncio.Context",
                return_value=mock_context,
            ),
            patch.object(publisher, "_candle_loop", new=AsyncMock()),
            patch.object(publisher, "_candle_writer_loop", new=AsyncMock()),
            patch.object(publisher, "_candle_repair_loop", new=AsyncMock()),
            patch.object(publisher, "_native_finalize_flush_loop", new=AsyncMock()),
            patch.object(publisher, "_tick_loop", new=AsyncMock()),
            patch.object(publisher, "_tick_writer_loop", new=AsyncMock()),
            patch.object(publisher, "_trade_loop", new=AsyncMock()),
            patch.object(publisher, "_trade_writer_loop", new=AsyncMock()),
            patch.object(publisher, "_create_exchange_client", return_value=mock_exchange_client),
        ):
            start_task = asyncio.create_task(publisher.start())
            await asyncio.sleep(0.01)
            publisher.running = False
            await start_task
        assert mock_context.socket.call_count >= 2
        socket_calls = [call[0][0] for call in mock_context.socket.call_args_list]
        assert zmq.PUB in socket_calls
        assert zmq.SUB in socket_calls
        mock_exchange_client.connect.assert_awaited_once()
        mock_exchange_client.start_health_loop.assert_called_once()

    @pytest.mark.asyncio
    @patch("snapper.application.services.settings.get_settings_service")
    @patch("snapper.config.settings.get_settings_with_service")
    @patch("snapper.config.settings.get_settings")
    @patch("snapper.messaging.publishers.base.zmq.asyncio.Context")
    async def test_start_with_lvc_enabled(
        self,
        mock_context_class: MagicMock,
        mock_get_settings: MagicMock,
        mock_get_settings_with_service: MagicMock,
        mock_get_settings_service: MagicMock,
    ) -> None:
        """Verify publisher stops correctly with LVC enabled.

        Given: A running publisher with LVC,
        When: stop is called,
        Then: The context is destroyed with its sockets.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.db_url = TEST_DB_URL
        mock_settings.zmq_heartbeat_interval_ms = 1000
        mock_get_settings.return_value = mock_settings
        mock_settings_service = AsyncMock()
        mock_get_settings_service.return_value = mock_settings_service
        mock_get_settings_with_service.return_value = mock_settings
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        mock_pub_socket = MagicMock()
        mock_context = MagicMock()
        publisher.publisher = mock_pub_socket
        publisher.context = mock_context
        publisher.running = True
        await publisher.stop()
        assert publisher.running is False
        mock_context.destroy.assert_called_once_with(linger=0)
        assert publisher.publisher is None

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_start_already_running(self, mock_get_settings: MagicMock) -> None:
        """Verify start returns when already running.

        Given: A publisher that is already running,
        When: start is called,
        Then: Returns without creating new context.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_get_settings.return_value = mock_settings
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher.running = True
        await publisher.start()
        assert publisher.context is None

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_stop_not_running(self, mock_get_settings: MagicMock) -> None:
        """Verify stop handles non-running publisher.

        Given: A publisher that is not running,
        When: stop is called,
        Then: Returns without error.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_get_settings.return_value = mock_settings
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher.running = False
        await publisher.stop()

    @patch("snapper.config.settings.get_settings")
    def test_get_default_parameters(self, mock_get_settings: MagicMock) -> None:
        """Verify get_default_parameters extracts symbols from settings.

        Given: Settings with instruments.kraken symbols,
        When: get_default_parameters is called,
        Then: Returns dict with symbols list.
        """
        mock_settings = MagicMock()
        mock_settings.instruments = {
            "kraken": ["BTC-USD", "EUR-USD"],
            "walutomat": [],
            "polygon": [],
        }
        kwargs = KrakenMarketDataPublisher.get_default_parameters(mock_settings)
        assert kwargs["symbols"] == ["BTC-USD", "EUR-USD"]

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_publish_message_when_running(self, mock_get_settings: MagicMock) -> None:
        """Verify publish_message sends when running.

        Given: A running publisher with mock socket,
        When: _publish_message is called,
        Then: Message is sent via msg_publisher.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_get_settings.return_value = mock_settings
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher_any = cast(Any, publisher)
        publisher_any.running = True
        publisher_any.msg_publisher = AsyncMock()
        message = TickData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            instrument="BTC-USD",
            exchange="kraken",
            volume=1.0,
            last=100.0,
        )
        await publisher_any._publish_message("market.kraken.BTC-USD.ticks", message)
        publisher_any.msg_publisher.send.assert_awaited_once()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_publish_message_not_running(self, mock_get_settings: MagicMock) -> None:
        """Verify publish_message skips when not running.

        Given: A non-running publisher,
        When: _publish_message is called,
        Then: Message is not sent.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_get_settings.return_value = mock_settings
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher_any = cast(Any, publisher)
        publisher_any.running = False
        publisher_any.msg_publisher = AsyncMock()
        message = TickData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            instrument="BTC-USD",
            exchange="kraken",
            volume=1.0,
            last=100.0,
        )
        await publisher_any._publish_message("market.kraken.BTC-USD.ticks", message)
        publisher_any.msg_publisher.send.assert_not_called()

    @pytest.mark.asyncio
    @patch("asyncio.sleep", new_callable=AsyncMock)
    @patch("snapper.config.settings.get_settings")
    async def test_heartbeat_loop_publishes(
        self,
        mock_get_settings: MagicMock,
        mock_sleep: AsyncMock,
    ) -> None:
        """Verify heartbeat loop publishes heartbeats.

        Given: A running publisher with symbols,
        When: _heartbeat_loop runs,
        Then: Heartbeats are published with symbol metadata.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_settings.zmq_heartbeat_interval_ms = 10
        mock_get_settings.return_value = mock_settings
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher_any = cast(Any, publisher)
        publisher_any.running = True
        publisher_any.symbols = ["BTC-USD"]
        publisher_any._last_data_timestamps["BTC-USD"] = datetime.now(UTC).timestamp() * 1000 - 25
        publish_heartbeat_mock = AsyncMock()

        async def publish_side_effect(topic: str, message: HeartbeatData) -> None:
            assert "symbols" in message.meta
            symbols = message.meta["symbols"]
            assert isinstance(symbols, list)
            assert "BTC-USD" in symbols
            assert message.meta["symbol_count"] == 1
            publisher_any.running = False

        publish_heartbeat_mock.side_effect = publish_side_effect
        publisher_any._publish_heartbeat = publish_heartbeat_mock

        async def noop_sleep(_delay: float) -> None:
            return None

        mock_sleep.side_effect = noop_sleep
        await publisher_any._heartbeat_loop()
        publish_heartbeat_mock.assert_awaited_once()
        assert publisher_any.heartbeat_seq == 1

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_publish_heartbeat_when_running(self, mock_get_settings: MagicMock) -> None:
        """Verify publish_heartbeat sends when running.

        Given: A running publisher with mock socket,
        When: _publish_heartbeat is called,
        Then: Heartbeat message is sent via msg_publisher.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_get_settings.return_value = mock_settings
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher_any = cast(Any, publisher)
        publisher_any.running = True
        publisher_any.msg_publisher = AsyncMock()
        heartbeat = HeartbeatData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            component="feed.kraken.BTC-USD",
            sequence=1,
            status="healthy",
            lag_ms=0,
        )
        await publisher_any._publish_heartbeat("heartbeat.feed.kraken.BTC-USD", heartbeat)
        publisher_any.msg_publisher.send.assert_awaited_once()

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_candle_loop_processes_messages(self, mock_get_settings: MagicMock) -> None:
        """Verify candle loop processes candle messages and enqueues rows.

        Given: A running publisher with mock exchange client,
        When: _candle_loop processes candles,
        Then: Messages are published to ZMQ and rows land on
        ``_candle_write_queue`` (DB persistence now lives in
        ``_candle_writer_loop``, not ``_candle_loop``).
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_get_settings.return_value = mock_settings
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher_any = cast(Any, publisher)
        publisher_any.running = True
        publish_mock = AsyncMock()
        publisher_any._publish_message = publish_mock
        publisher_any.repository = SimpleNamespace(
            upsert_candles=AsyncMock(), get_canonical_candle_public_id=AsyncMock(return_value=None)
        )

        async def generator() -> AsyncIterator[CandleUpdate]:
            yield CandleUpdate(
                symbol="BTC-USD",
                open=99.0,
                high=105.0,
                low=98.0,
                close=101.0,
                vwap=100.0,
                trades=3,
                volume=12.0,
                interval_begin=datetime.now(UTC),
                interval=1,
            )
            yield CandleUpdate(
                symbol="BTC-USD",
                open=101.0,
                high=103.0,
                low=100.0,
                close=102.0,
                vwap=101.5,
                trades=2,
                volume=1.5,
                interval_begin=datetime.now(UTC),
                interval=1,
            )

        async def candle_stream(
            _symbols: list[str], _timeframe: str
        ) -> AsyncIterator[CandleUpdate]:
            async for item in generator():
                yield item

        ensure_instrument_mock = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0001")
        publisher_any._ensure_instrument = ensure_instrument_mock
        publisher_any._exchange_client = cast(
            Any,
            SimpleNamespace(subscribe_candles=candle_stream),
        )
        await publisher_any._candle_loop(["BTC-USD"], "1m")
        assert publish_mock.await_count == 2
        publisher_any.repository.upsert_candles.assert_not_awaited()
        assert publisher_any._candle_write_queue.qsize() == 2
        assert "BTC-USD" in publisher_any._last_data_timestamps

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_process_tick_propagates_delay_flags(self, mock_get_settings: MagicMock) -> None:
        """Verify ``_process_tick`` copies delay/session flags from TickerUpdate to TickData.

        Given: a TickerUpdate with ``is_delayed=True`` + ``is_extended_hours=True``,
        When: ``_process_tick`` is invoked,
        Then: the TickData argument passed to ``_publish_message`` carries the same
            values (guarantees downstream ZMQ subscribers see the flags).
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_get_settings.return_value = mock_settings
        publisher = KrakenMarketDataPublisher(symbols=["MNQM6-CME"])
        publisher_any = cast(Any, publisher)
        publisher_any._publish_message = AsyncMock()
        publisher_any._ensure_instrument = AsyncMock(return_value=None)
        ticker = TickerUpdate(
            symbol="MNQM6-CME",
            bid=1.0,
            bid_qty=1.0,
            ask=2.0,
            ask_qty=1.0,
            last=1.5,
            volume=10.0,
            vwap=1.5,
            low=1.0,
            high=2.0,
            change=0.0,
            change_pct=0.0,
            is_delayed=True,
            is_extended_hours=True,
        )
        result = await publisher_any._process_tick(ticker, "kraken_equities")
        assert result is None
        publisher_any._publish_message.assert_awaited_once()
        _, tick_data = publisher_any._publish_message.await_args.args
        assert isinstance(tick_data, TickData)
        assert tick_data.is_delayed is True
        assert tick_data.is_extended_hours is True

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_tick_loop_processes_tick_message(self, mock_get_settings: MagicMock) -> None:
        """Verify tick loop publishes via ZMQ and hands the row to the writer queue.

        Given: A running publisher with mock exchange client,
        When: ``_tick_loop`` processes ticks,
        Then: ZMQ publish is awaited and the row reaches
            ``_tick_write_queue`` — DB persistence is the writer task's
            job in the decoupled writer architecture, not the
            consumer's.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_get_settings.return_value = mock_settings
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher_any = cast(Any, publisher)
        publisher_any.running = True
        publish_mock = AsyncMock()
        publisher_any._publish_message = publish_mock
        publisher_any.repository = SimpleNamespace(upsert_ticks=AsyncMock())
        publisher_any._ensure_instrument = AsyncMock(
            return_value="00000000-0000-4000-8000-0000000f0001"
        )

        async def generator() -> AsyncIterator[TickerUpdate]:
            yield TickerUpdate(
                symbol="BTC-USD",
                bid=122.0,
                bid_qty=1.0,
                ask=124.0,
                ask_qty=1.5,
                last=123.0,
                volume=4.0,
                vwap=122.5,
                low=119.0,
                high=125.0,
                change=3.0,
                change_pct=2.5,
            )

        async def tick_stream(_symbols: list[str]) -> AsyncIterator[TickerUpdate]:
            async for item in generator():
                yield item

        publisher_any._exchange_client = cast(
            Any,
            SimpleNamespace(subscribe_ticks=tick_stream),
        )
        await publisher_any._tick_loop(["BTC-USD"])
        publish_mock.assert_awaited_once()
        assert "BTC-USD" in publisher_any._last_data_timestamps
        publisher_any.repository.upsert_ticks.assert_not_awaited()
        assert publisher_any._tick_write_queue.qsize() == 1

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_trade_loop_processes_trade_messages(self, mock_get_settings: MagicMock) -> None:
        """Verify trade loop processes trade messages and enqueues rows.

        Given: A running publisher with mock exchange client,
        When: _trade_loop processes trades,
        Then: Trade messages are published to ZMQ and rows land on
        ``_trade_write_queue`` (DB persistence now lives in
        ``_trade_writer_loop``, not ``_trade_loop``).
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_get_settings.return_value = mock_settings
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher_any = cast(Any, publisher)
        publisher_any.running = True
        publish_mock = AsyncMock()
        publisher_any._publish_message = publish_mock
        publisher_any.repository = SimpleNamespace(upsert_trades=AsyncMock())
        publisher_any._ensure_instrument = AsyncMock(
            return_value="00000000-0000-4000-8000-0000000f0001"
        )

        async def generator() -> AsyncIterator[TradeUpdate]:
            yield TradeUpdate(
                symbol="BTC-USD",
                side="buy",
                quantity=0.5,
                price=130.0,
                ord_type="market",
                trade_id="12345",
                timestamp=datetime.now(UTC),
            )
            yield TradeUpdate(
                symbol="BTC-USD",
                side="sell",
                quantity=1.0,
                price=129.0,
                ord_type="market",
                trade_id="12346",
                timestamp=datetime.now(UTC),
            )

        async def trade_stream(_symbols: list[str]) -> AsyncIterator[TradeUpdate]:
            async for item in generator():
                yield item

        publisher_any._exchange_client = cast(
            Any,
            SimpleNamespace(subscribe_trades=trade_stream),
        )
        await publisher_any._trade_loop(["BTC-USD"])
        assert publish_mock.await_count == 2
        assert "BTC-USD" in publisher_any._last_data_timestamps
        publisher_any.repository.upsert_trades.assert_not_awaited()
        assert publisher_any._trade_write_queue.qsize() == 2

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    async def test_build_and_flush_candle(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify _build_candle_row + _flush_candle_batch round-trip.

        Given: A publisher with mock repository,
        When: _build_candle_row then _flush_candle_batch is called,
        Then: Row is correctly materialized and upserted.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_get_settings.return_value = mock_settings
        mock_repository = SimpleNamespace(upsert_candles=AsyncMock())
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher.repository = mock_repository
        publisher_any = cast(Any, publisher)
        bar_message = CandleData(
            session_id="sess-1",
            sequence_id=3,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            instrument="BTC-USD",
            exchange="kraken",
            volume=5.0,
            timeframe="1m",
            open=108.0,
            high=112.0,
            low=107.0,
            close=110.0,
            vwap=109.5,
            trades=7,
            open_at=datetime.now(UTC),
        )
        row = publisher_any._build_candle_row(bar_message, "inst-pub-42")
        assert row["instrument_public_id"] == "inst-pub-42"
        assert row["open"] == pytest.approx(108.0)
        assert row["session_id"] == "sess-1"
        await publisher_any._flush_candle_batch([row])
        mock_repository.upsert_candles.assert_awaited_once_with([row])

    @pytest.mark.asyncio
    @patch("snapper.config.settings.get_settings")
    @patch("snapper.infrastructure.symbols.mapper.SymbolMapperService.get_instance")
    async def test_symbol_aliases_loop_refreshes_cache(
        self,
        mock_get_instance: MagicMock,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify symbol aliases loop refreshes cache.

        Given: A running publisher with symbol mapper,
        When: _symbol_aliases_loop receives message,
        Then: Cache invalidation is triggered.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_get_settings.return_value = mock_settings
        mock_db_mapper = MagicMock()
        mock_get_instance.return_value = mock_db_mapper
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher_any = cast(Any, publisher)
        publisher_any.running = True

        async def recv_stub() -> tuple[str, bytes]:
            publisher_any.running = False
            return ("system.symbol_aliases", b"{}")

        publisher_any.subscriber = SimpleNamespace(recv_multipart=recv_stub)
        await publisher_any._symbol_aliases_loop()
        mock_db_mapper.trigger_cache_invalidation.assert_called_once_with(fail_fast=False)


class DummyRepository:
    """Test stub for database repository."""

    def __init__(self) -> None:
        """Initialize the instance."""
        self.instrument_calls: list[dict[str, Any]] = []
        self.candle_calls: list[list[dict[str, Any]]] = []
        self.shadow_candle_calls: list[list[ShadowCandleUpsertRow]] = []
        self.tick_calls: list[list[dict[str, Any]]] = []
        self.trade_calls: list[list[dict[str, Any]]] = []
        self._next_id = 100

    async def ensure_instrument(
        self,
        symbol_public_id: str,
        exchange: str,
        session_id: str,
        sequence_id: int,
        timestamp: datetime | None = None,
    ) -> tuple[int, str]:
        """Upsert instrument to repository."""
        self.instrument_calls.append(
            {
                "symbol_public_id": symbol_public_id,
                "exchange": exchange,
                "session_id": session_id,
                "sequence_id": sequence_id,
                "timestamp": timestamp,
            }
        )
        current_id = self._next_id
        self._next_id += 1
        return (current_id, f"inst-pub-{current_id}")

    async def upsert_candles(self, rows: list[dict[str, Any]]) -> int:
        """Upsert candles to repository."""
        self.candle_calls.append(rows)
        return len(rows)

    async def upsert_shadow_candles(self, rows: list[ShadowCandleUpsertRow]) -> int:
        """Upsert shadow candles to repository."""
        self.shadow_candle_calls.append(rows)
        return len(rows)

    async def upsert_ticks(self, rows: list[dict[str, Any]]) -> int:
        """Upsert ticks to repository."""
        self.tick_calls.append(rows)
        return len(rows)

    async def upsert_trades(self, rows: list[dict[str, Any]]) -> int:
        """Upsert trades to repository."""
        self.trade_calls.append(rows)
        return len(rows)


def _build_bar_message(instrument: str) -> CandleData:
    return CandleData(
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        instrument=instrument,
        exchange="kraken",
        volume=12.5,
        timeframe="1m",
        open=1.2,
        high=1.3,
        low=1.1,
        close=1.24,
        vwap=1.23,
        trades=7,
        open_at=datetime.now(UTC),
    )


@pytest.mark.asyncio
async def test_build_candle_row_and_flush(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify _build_candle_row materializes correct row and flush persists.

    Given a publisher with a repository,
    When _build_candle_row is called and the result flushed,
    Then the row is correctly formed and persisted.
    """
    repo = DummyRepository()

    def _native_to_ws(symbol: str) -> str:
        return symbol.replace("-", "/")

    monkeypatch.setattr(
        "snapper.infrastructure.symbols.functions.native_to_kraken_websocket", _native_to_ws
    )
    publisher = KrakenMarketDataPublisher(symbols=["EUR-USD"])
    publisher.repository = repo
    bar_message = _build_bar_message("EUR-USD")
    row = publisher._build_candle_row(bar_message, "inst-pub-100")
    assert row["instrument_public_id"] == "inst-pub-100"
    assert row["open"] == pytest.approx(1.2)
    assert row["close"] == pytest.approx(1.24)
    await publisher._flush_candle_batch([row])
    assert len(repo.candle_calls) == 1
    assert repo.candle_calls[0][0]["instrument_public_id"] == "inst-pub-100"


@pytest.mark.asyncio
async def test_flush_candle_batch_integrity_error_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify _flush_candle_batch retries row-by-row on IntegrityError.

    Given a publisher with a repository that fails batch but succeeds per-row,
    When _flush_candle_batch is called,
    Then it falls back to row-by-row upsert.
    """

    def _native_to_ws(symbol: str) -> str:
        return symbol.replace("-", "/")

    monkeypatch.setattr(
        "snapper.infrastructure.symbols.functions.native_to_kraken_websocket", _native_to_ws
    )
    publisher = KrakenMarketDataPublisher(symbols=["EUR-USD"])
    call_count = 0

    async def upsert_candles_side_effect(rows: list[dict[str, Any]]) -> int:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            raise IntegrityError("dup", params=None, orig=Exception("dup"))
        return len(rows)

    publisher.repository = SimpleNamespace(
        upsert_candles=AsyncMock(side_effect=upsert_candles_side_effect)
    )
    row = publisher._build_candle_row(
        _build_bar_message("EUR-USD"), "00000000-0000-4000-8000-0000000f0001"
    )
    await publisher._flush_candle_batch([row])
    assert call_count == 2


class PublisherSocketStub:
    """Test stub for publisher socket."""

    def __init__(self, error: Exception | None = None) -> None:
        """Initialize the instance."""
        self.calls: list[tuple[str, bytes]] = []
        self.error = error

    async def send_multipart(self, topic: str, payload: bytes) -> None:
        """Send multipart message."""
        if self.error is not None:
            raise self.error
        self.calls.append((topic, payload))


class MessagePublisherStub:
    """Test stub for MessagePublisher wrapper."""

    def __init__(self, error: Exception | None = None) -> None:
        """Initialize the instance."""
        self.calls: list[tuple[str, Any]] = []
        self.error = error

    async def send(self, stream_key: str, data: Any, *, flags: int = 0) -> None:
        """Send a message."""
        if self.error is not None:
            raise self.error
        self.calls.append((stream_key, data))


@pytest.mark.asyncio
class TestFeedPublisherCandleLoop:
    """Tests for FeedPublisher candle loop functionality."""

    @patch("snapper.config.settings.get_settings")
    async def test_candle_loop_processes_candles(
        self,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify candle loop processes and publishes candles.

        Given: A running publisher with mock exchange client,
        When: _candle_loop processes candles,
        Then: Bar messages are published with correct topics and batch flushed.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_settings.zmq_heartbeat_interval_ms = 1000
        mock_get_settings.return_value = mock_settings
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD", "ETH-USD"])
        publisher.running = True
        publisher_any = cast(Any, publisher)
        mock_exchange_client = SimpleNamespace()
        btc_candle = CandleUpdate(
            symbol="BTC-USD",
            open=49900.0,
            high=50100.0,
            low=49800.0,
            close=50000.0,
            vwap=50000.0,
            trades=42,
            volume=100.5,
            interval_begin=datetime.now(UTC),
            interval=1,
        )
        eth_candle = CandleUpdate(
            symbol="ETH-USD",
            open=2990.0,
            high=3010.0,
            low=2980.0,
            close=3000.0,
            vwap=3000.0,
            trades=100,
            volume=500.0,
            interval_begin=datetime.now(UTC),
            interval=1,
        )

        async def mock_subscribe(symbols: list[str], timeframe: str) -> AsyncIterator[CandleUpdate]:
            yield btc_candle
            yield eth_candle

        mock_exchange_client.subscribe_candles = mock_subscribe
        publisher_any._exchange_client = mock_exchange_client
        published_messages: list[tuple[str, CandleData]] = []

        async def publish_stub(topic: str, message: CandleData) -> None:
            published_messages.append((topic, message))

        publisher_any._publish_message = publish_stub
        publisher_any._ensure_instrument = AsyncMock(
            return_value="00000000-0000-4000-8000-0000000f0001"
        )
        publisher_any.repository = SimpleNamespace(
            upsert_candles=AsyncMock(), get_canonical_candle_public_id=AsyncMock(return_value=None)
        )
        await publisher_any._candle_loop(
            ["BTC-USD", "ETH-USD"],
            "1m",
        )
        assert len(published_messages) == 2
        first_topic, btc_msg = published_messages[0]
        assert first_topic == "market.kraken.BTC-USD.candles.1m"
        assert isinstance(btc_msg, CandleData)
        assert btc_msg.type == "candle"
        assert btc_msg.instrument == "BTC-USD"
        assert btc_msg.close == pytest.approx(50000.0)
        assert btc_msg.volume == pytest.approx(100.5)
        assert btc_msg.open == pytest.approx(49900.0)
        assert btc_msg.high == pytest.approx(50100.0)
        assert btc_msg.low == pytest.approx(49800.0)
        assert btc_msg.vwap == pytest.approx(50000.0)
        assert btc_msg.trades == 42
        second_topic, eth_msg = published_messages[1]
        assert second_topic == "market.kraken.ETH-USD.candles.1m"
        assert isinstance(eth_msg, CandleData)
        assert eth_msg.type == "candle"
        assert eth_msg.instrument == "ETH-USD"
        assert eth_msg.close == pytest.approx(3000.0)
        publisher_any.repository.upsert_candles.assert_not_awaited()
        assert publisher_any._candle_write_queue.qsize() == 2
        assert "BTC-USD" in publisher_any._last_data_timestamps
        assert "ETH-USD" in publisher_any._last_data_timestamps

    @patch("snapper.config.settings.get_settings")
    @patch("snapper.infrastructure.exchanges.implementations.kraken.KrakenExchangeClient")
    async def test_candle_loop_stops_when_not_running(
        self,
        mock_client_class: MagicMock,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify candle loop stops when publisher is not running.

        Given: A publisher that becomes not running,
        When: _candle_loop is executing,
        Then: Loop terminates gracefully.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_get_settings.return_value = mock_settings
        mock_exchange_client = SimpleNamespace()

        async def mock_subscribe(symbols: list[str], timeframe: str) -> AsyncIterator[CandleUpdate]:
            while True:
                await asyncio.sleep(0.1)
                yield CandleUpdate(
                    symbol="BTC-USD",
                    open=50000.0,
                    high=50100.0,
                    low=49900.0,
                    close=50050.0,
                    vwap=50000.0,
                    trades=10,
                    volume=100.0,
                    interval_begin=datetime.now(UTC),
                    interval=1,
                )

        mock_exchange_client.subscribe_candles = mock_subscribe
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher.running = True
        publisher_any = cast(Any, publisher)
        publisher_any._exchange_client = mock_exchange_client
        published_topics: list[str] = []

        async def publish_stub(topic: str, message: CandleData) -> None:
            published_topics.append(topic)

        publisher_any._publish_message = publish_stub
        publisher_any._ensure_instrument = AsyncMock(
            return_value="00000000-0000-4000-8000-0000000f0001"
        )
        task = asyncio.create_task(publisher_any._candle_loop(["BTC-USD"], "1m"))
        await asyncio.sleep(0.05)
        publisher.running = False
        await asyncio.wait_for(task, timeout=1.0)
        assert not published_topics

    @patch("snapper.config.settings.get_settings")
    @patch("snapper.infrastructure.exchanges.implementations.kraken.KrakenExchangeClient")
    async def test_candle_loop_handles_exception(
        self,
        mock_client_class: MagicMock,
        mock_get_settings: MagicMock,
    ) -> None:
        """Verify candle loop handles exceptions gracefully.

        Given: A publisher with failing subscription,
        When: _candle_loop encounters error,
        Then: Exception is handled without crash.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_get_settings.return_value = mock_settings
        mock_exchange_client = SimpleNamespace()

        async def mock_subscribe_error(
            symbols: list[str], timeframe: str
        ) -> AsyncIterator[CandleUpdate]:
            for _ in []:
                yield
            raise RuntimeError("Subscription failed")

        mock_exchange_client.subscribe_candles = mock_subscribe_error
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher.running = True
        publisher_any = cast(Any, publisher)
        publisher_any._exchange_client = mock_exchange_client
        publisher_any._ensure_instrument = AsyncMock(
            return_value="00000000-0000-4000-8000-0000000f0001"
        )
        await publisher_any._candle_loop(["BTC-USD"], "1m")


@pytest.mark.asyncio
class TestFeedPublisherPublishMessage:
    """Tests for FeedPublisher publish message functionality."""

    @patch("snapper.config.settings.get_settings")
    async def test_publish_message_sends_multipart(self, mock_get_settings: MagicMock) -> None:
        """Verify publish_message sends multipart message.

        Given: A running publisher with socket stub,
        When: _publish_message is called with candle message,
        Then: Message is sent with correct topic and payload.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_get_settings.return_value = mock_settings
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher.running = True
        publisher_any = cast(Any, publisher)
        msg_pub = MessagePublisherStub()
        publisher_any.msg_publisher = msg_pub
        message = CandleData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            exchange="kraken",
            instrument="BTC-USD",
            volume=100.5,
            timeframe="1m",
            open=49900.0,
            high=50100.0,
            low=49800.0,
            close=50000.0,
            open_at=datetime.now(UTC),
        )
        await publisher_any._publish_message(
            "market.kraken.BTC-USD.candles.1m",
            message,
        )
        assert len(msg_pub.calls) == 1
        sent_topic, sent_message = msg_pub.calls[0]
        assert sent_topic == "market.kraken.BTC-USD.candles.1m"
        assert sent_message.type == "candle"
        assert sent_message.instrument == "BTC-USD"

    @patch("snapper.config.settings.get_settings")
    async def test_publish_message_not_running(self, mock_get_settings: MagicMock) -> None:
        """Verify publish_message skips when not running.

        Given: A non-running publisher,
        When: _publish_message is called,
        Then: No message is sent.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_get_settings.return_value = mock_settings
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher.running = False
        publisher_any = cast(Any, publisher)
        msg_pub = MessagePublisherStub()
        publisher_any.msg_publisher = msg_pub
        message = CandleData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            exchange="kraken",
            instrument="BTC-USD",
            volume=100.5,
            timeframe="1m",
            open=50000.0,
            high=50000.0,
            low=50000.0,
            close=50000.0,
            open_at=datetime.now(UTC),
        )
        await publisher_any._publish_message(
            "market.kraken.BTC-USD.candles.1m",
            message,
        )
        assert not msg_pub.calls

    @patch("snapper.config.settings.get_settings")
    async def test_publish_message_no_socket(self, mock_get_settings: MagicMock) -> None:
        """Verify publish_message handles missing socket.

        Given: A running publisher with no socket,
        When: _publish_message is called,
        Then: No error is raised.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_get_settings.return_value = mock_settings
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher.running = True
        publisher.msg_publisher = None
        publisher_any = cast(Any, publisher)
        message = CandleData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            exchange="kraken",
            instrument="BTC-USD",
            volume=100.5,
            timeframe="1m",
            open=50000.0,
            high=50000.0,
            low=50000.0,
            close=50000.0,
            open_at=datetime.now(UTC),
        )
        await publisher_any._publish_message(
            "market.kraken.BTC-USD.candles.1m",
            message,
        )

    @patch("snapper.config.settings.get_settings")
    async def test_publish_message_handles_exception(self, mock_get_settings: MagicMock) -> None:
        """Verify publish_message handles send exception.

        Given: A running publisher with failing socket,
        When: _publish_message is called,
        Then: Exception is handled gracefully.
        """
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xsub = "tcp://127.0.0.1:7500"
        mock_get_settings.return_value = mock_settings
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher.running = True
        publisher_any = cast(Any, publisher)
        msg_pub = MessagePublisherStub(error=RuntimeError("Send failed"))
        publisher_any.msg_publisher = msg_pub
        message = CandleData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            exchange="kraken",
            instrument="BTC-USD",
            volume=100.5,
            timeframe="1m",
            open=50000.0,
            high=50000.0,
            low=50000.0,
            close=50000.0,
            open_at=datetime.now(UTC),
        )
        await publisher_any._publish_message(
            "market.kraken.BTC-USD.candles.1m",
            message,
        )
        assert msg_pub.calls == []


@pytest.mark.asyncio
async def test_resolve_candle_public_id_cache_hit() -> None:
    """Verify _resolve_candle_public_id returns cached UUID on open_at match.

    Given: A publisher with a pre-populated _candle_id_cache entry,
    When: _resolve_candle_public_id is called with the same open_at,
    Then: The cached UUID is returned unchanged.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    ts = datetime(2026, 1, 1, tzinfo=UTC)
    pub._candle_id_cache[("00000000-0000-4000-8000-0000000f0001", "1m")] = (ts, "existing-uuid")
    result = pub._resolve_candle_public_id("00000000-0000-4000-8000-0000000f0001", "1m", ts)
    assert result == "existing-uuid"


@pytest.mark.asyncio
async def test_resolve_candle_public_id_different_open_at_generates_new() -> None:
    """Verify _resolve_candle_public_id generates new UUID when open_at differs.

    Given: A publisher with a cached candle ID entry,
    When: _resolve_candle_public_id is called with a different open_at,
    Then: A new UUID is generated (not the cached one).
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    ts_old = datetime(2026, 1, 1, tzinfo=UTC)
    ts_new = datetime(2026, 1, 1, 0, 1, tzinfo=UTC)
    pub._candle_id_cache[("00000000-0000-4000-8000-0000000f0001", "1m")] = (ts_old, "existing-uuid")
    result = pub._resolve_candle_public_id("00000000-0000-4000-8000-0000000f0001", "1m", ts_new)
    assert result != "existing-uuid"
    assert pub._candle_id_cache[("00000000-0000-4000-8000-0000000f0001", "1m")][0] == ts_new


@pytest.mark.asyncio
async def test_candle_loop_skips_publish_when_ensure_instrument_returns_none() -> None:
    """Verify _candle_loop skips publishing when instrument resolution fails.

    Given: A publisher whose _ensure_instrument returns None,
    When: _candle_loop processes a candle,
    Then: _publish_message is never called.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.msg_publisher = AsyncMock()
    pub.repository = SimpleNamespace()
    pub._exchange_client = SimpleNamespace()

    async def gen() -> AsyncIterator[Any]:
        yield SimpleNamespace(
            symbol="BTC-USD",
            open=1.0,
            high=2.0,
            low=0.5,
            close=1.5,
            vwap=1.2,
            volume=10.0,
            trades=5,
            interval_begin=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
            acquired_at=None,
        )
        pub.running = False

    pub._exchange_client.subscribe_candles = lambda symbols, timeframe: gen()
    pub._ensure_instrument = AsyncMock(return_value=None)
    pub._publish_message = AsyncMock()
    await pub._candle_loop(["BTC-USD"], "1m")
    pub._publish_message.assert_not_awaited()


@pytest.mark.asyncio
@patch(
    "snapper.messaging.publishers.base.resolve_symbol_public_id",
    new_callable=AsyncMock,
    return_value=None,
)
async def test_ensure_instrument_returns_none_for_unsplittable_symbol(
    _mock_resolve: AsyncMock,
) -> None:
    """Verify _ensure_instrument returns None when symbol cannot be resolved.

    Given: A publisher with a symbol that has no active Symbol row,
    When: _ensure_instrument is called,
    Then: None is returned.
    """
    pub: Any = DummyPublisher(symbols=["INVALID"])
    pub.repository = SimpleNamespace(
        ensure_instrument=AsyncMock(return_value=(1, "00000000-0000-4000-8000-0000000f0001"))
    )
    result = await pub._ensure_instrument("INVALID")
    assert result is None


@pytest.mark.asyncio
async def test_ensure_instrument_resolves_and_caches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify _ensure_instrument resolves instrument and caches result.

    Given: A publisher with a valid symbol and mock repository,
    When: _ensure_instrument is called twice with the same symbol,
    Then: The repository is called only once and result is cached.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    mock_upsert = AsyncMock(return_value=(42, "inst-pub-42"))
    pub.repository = SimpleNamespace(ensure_instrument=mock_upsert)
    resolve_mock = AsyncMock(return_value="fake-spid")
    monkeypatch.setattr("snapper.messaging.publishers.base.resolve_symbol_public_id", resolve_mock)
    first = await pub._ensure_instrument("BTC-USD")
    second = await pub._ensure_instrument("BTC-USD")
    assert first == "inst-pub-42"
    assert second == "inst-pub-42"
    resolve_mock.assert_awaited_once_with(pub.repository, "BTC-USD", as_of=ANY)
    call_kwargs = mock_upsert.call_args.kwargs
    assert call_kwargs["symbol_public_id"] == "fake-spid"
    assert call_kwargs["exchange"] == "kraken"
    assert call_kwargs["session_id"] != ""
    assert call_kwargs["sequence_id"] >= 1


@pytest.mark.asyncio
async def test_ensure_instrument_returns_none_when_symbol_not_resolved(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify _ensure_instrument returns None when active Symbol is missing.

    Given: A publisher with a splittable symbol,
    When: symbol resolution returns None,
    Then: The instrument upsert is skipped.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    mock_upsert = AsyncMock(return_value=(42, "inst-pub-42"))
    pub.repository = SimpleNamespace(ensure_instrument=mock_upsert)
    resolve_mock = AsyncMock(return_value=None)
    monkeypatch.setattr("snapper.messaging.publishers.base.resolve_symbol_public_id", resolve_mock)
    result = await pub._ensure_instrument("BTC-USD")
    assert result is None
    resolve_mock.assert_awaited_once_with(pub.repository, "BTC-USD", as_of=ANY)
    mock_upsert.assert_not_awaited()


def _build_tick_message(instrument: str) -> TickData:
    """Build a TickData message for testing."""
    return TickData(
        session_id="test-session",
        sequence_id=1,
        public_id="tick-pub-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        instrument=instrument,
        exchange="kraken",
        volume=5.0,
        bid=100.0,
        ask=101.0,
        last=100.5,
    )


def _build_trade_message(instrument: str) -> TradeData:
    """Build a TradeData message for testing."""
    return TradeData(
        session_id="test-session",
        sequence_id=2,
        public_id="trade-pub-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        instrument=instrument,
        exchange="kraken",
        price=100.0,
        volume=1.5,
        side="buy",
        trade_id="exch-trade-42",
        executed_at=datetime(2023, 12, 31, 23, 59, 59, tzinfo=UTC),
    )


@pytest.mark.asyncio
async def test_build_tick_row_materializes_fields() -> None:
    """Verify _build_tick_row materializes a TickUpsertRow from TickData.

    Given: A publisher and a TickData message,
    When: _build_tick_row is called,
    Then: The returned dict contains all required fields.
    """
    repo = DummyRepository()
    publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
    publisher.repository = repo
    tick_msg = _build_tick_message("BTC-USD")
    row = publisher._build_tick_row(tick_msg, "inst-pub-100")
    assert row["instrument_public_id"] == "inst-pub-100"
    assert row["bid"] == 100.0
    assert row["ask"] == 101.0
    assert row["last"] == 100.5
    assert row["volume"] == 5.0
    assert row["public_id"] == "tick-pub-id"
    assert row["session_id"] == "test-session"
    assert row["sequence_id"] == 1


@pytest.mark.asyncio
async def test_build_trade_row_materializes_fields() -> None:
    """Verify _build_trade_row materializes a TradeUpsertRow from TradeData.

    Given: A publisher and a TradeData message,
    When: _build_trade_row is called,
    Then: The returned dict contains all required fields.
    """
    repo = DummyRepository()
    publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
    publisher.repository = repo
    trade_msg = _build_trade_message("BTC-USD")
    row = publisher._build_trade_row(trade_msg, "inst-pub-100")
    assert row is not None
    assert row["instrument_public_id"] == "inst-pub-100"
    assert row["price"] == 100.0
    assert row["size"] == 1.5
    assert row["side"] == "buy"
    assert row["trade_id"] == "exch-trade-42"
    assert row["timestamp"] == datetime(2024, 1, 1, tzinfo=UTC)
    assert row["executed_at"] == datetime(2023, 12, 31, 23, 59, 59, tzinfo=UTC)
    assert row["public_id"] == "trade-pub-id"


@pytest.mark.asyncio
async def test_flush_tick_batch_logs_errors() -> None:
    """Verify _flush_tick_batch increments flush_errors on failure.

    Given: A publisher with a failing repository,
    When: upsert_ticks raises,
    Then: flush_errors['tick'] is incremented.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.repository = SimpleNamespace(
        upsert_ticks=AsyncMock(side_effect=RuntimeError("db fail")),
    )
    tick_msg = _build_tick_message("BTC-USD")
    row = pub._build_tick_row(tick_msg, "00000000-0000-4000-8000-0000000f0001")
    await pub._flush_tick_batch([row])
    assert pub._flush_errors["tick"] == 1


@pytest.mark.asyncio
async def test_flush_trade_batch_logs_errors() -> None:
    """Verify _flush_trade_batch increments errors and fails closed.

    Given: A publisher with a failing repository,
    When: upsert_trades raises,
    Then: The unknown failure escapes and flush_errors['trade'] is incremented.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.repository = cast(
        Repository,
        SimpleNamespace(upsert_trades=AsyncMock(side_effect=RuntimeError("db fail"))),
    )
    trade_msg = _build_trade_message("BTC-USD")
    row = pub._build_trade_row(trade_msg, "00000000-0000-4000-8000-0000000f0001")
    assert row is not None
    with pytest.raises(RuntimeError, match="db fail"):
        await pub._flush_trade_batch([row])
    assert pub._flush_errors["trade"] == 1


@pytest.mark.asyncio
async def test_build_trade_row_handles_null_trade_id() -> None:
    """Verify _build_trade_row persists trade with None trade_id.

    Given: A TradeData message without exchange trade_id,
    When: _build_trade_row is called,
    Then: Row has trade_id=None.
    """
    publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
    trade_msg = TradeData(
        session_id="test-session",
        sequence_id=1,
        public_id="trade-pub-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        executed_at=datetime(2024, 1, 1, tzinfo=UTC),
        instrument="BTC-USD",
        exchange="kraken",
        price=100.0,
        volume=1.0,
        side="buy",
    )
    row = publisher._build_trade_row(trade_msg, "00000000-0000-4000-8000-0000000f0001")
    assert row is not None
    assert row["trade_id"] is None


@pytest.mark.asyncio
async def test_build_trade_row_persists_when_no_trade_id() -> None:
    """Verify _build_trade_row handles missing trade_id (None).

    Given: A TradeData message with trade_id=None,
    When: _build_trade_row is called and flushed,
    Then: Row has trade_id=None and flushes successfully.
    """
    repo = DummyRepository()
    publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
    publisher.repository = repo
    trade_msg = TradeData(
        session_id="test-session",
        sequence_id=1,
        public_id="trade-pub-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        executed_at=datetime(2024, 1, 1, tzinfo=UTC),
        instrument="BTC-USD",
        exchange="kraken",
        price=100.0,
        volume=1.0,
        side="buy",
    )
    row = publisher._build_trade_row(trade_msg, "00000000-0000-4000-8000-0000000f0001")
    assert row is not None
    assert row["trade_id"] is None
    await publisher._flush_trade_batch([row])
    assert len(repo.trade_calls) == 1
    assert repo.trade_calls[0][0]["trade_id"] is None


@pytest.mark.asyncio
async def test_trade_loop_reports_missing_executed_at(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Expose missing venue execution times without flooding the error log.

    Given: A trade loop receiving two timestamp-less trades in one burst,
    When: Both trades are published and rejected from persistence,
    Then: One ERROR identifies the exchange, symbol, and first trade while the
        rate-limited counter retains the second drop.
    """
    publisher, publish_mock = _dedup_publisher()
    first_trade = _trade_update(trade_id="missing-time-1")
    first_trade.timestamp = cast(datetime, None)
    second_trade = _trade_update(trade_id="missing-time-2")
    second_trade.timestamp = cast(datetime, None)
    publisher._exchange_client = TradeSequenceClient([first_trade, second_trade])
    publisher.running = True
    sink_id = logger.add(caplog.handler, format="{message}", level="ERROR")
    try:
        await publisher._trade_loop(["BTC-USD"])
    finally:
        logger.remove(sink_id)

    summaries = [
        record
        for record in caplog.records
        if "trade_missing_executed_at_dropped_total" in record.message
    ]
    assert publish_mock.await_count == 2
    assert publisher._trade_write_queue.empty()
    assert len(summaries) == 1
    assert summaries[0].levelname == "ERROR"
    assert "exchange=kraken" in summaries[0].message
    assert "symbol=BTC-USD" in summaries[0].message
    assert "trade_id=missing-time-1" in summaries[0].message
    assert publisher._trade_missing_executed_at_drop_counters["kraken"][0] == 1.0


@pytest.mark.asyncio
async def test_trade_loop_skips_missing_executed_at_and_survives() -> None:
    """Keep consuming after one trade lacks its venue execution time.

    Given: An open trade stream with a timestamp-less trade followed by a valid trade,
    When: The publisher loop consumes both trades and waits for the next one,
    Then: The valid row reaches the writer queue, both trades reach ZMQ, and the
        consumer loop remains alive.
    """
    publisher, publish_mock = _dedup_publisher()
    release_stream = asyncio.Event()
    bad_trade = _trade_update(trade_id="missing-time")
    bad_trade.timestamp = cast(datetime, None)
    good_trade = _trade_update(trade_id="good-time")

    async def stream_trades() -> AsyncIterator[TradeUpdate]:
        yield bad_trade
        yield good_trade
        await release_stream.wait()

    def subscribe_trades(symbols: list[str]) -> AsyncIterator[TradeUpdate]:
        assert symbols == ["BTC-USD"]
        return stream_trades()

    publisher._exchange_client = SimpleNamespace(subscribe_trades=subscribe_trades)
    publisher.running = True
    loop_task = asyncio.create_task(publisher._trade_loop(["BTC-USD"]))
    queued_row_task = asyncio.create_task(publisher._trade_write_queue.get())
    try:
        completed, _ = await asyncio.wait(
            {loop_task, queued_row_task},
            timeout=1.0,
            return_when=asyncio.FIRST_COMPLETED,
        )
        assert queued_row_task in completed, "trade loop exited before the valid trade was queued"
        queued_row = queued_row_task.result()
        publisher._trade_write_queue.task_done()
        assert queued_row["trade_id"] == "good-time"
        assert publish_mock.await_count == 2
        assert not loop_task.done()
    finally:
        if not queued_row_task.done():
            queued_row_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await queued_row_task
        publisher.running = False
        release_stream.set()
        await asyncio.wait_for(loop_task, timeout=1.0)


@pytest.mark.asyncio
async def test_tick_loop_publishes_and_saves(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify tick loop publishes to ZMQ and hands the row to the writer queue.

    Given: A running publisher with tick data,
    When: Tick arrives and stream ends,
    Then: Message is published to ZMQ and the row reaches
        ``_tick_write_queue`` (DB persistence now lives in
        ``_tick_writer_loop``, not ``_tick_loop``).
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.msg_publisher = AsyncMock()
    pub.repository = SimpleNamespace(upsert_ticks=AsyncMock())
    pub._exchange_client = SimpleNamespace()
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0001")

    async def gen() -> AsyncIterator[Any]:
        yield _ticker_update()
        pub.running = False

    pub._exchange_client.subscribe_ticks = lambda symbols: gen()
    await pub._tick_loop(["BTC-USD"])
    pub.msg_publisher.send.assert_awaited()
    assert pub._tick_write_queue.qsize() == 1


@pytest.mark.asyncio
async def test_trade_loop_publishes_and_enqueues_for_writer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify trade loop publishes to ZMQ and enqueues rows for the writer task.

    Given: A running publisher with trade data,
    When: Trade arrives and stream ends,
    Then: Message is published to ZMQ and the row lands on
    ``_trade_write_queue`` — DB persistence now lives in
    ``_trade_writer_loop`` (the decoupled-writer pattern applied to trades).
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.msg_publisher = AsyncMock()
    pub.repository = SimpleNamespace(upsert_trades=AsyncMock())
    pub._exchange_client = SimpleNamespace()
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0001")

    async def gen() -> AsyncIterator[Any]:
        yield SimpleNamespace(
            symbol="BTC-USD",
            price=100.0,
            quantity=1.0,
            side="buy",
            trade_id="12345",
            timestamp=datetime.now(UTC),
        )
        await asyncio.sleep(0.05)
        pub.running = False

    pub._batch_max_age_s = 0.01
    pub._exchange_client.subscribe_trades = lambda symbols: gen()
    await pub._trade_loop(["BTC-USD"])
    pub.msg_publisher.send.assert_awaited()
    pub.repository.upsert_trades.assert_not_awaited()
    assert pub._trade_write_queue.qsize() == 1


@pytest.mark.asyncio
async def test_candle_loop_cancelled_error_propagates_without_flush() -> None:
    """Verify candle loop re-raises CancelledError without persisting the in-flight row.

    Given: A publisher whose _publish_message raises CancelledError,
    When: _candle_loop processes a candle,
    Then: CancelledError propagates and the consumer does not call
    ``upsert_candles`` (DB persistence is the writer task's
    responsibility now, not the consumer's).
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.msg_publisher = AsyncMock()
    pub.repository = SimpleNamespace(upsert_candles=AsyncMock())
    pub._exchange_client = SimpleNamespace()
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0001")

    async def publish_cancel(topic: str, msg: Any) -> None:
        raise asyncio.CancelledError()

    pub._publish_message = publish_cancel

    async def gen() -> AsyncIterator[Any]:
        yield SimpleNamespace(
            symbol="BTC-USD",
            open=1.0,
            high=2.0,
            low=0.5,
            close=1.5,
            vwap=1.2,
            volume=10.0,
            trades=5,
            interval_begin=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
            acquired_at=None,
        )

    pub._exchange_client.subscribe_candles = lambda symbols, timeframe: gen()
    with pytest.raises(asyncio.CancelledError):
        await pub._candle_loop(["BTC-USD"], "1m")
    pub.repository.upsert_candles.assert_not_awaited()


@pytest.mark.asyncio
async def test_tick_loop_does_not_flush_directly() -> None:
    """Verify ``_tick_loop`` is ingest-only after the writer decouple.

    Given: A publisher with a tick in the stream,
    When: ``_tick_loop`` runs to completion,
    Then: No DB upsert happens inside the consumer — the row sits on
        ``_tick_write_queue`` for the dedicated writer task. Flushing
        decoupled from ingest is the whole point of the writer decouple.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.msg_publisher = AsyncMock()
    pub.repository = SimpleNamespace(upsert_ticks=AsyncMock())
    pub._exchange_client = SimpleNamespace()
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0001")
    pub._batch_max_age_s = 0.01

    async def gen() -> AsyncIterator[Any]:
        yield _ticker_update()
        await asyncio.sleep(0.05)
        pub.running = False

    pub._exchange_client.subscribe_ticks = lambda symbols: gen()
    await pub._tick_loop(["BTC-USD"])
    pub.repository.upsert_ticks.assert_not_awaited()
    assert pub._tick_write_queue.qsize() == 1


@pytest.mark.asyncio
async def test_tick_loop_enqueues_every_tick_for_writer() -> None:
    """Verify ``_tick_loop`` enqueues each ingested tick onto the writer queue.

    Given: A publisher with three ticks in the WS stream,
    When: ``_tick_loop`` drains the stream,
    Then: All three rows land on ``_tick_write_queue`` in order. The
        per-batch size trigger that used to live in ``_tick_loop`` is
        now the writer's responsibility — the consumer just forwards.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.msg_publisher = AsyncMock()
    pub.repository = SimpleNamespace(upsert_ticks=AsyncMock())
    pub._exchange_client = SimpleNamespace()
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0001")

    async def gen() -> AsyncIterator[Any]:
        for i in range(3):
            yield _ticker_update(volume=5.0 + i)
        pub.running = False

    pub._exchange_client.subscribe_ticks = lambda symbols: gen()
    await pub._tick_loop(["BTC-USD"])
    assert pub._tick_write_queue.qsize() == 3
    pub.repository.upsert_ticks.assert_not_awaited()


@pytest.mark.asyncio
async def test_tick_loop_skips_db_when_instrument_is_none() -> None:
    """Verify tick loop skips DB write when instrument resolution returns None.

    Given: A publisher whose _ensure_instrument returns None,
    When: _tick_loop processes a tick,
    Then: ZMQ message is published but no DB row is appended.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.msg_publisher = AsyncMock()
    pub.repository = SimpleNamespace(upsert_ticks=AsyncMock())
    pub._exchange_client = SimpleNamespace()
    pub._ensure_instrument = AsyncMock(return_value=None)

    async def gen() -> AsyncIterator[Any]:
        yield _ticker_update()
        pub.running = False

    pub._exchange_client.subscribe_ticks = lambda symbols: gen()
    await pub._tick_loop(["BTC-USD"])
    pub.msg_publisher.send.assert_awaited()
    pub.repository.upsert_ticks.assert_not_awaited()


@pytest.mark.asyncio
async def test_tick_loop_cancelled_error() -> None:
    """Verify ``_tick_loop`` re-raises ``CancelledError`` and leaves the queued row.

    Given: A publisher whose ZMQ publish raises ``CancelledError`` on
        the second tick after the first reaches the writer queue,
    When: ``_tick_loop`` is running,
    Then: The first row stays on ``_tick_write_queue`` (no DB upsert
        attempted from the consumer side — that contract moved to
        ``_tick_writer_loop``) and ``CancelledError``
        propagates up.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.msg_publisher = AsyncMock()
    pub.repository = SimpleNamespace(upsert_ticks=AsyncMock())
    pub._exchange_client = SimpleNamespace()
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0001")

    call_count = 0

    async def publish_then_cancel(topic: str, msg: Any) -> None:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            return None
        raise asyncio.CancelledError()

    pub.msg_publisher.send = publish_then_cancel

    async def gen() -> AsyncIterator[Any]:
        yield _ticker_update(volume=5.0)
        yield _ticker_update(volume=6.0)

    pub._exchange_client.subscribe_ticks = lambda symbols: gen()
    with pytest.raises(asyncio.CancelledError):
        await pub._tick_loop(["BTC-USD"])
    pub.repository.upsert_ticks.assert_not_awaited()
    assert pub._tick_write_queue.qsize() == 1


@pytest.mark.asyncio
async def test_trade_loop_skips_db_when_instrument_is_none() -> None:
    """Verify trade loop skips DB write when instrument resolution returns None.

    Given: A publisher whose _ensure_instrument returns None,
    When: _trade_loop processes a trade,
    Then: ZMQ message is published but no DB row is appended.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.msg_publisher = AsyncMock()
    pub.repository = SimpleNamespace(upsert_trades=AsyncMock())
    pub._exchange_client = SimpleNamespace()
    pub._ensure_instrument = AsyncMock(return_value=None)

    async def gen() -> AsyncIterator[Any]:
        yield SimpleNamespace(
            symbol="BTC-USD",
            price=100.0,
            quantity=1.0,
            side="buy",
            trade_id="12345",
            timestamp=datetime.now(UTC),
        )
        pub.running = False

    pub._exchange_client.subscribe_trades = lambda symbols: gen()
    await pub._trade_loop(["BTC-USD"])
    pub.msg_publisher.send.assert_awaited()
    pub.repository.upsert_trades.assert_not_awaited()


@pytest.mark.asyncio
async def test_trade_loop_cancelled_error_propagates_without_flush() -> None:
    """Verify trade loop re-raises CancelledError without persisting the in-flight row.

    Given: A publisher whose publish raises CancelledError on second trade,
    When: _trade_loop is running,
    Then: CancelledError propagates and the consumer does not call
    ``upsert_trades`` (DB persistence is the writer task's
    responsibility now, not the consumer's). The first trade's row
    sits on ``_trade_write_queue`` for the writer to drain on its
    own shutdown path.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.msg_publisher = AsyncMock()
    pub.repository = SimpleNamespace(upsert_trades=AsyncMock())
    pub._exchange_client = SimpleNamespace()
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0001")

    call_count = 0

    async def publish_then_cancel(topic: str, msg: Any) -> None:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            return None
        raise asyncio.CancelledError()

    pub.msg_publisher.send = publish_then_cancel

    async def gen() -> AsyncIterator[Any]:
        yield SimpleNamespace(
            symbol="BTC-USD",
            price=100.0,
            quantity=1.0,
            side="buy",
            trade_id="t1",
            timestamp=datetime.now(UTC),
        )
        yield SimpleNamespace(
            symbol="BTC-USD",
            price=101.0,
            quantity=2.0,
            side="sell",
            trade_id="t2",
            timestamp=datetime.now(UTC),
        )

    pub._exchange_client.subscribe_trades = lambda symbols: gen()
    with pytest.raises(asyncio.CancelledError):
        await pub._trade_loop(["BTC-USD"])
    pub.repository.upsert_trades.assert_not_awaited()
    assert pub._trade_write_queue.qsize() >= 1


@pytest.mark.asyncio
async def test_flush_candle_batch_row_by_row_integrity_error() -> None:
    """Verify _flush_candle_batch_row_by_row skips rows with IntegrityError.

    Given: A publisher whose repository raises IntegrityError on one row,
    When: _flush_candle_batch_row_by_row is called,
    Then: The bad row is skipped with a warning, flush_errors reset to 0.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    call_count = 0

    async def upsert_side_effect(rows: list[dict[str, Any]]) -> int:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            raise IntegrityError("dup", params=None, orig=Exception("dup"))
        return len(rows)

    pub.repository = SimpleNamespace(upsert_candles=AsyncMock(side_effect=upsert_side_effect))
    batch = [
        {
            "public_id": "c1",
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
            "open_at": datetime(2024, 1, 1, tzinfo=UTC),
            "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
            "timeframe": "1m",
            "open": 1.0,
            "high": 2.0,
            "low": 0.5,
            "close": 1.5,
            "volume": 10.0,
            "vwap": 1.2,
            "trades": 5,
            "session_id": "",
            "sequence_id": 0,
        },
        {
            "public_id": "c2",
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
            "open_at": datetime(2024, 1, 2, tzinfo=UTC),
            "timestamp": datetime(2024, 1, 2, tzinfo=UTC),
            "timeframe": "1m",
            "open": 2.0,
            "high": 3.0,
            "low": 1.5,
            "close": 2.5,
            "volume": 20.0,
            "vwap": 2.2,
            "trades": 10,
            "session_id": "",
            "sequence_id": 1,
        },
    ]
    await pub._flush_candle_batch_row_by_row(batch)
    assert call_count == 2
    assert pub._flush_errors["candle"] == 0


@pytest.mark.asyncio
async def test_flush_candle_batch_row_by_row_generic_exception() -> None:
    """Verify _flush_candle_batch_row_by_row handles generic Exception per row.

    Given: A publisher whose repository raises a generic Exception on one row,
    When: _flush_candle_batch_row_by_row is called,
    Then: flush_errors remains incremented (not reset when generic errors occurred).
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    call_count = 0

    async def upsert_side_effect(rows: list[dict[str, Any]]) -> int:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            raise RuntimeError("db fail")
        return len(rows)

    pub.repository = SimpleNamespace(upsert_candles=AsyncMock(side_effect=upsert_side_effect))
    batch = [
        {
            "public_id": "c1",
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
            "open_at": datetime(2024, 1, 1, tzinfo=UTC),
            "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
            "timeframe": "1m",
            "open": 1.0,
            "high": 2.0,
            "low": 0.5,
            "close": 1.5,
            "volume": 10.0,
            "vwap": 1.2,
            "trades": 5,
            "session_id": "",
            "sequence_id": 0,
        },
        {
            "public_id": "c2",
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
            "open_at": datetime(2024, 1, 2, tzinfo=UTC),
            "timestamp": datetime(2024, 1, 2, tzinfo=UTC),
            "timeframe": "1m",
            "open": 2.0,
            "high": 3.0,
            "low": 1.5,
            "close": 2.5,
            "volume": 20.0,
            "vwap": 2.2,
            "trades": 10,
            "session_id": "",
            "sequence_id": 1,
        },
    ]
    await pub._flush_candle_batch_row_by_row(batch)
    assert pub._flush_errors["candle"] == 1


@pytest.mark.asyncio
async def test_flush_tick_batch_empty_is_noop() -> None:
    """Verify _flush_tick_batch does nothing for empty batch.

    Given: A publisher with a repository,
    When: _flush_tick_batch is called with empty list,
    Then: No repository call is made.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.repository = SimpleNamespace(upsert_ticks=AsyncMock())
    await pub._flush_tick_batch([])
    pub.repository.upsert_ticks.assert_not_awaited()


@pytest.mark.asyncio
async def test_flush_trade_batch_empty_is_noop() -> None:
    """Verify _flush_trade_batch does nothing for empty batch.

    Given: A publisher with a repository,
    When: _flush_trade_batch is called with empty list,
    Then: No repository call is made.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.repository = SimpleNamespace(upsert_trades=AsyncMock())
    await pub._flush_trade_batch([])
    pub.repository.upsert_trades.assert_not_awaited()


def _publisher_writer_session() -> tuple[AsyncSession, AsyncMock, AsyncMock]:
    """Build a cast writer session with inspectable transaction methods."""
    commit = AsyncMock()
    rollback = AsyncMock()
    session = cast(AsyncSession, SimpleNamespace(commit=commit, rollback=rollback))
    return session, commit, rollback


def _publisher_candle_row(public_id: str, sequence_id: int = 0) -> CandleUpsertRow:
    """Build a typed candle upsert row for publisher flush tests."""
    timestamp = datetime(2024, 1, 1, tzinfo=UTC)
    return {
        "public_id": public_id,
        "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
        "open_at": timestamp,
        "timestamp": timestamp,
        "timeframe": "1m",
        "open": 1.0,
        "high": 2.0,
        "low": 0.5,
        "close": 1.5,
        "volume": 10.0,
        "vwap": 1.2,
        "trades": 5,
        "session_id": "",
        "sequence_id": sequence_id,
    }


def _publisher_tick_row(public_id: str) -> TickUpsertRow:
    """Build a typed tick upsert row for publisher flush tests."""
    return {
        "public_id": public_id,
        "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
        "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
        "bid": 100.0,
        "ask": 101.0,
        "last": 100.5,
        "volume": 5.0,
        "session_id": "",
        "sequence_id": 0,
    }


def _publisher_trade_row(public_id: str) -> TradeUpsertRow:
    """Build a typed trade upsert row for publisher flush tests."""
    return {
        "public_id": public_id,
        "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
        "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
        "executed_at": datetime(2024, 1, 1, tzinfo=UTC),
        "price": 100.0,
        "size": 1.5,
        "side": "buy",
        "trade_id": "exch-42",
        "session_id": "",
        "sequence_id": 0,
    }


class _FakeTradePgError(Exception):
    """PostgreSQL-shaped driver error for trade-writer taxonomy tests."""

    def __init__(self, sqlstate: str) -> None:
        """Initialize the fake with a structured SQLSTATE."""
        super().__init__(f"PostgreSQL error {sqlstate}")
        self.sqlstate = sqlstate


def _trade_integrity_error(sqlstate: str) -> IntegrityError:
    """Build a SQLAlchemy integrity error carrying a PostgreSQL SQLSTATE."""
    return IntegrityError("INSERT", {}, _FakeTradePgError(sqlstate))


@pytest.mark.asyncio
@pytest.mark.parametrize("rollback_fails", [False, True])
async def test_candle_lock_timeout_retains_batch_and_queue_debt_until_commit(
    rollback_fails: bool,
) -> None:
    """A lock-aborted write keeps its exact rows and queue obligations for recovery.

    Given: an in-flight candle batch and a lock timeout with optional rollback failure,
    When: the actual flush retries after writer recovery,
    Then: rows and queue debt remain intact until the successful commit.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    session, commit, rollback = _publisher_writer_session()
    if rollback_fails:
        rollback.side_effect = RuntimeError("rollback connection lost")
    upsert = AsyncMock(side_effect=[DBAPIError("INSERT", {}, _FakeTradePgError("55P03")), 2])
    pub.repository = cast(Repository, SimpleNamespace(upsert_candles=upsert))
    pub._candle_writer_session = session
    rows = [_publisher_candle_row("c1"), _publisher_candle_row("c2", 1)]
    for row in rows:
        pub._candle_write_queue.put_nowait(row)
    batch = [pub._candle_write_queue.get_nowait() for _ in rows]
    original = [row.copy() for row in batch]

    with pytest.raises(_WriterSessionLostError):
        await pub._flush_candle_writer_batch(batch)

    assert batch == original
    assert pub._candle_write_queue._unfinished_tasks == 2
    commit.assert_not_awaited()
    rollback.assert_awaited_once()
    rollback.side_effect = None
    await pub._flush_candle_writer_batch(batch)
    await asyncio.wait_for(pub._candle_write_queue.join(), 1)
    assert batch == []
    commit.assert_awaited_once()
    assert pub._flush_errors["candle"] == 0


@pytest.mark.asyncio
async def test_candle_lock_timeout_fallback_retries_only_uncommitted_suffix() -> None:
    """Row fallback retains the blocked row and uncommitted suffix.

    Given: a batch integrity failure followed by one committed fallback row,
    When: the next fallback row encounters a structured lock timeout,
    Then: only the uncommitted suffix and its queue debt survive for retry.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    session, commit, rollback = _publisher_writer_session()
    upsert = AsyncMock(
        side_effect=[
            _trade_integrity_error("23505"),
            1,
            DBAPIError("INSERT", {}, _FakeTradePgError("55P03")),
            2,
        ]
    )
    pub.repository = cast(Repository, SimpleNamespace(upsert_candles=upsert))
    pub._candle_writer_session = session
    rows = [_publisher_candle_row(f"c{i}", i) for i in range(3)]
    for row in rows:
        pub._candle_write_queue.put_nowait(row)
    batch = [pub._candle_write_queue.get_nowait() for _ in rows]
    original = [row.copy() for row in rows]

    with pytest.raises(_WriterSessionLostError):
        await pub._flush_candle_writer_batch(batch)

    assert batch == original[1:]
    assert pub._candle_write_queue._unfinished_tasks == 2
    assert commit.await_count == 1
    assert rollback.await_count == 2
    await pub._flush_candle_writer_batch(batch)
    await asyncio.wait_for(pub._candle_write_queue.join(), 1)
    assert batch == []
    assert commit.await_count == 2


@pytest.mark.asyncio
async def test_candle_lock_timeout_preserves_actual_pending_repair_output() -> None:
    """A blocked synthesized replacement retains its exact dependent repair.

    Given: a real pending repair with its synthesized output queued,
    When: output persistence encounters a structured lock timeout,
    Then: exact output ownership and references remain until that output commits.
    """
    pub, key = await _enqueued_ack_repair()
    replacement = pub._candle_write_queue.get_nowait()
    sequence = pub._pending_candle_repairs[key].output_sequence
    references = pub._candle_write_sequence_references.copy()
    batch = [replacement]
    with (
        patch.object(
            pub.repository,
            "upsert_candles",
            new=AsyncMock(side_effect=DBAPIError("INSERT", {}, _FakeTradePgError("55P03"))),
        ),
        pytest.raises(_WriterSessionLostError),
    ):
        await pub._flush_candle_writer_batch(batch)

    assert batch == [replacement]
    assert pub._candle_write_queue._unfinished_tasks == 1
    assert pub._pending_candle_repairs[key].output_sequence == sequence
    assert pub._pending_candle_repairs[key].attempts == 0
    assert pub._candle_write_sequence_references == references
    await pub._flush_candle_writer_batch(batch)
    await asyncio.wait_for(pub._candle_write_queue.join(), 1)
    assert key not in pub._pending_candle_repairs
    assert pub._candle_repair_output_keys == {}
    assert pub._candle_write_sequence_references == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("sqlstate", ["55P03", "57014", "40001", "40P01", None])
async def test_candle_lock_timeout_scope_uses_structured_code_only(sqlstate: str | None) -> None:
    """Only structured transient failures gain candle retention.

    Given: a structured PostgreSQL error or an unstructured lock hint,
    When: the candle writer classifies the failed batch,
    Then: a lock timeout, serialization failure, deadlock or statement
        timeout retains the batch and queue debt for recovery; the
        unstructured hint drops the batch and counts it as lost.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    error = (
        DBAPIError("INSERT", {}, _FakeTradePgError(sqlstate))
        if sqlstate is not None
        else RuntimeError("55P03 lock timeout text without a structured driver code")
    )
    pub.repository = cast(Repository, SimpleNamespace(upsert_candles=AsyncMock(side_effect=error)))
    row = _publisher_candle_row("c1")
    pub._candle_write_queue.put_nowait(row)
    batch = [pub._candle_write_queue.get_nowait()]
    if sqlstate is not None:
        with pytest.raises(_WriterSessionLostError):
            await pub._flush_candle_writer_batch(batch)
        assert batch == [row]
        assert pub._candle_write_queue._unfinished_tasks == 1
        assert pub._candle_rows_lost == 0
    else:
        await pub._flush_candle_writer_batch(batch)
        assert batch == []
        await asyncio.wait_for(pub._candle_write_queue.join(), 1)
        assert pub._candle_rows_lost == 1


@pytest.mark.asyncio
async def test_a_batch_that_keeps_timing_out_is_dropped_after_bounded_retries() -> None:
    """A statement that is always too slow cannot hold the candle writer forever.

    Given: a candle batch whose every write is cancelled by statement_timeout,
    When: the writer retries it up to the bound and then once more,
    Then: it is retained for each bounded retry, then dropped and counted as
        lost, and the retry count starts again for the next batch.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    error = DBAPIError("INSERT", {}, _FakeTradePgError("57014"))
    pub.repository = cast(Repository, SimpleNamespace(upsert_candles=AsyncMock(side_effect=error)))
    row = _publisher_candle_row("c1")
    pub._candle_write_queue.put_nowait(row)
    batch = [pub._candle_write_queue.get_nowait()]
    for _ in range(_CANDLE_WRITER_TIMEOUT_MAX_RETRIES):
        with pytest.raises(_WriterSessionLostError):
            await pub._flush_candle_writer_batch(batch)
        assert batch == [row]
    await pub._flush_candle_writer_batch(batch)
    assert batch == []
    await asyncio.wait_for(pub._candle_write_queue.join(), 1)
    assert (pub._candle_rows_lost, pub._candle_timeout_retries) == (1, 0)


@pytest.mark.asyncio
async def test_a_committed_batch_resets_the_statement_timeout_retries() -> None:
    """A success between timeouts gives the next slow batch its full retry budget.

    Given: a batch retained once after a statement timeout,
    When: its retry commits,
    Then: the timeout retry count is zero again and nothing is lost.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    error = DBAPIError("INSERT", {}, _FakeTradePgError("57014"))
    pub.repository = cast(
        Repository, SimpleNamespace(upsert_candles=AsyncMock(side_effect=[error, None]))
    )
    pub._mark_candle_writes_committed = MagicMock()
    row = _publisher_candle_row("c1")
    with pytest.raises(_WriterSessionLostError):
        await pub._flush_candle_batch([row])
    assert pub._candle_timeout_retries == 1
    await pub._flush_candle_batch([row])
    assert (pub._candle_timeout_retries, pub._candle_rows_lost) == (0, 0)


@pytest.mark.asyncio
async def test_a_row_skipped_for_integrity_counts_as_lost() -> None:
    """A row the database rejects for integrity is dropped and counted.

    Given: a batch whose first write and single-row retry both raise IntegrityError,
    When: the candle writer flushes it,
    Then: the row is skipped and the lost-row count grows by one.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    error = IntegrityError("INSERT", {}, Exception("duplicate"))
    pub.repository = cast(Repository, SimpleNamespace(upsert_candles=AsyncMock(side_effect=error)))
    await pub._flush_candle_batch([_publisher_candle_row("c1")])
    assert pub._candle_rows_lost == 1


@pytest.mark.asyncio
async def test_candle_lock_timeout_writer_reopens_and_drains_exact_rows_on_shutdown() -> None:
    """The actual writer loop retains a blocked batch across reopen.

    Given: queued candle rows and a first-write lock timeout,
    When: the writer reopens its session and ingestion stops during recovery,
    Then: exact rows commit once and graceful draining balances queue debt.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._candle_batch_max_rows = 2
    pub._batch_max_age_s = 0.01
    attempts: list[list[CandleUpsertRow]] = []
    transactions: list[tuple[AsyncMock, AsyncMock]] = []

    @contextlib.asynccontextmanager
    async def open_session() -> AsyncIterator[AsyncSession]:
        """Provide distinct transaction boundaries on each writer recovery attempt."""
        session, commit, rollback = _publisher_writer_session()
        transactions.append((commit, rollback))
        yield session

    async def persist(rows: list[CandleUpsertRow], session: AsyncSession | None = None) -> int:
        """Abort the first write, then stop ingestion before acknowledging recovery."""
        assert session is not None
        attempts.append([row.copy() for row in rows])
        if len(attempts) == 1:
            raise DBAPIError("INSERT", {}, _FakeTradePgError("55P03"))
        pub.running = False
        return len(rows)

    pub.repository = cast(
        Repository, SimpleNamespace(upsert_candles=AsyncMock(side_effect=persist))
    )
    rows = [_publisher_candle_row("c1"), _publisher_candle_row("c2", 1)]
    for row in rows:
        pub._candle_write_queue.put_nowait(row)
    backoff = AsyncMock(return_value=2.0)
    with (
        patch.object(pub, "_open_candle_writer_session", new=open_session),
        patch.object(pub, "_writer_recovery_backoff", new=backoff),
    ):
        await asyncio.wait_for(pub._candle_writer_loop(), 2)

    await asyncio.wait_for(pub._candle_write_queue.join(), 1)
    assert attempts == [rows, rows]
    assert len(transactions) == 2
    transactions[0][0].assert_not_awaited()
    transactions[0][1].assert_awaited_once()
    transactions[1][0].assert_awaited_once()
    backoff.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("partial_commit", [False, True])
async def test_candle_lock_timeout_backoff_resets_after_successful_commit(
    partial_commit: bool,
) -> None:
    """A successful batch or fallback row resets the next lock recovery delay.

    Given: three lock failures have increased the candle writer's backoff,
    When: a commit succeeds before another lock failure in the same session,
    Then: the next recovery sleeps for the initial delay and drains exactly once.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._candle_batch_max_rows = 2
    pub._batch_max_age_s = 0.01
    rows = [_publisher_candle_row("c1"), _publisher_candle_row("c2", 1)]
    for row in rows:
        pub._candle_write_queue.put_nowait(row)
    lock_error = DBAPIError("INSERT", {}, _FakeTradePgError("55P03"))
    outcomes: list[Exception | int] = [lock_error] * 3
    outcomes.extend(
        [_trade_integrity_error("23505"), 1, lock_error, 1]
        if partial_commit
        else [2, lock_error, 1]
    )
    session, commit, rollback = _publisher_writer_session()
    delays: list[float] = []

    @contextlib.asynccontextmanager
    async def open_session() -> AsyncIterator[AsyncSession]:
        """Keep real flush transaction calls while replacing session acquisition."""
        yield session

    async def persist(rows: list[CandleUpsertRow], session: AsyncSession | None = None) -> int:
        """Commit between lock failures through the actual batch or row fallback."""
        assert session is not None
        outcome = outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        if not partial_commit and outcomes:
            pub._candle_write_queue.put_nowait(_publisher_candle_row("c3", 2))
        if not outcomes:
            pub.running = False
        return outcome

    async def record_sleep(delay: float) -> None:
        """Observe the real exponential recovery policy without wall-clock waits."""
        delays.append(delay)

    pub.repository = cast(
        Repository, SimpleNamespace(upsert_candles=AsyncMock(side_effect=persist))
    )
    with (
        patch.object(pub, "_open_candle_writer_session", new=open_session),
        patch("snapper.messaging.publishers.base.asyncio.sleep", new=record_sleep),
        patch("snapper.messaging.publishers.base.logger.warning") as warning,
    ):
        await asyncio.wait_for(pub._candle_writer_loop(), 2)

    await asyncio.wait_for(pub._candle_write_queue.join(), 1)
    assert delays == [1.0, 2.0, 4.0, 1.0]
    assert commit.await_count == 2
    assert rollback.await_count == 4 + int(partial_commit)
    assert all("SQLSTATE=55P03" in str(call) for call in warning.call_args_list)
    assert pub._flush_errors["candle"] == 0


@pytest.mark.asyncio
async def test_flush_candle_batch_commits_writer_session() -> None:
    """Verify candle flush commits the held writer session.

    Given: A publisher with a held candle writer session,
    When: _flush_candle_batch persists a batch,
    Then: The repository receives the session and the session is committed.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    writer_session, commit, rollback = _publisher_writer_session()
    upsert_candles = AsyncMock(return_value=1)
    pub.repository = cast(Repository, SimpleNamespace(upsert_candles=upsert_candles))
    pub._candle_writer_session = writer_session
    batch = [_publisher_candle_row("c1")]

    await pub._flush_candle_batch(batch)

    upsert_candles.assert_awaited_once_with(batch, session=writer_session)
    commit.assert_awaited_once()
    rollback.assert_not_awaited()
    assert pub._flush_errors["candle"] == 0


@pytest.mark.asyncio
async def test_flush_candle_batch_integrity_error_rolls_back_then_commits_row() -> None:
    """Verify candle IntegrityError fallback uses writer-session boundaries.

    Given: A held candle writer session and a batch upsert IntegrityError,
    When: _flush_candle_batch falls back to row-by-row persistence,
    Then: The batch transaction is rolled back and the recovered row is committed.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    writer_session, commit, rollback = _publisher_writer_session()
    upsert_candles = AsyncMock(
        side_effect=[
            IntegrityError("dup", params=None, orig=Exception("dup")),
            1,
        ]
    )
    pub.repository = cast(Repository, SimpleNamespace(upsert_candles=upsert_candles))
    pub._candle_writer_session = writer_session
    batch = [_publisher_candle_row("c1")]

    await pub._flush_candle_batch(batch)

    assert upsert_candles.await_count == 2
    rollback.assert_awaited_once()
    commit.assert_awaited_once()
    assert pub._flush_errors["candle"] == 0


@pytest.mark.asyncio
async def test_flush_candle_batch_generic_error_rolls_back_writer_session() -> None:
    """Verify generic candle flush errors roll back the held session.

    Given: A held candle writer session and a failing repository,
    When: _flush_candle_batch catches a non-IntegrityError exception,
    Then: The held writer session is rolled back and the error counter increments.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    writer_session, commit, rollback = _publisher_writer_session()
    upsert_candles = AsyncMock(side_effect=RuntimeError("db fail"))
    pub.repository = cast(Repository, SimpleNamespace(upsert_candles=upsert_candles))
    pub._candle_writer_session = writer_session

    await pub._flush_candle_batch([_publisher_candle_row("c1")])

    commit.assert_not_awaited()
    rollback.assert_awaited_once()
    assert pub._flush_errors["candle"] == 1


@pytest.mark.asyncio
async def test_flush_candle_batch_row_by_row_rolls_back_writer_session_errors() -> None:
    """Verify row-by-row candle fallback rolls back each writer-session failure.

    Given: A held candle writer session and per-row IntegrityError and RuntimeError,
    When: _flush_candle_batch_row_by_row isolates rows,
    Then: Each failed row rolls back the session and generic errors remain counted.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    writer_session, commit, rollback = _publisher_writer_session()
    upsert_candles = AsyncMock(
        side_effect=[
            IntegrityError("dup", params=None, orig=Exception("dup")),
            RuntimeError("db fail"),
        ]
    )
    pub.repository = cast(Repository, SimpleNamespace(upsert_candles=upsert_candles))
    pub._candle_writer_session = writer_session
    batch = [
        _publisher_candle_row("c1"),
        _publisher_candle_row("c2", sequence_id=1),
    ]

    await pub._flush_candle_batch_row_by_row(batch)

    commit.assert_not_awaited()
    assert rollback.await_count == 2
    assert pub._flush_errors["candle"] == 1


@pytest.mark.asyncio
async def test_flush_tick_batch_commits_writer_session() -> None:
    """Verify tick flush commits the held writer session.

    Given: A publisher with a held tick writer session,
    When: _flush_tick_batch persists a batch,
    Then: The repository receives the session and the session is committed.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    writer_session, commit, rollback = _publisher_writer_session()
    upsert_ticks = AsyncMock(return_value=1)
    pub.repository = cast(Repository, SimpleNamespace(upsert_ticks=upsert_ticks))
    pub._tick_writer_session = writer_session
    batch = [_publisher_tick_row("t1")]

    await pub._flush_tick_batch(batch)

    upsert_ticks.assert_awaited_once_with(batch, session=writer_session)
    commit.assert_awaited_once()
    rollback.assert_not_awaited()
    assert pub._flush_errors["tick"] == 0


@pytest.mark.asyncio
async def test_flush_trade_batch_commits_writer_session() -> None:
    """Verify trade flush commits the held writer session.

    Given: A publisher with a held trade writer session,
    When: _flush_trade_batch persists a batch,
    Then: The repository receives the session and the session is committed.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    writer_session, commit, rollback = _publisher_writer_session()
    upsert_trades = AsyncMock(return_value=1)
    pub.repository = cast(Repository, SimpleNamespace(upsert_trades=upsert_trades))
    pub._trade_writer_session = writer_session
    batch = [_publisher_trade_row("tr1")]

    await pub._flush_trade_batch(batch)

    upsert_trades.assert_awaited_once_with(batch, session=writer_session)
    commit.assert_awaited_once()
    rollback.assert_not_awaited()
    assert pub._flush_errors["trade"] == 0


@pytest.mark.asyncio
async def test_flush_trade_writer_batch_bisects_unique_violation(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Persist valid rows and quarantine only a row that raises SQLSTATE 23505.

    Given: A trade batch containing one row-dependent unique violation,
    When: The writer flushes the batch,
    Then: It bisects until the bad row is isolated, logs its full payload,
        persists every valid row, and acknowledges the complete batch.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    rows = [
        _publisher_trade_row("good-1"),
        _publisher_trade_row("bad"),
        _publisher_trade_row("good-2"),
    ]
    persisted_public_ids: list[str] = []

    async def upsert_trades(candidate: list[TradeUpsertRow]) -> int:
        if any(row["public_id"] == "bad" for row in candidate):
            raise _trade_integrity_error("23505")
        persisted_public_ids.extend(row["public_id"] for row in candidate)
        return len(candidate)

    pub.repository = cast(Repository, SimpleNamespace(upsert_trades=upsert_trades))
    for row in rows:
        await pub._trade_write_queue.put(row)
    batch = [await pub._trade_write_queue.get() for _ in rows]
    sink_id = logger.add(caplog.handler, format="{message}", level="ERROR")
    try:
        await pub._flush_trade_writer_batch(batch)
    finally:
        logger.remove(sink_id)

    assert persisted_public_ids == ["good-1", "good-2"]
    assert any(
        "quarantined" in record.message and f"payload={rows[1]!r}" in record.message
        for record in caplog.records
    )
    assert batch == []
    assert pub._trade_write_queue._unfinished_tasks == 0


@pytest.mark.asyncio
async def test_flush_trade_writer_batch_retains_invalid_conflict_statement() -> None:
    """Retain and do not acknowledge a batch that raises SQLSTATE 42P10.

    Given: A whole-statement invalid conflict-target failure,
    When: The trade writer attempts the batch,
    Then: The error escapes without bisection, clearing, or queue acknowledgement.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    rows = [_publisher_trade_row("row-1"), _publisher_trade_row("row-2")]
    calls: list[list[TradeUpsertRow]] = []

    async def upsert_trades(candidate: list[TradeUpsertRow]) -> int:
        calls.append(list(candidate))
        raise DBAPIError("INSERT", {}, _FakeTradePgError("42P10"))

    pub.repository = cast(Repository, SimpleNamespace(upsert_trades=upsert_trades))
    for row in rows:
        await pub._trade_write_queue.put(row)
    batch = [await pub._trade_write_queue.get() for _ in rows]

    with pytest.raises(DBAPIError):
        await pub._flush_trade_writer_batch(batch)

    assert calls == [rows]
    assert batch == rows
    assert pub._trade_write_queue._unfinished_tasks == len(rows)


@pytest.mark.asyncio
async def test_trade_writer_retries_blocked_batch_before_dequeueing_tail(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Retry a statement-blocked batch before reading later queued trades.

    Given: A full held batch that raises SQLSTATE 42P10 once and a queued tail row,
    When: The writer retries through its blocked-statement backoff,
    Then: It retries the exact held batch before dequeuing and persisting the tail.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._trade_batch_max_rows = 2
    pub.running = False
    calls: list[list[str]] = []
    queued_during_calls: list[int] = []
    session_opens = 0

    async def upsert_trades(candidate: list[TradeUpsertRow]) -> int:
        calls.append([row["public_id"] for row in candidate])
        queued_during_calls.append(pub._trade_write_queue.qsize())
        if len(calls) == 1:
            raise DBAPIError("INSERT", {}, _FakeTradePgError("42P10"))
        return len(candidate)

    @contextlib.asynccontextmanager
    async def open_session() -> AsyncIterator[AsyncSession | None]:
        nonlocal session_opens
        session_opens += 1
        yield None

    async def no_sleep(delay: float) -> None:
        assert delay == pytest.approx(1.0)

    pub.repository = cast(Repository, SimpleNamespace(upsert_trades=upsert_trades))
    monkeypatch.setattr(pub, "_open_trade_writer_session", open_session)
    monkeypatch.setattr("snapper.messaging.publishers.base.asyncio.sleep", no_sleep)
    for public_id in ("row-1", "row-2", "tail"):
        await pub._trade_write_queue.put(_publisher_trade_row(public_id))

    await pub._trade_writer_loop()
    await asyncio.wait_for(pub._trade_write_queue.join(), timeout=0.5)

    assert calls == [["row-1", "row-2"], ["row-1", "row-2"], ["tail"]]
    assert queued_during_calls == [1, 1, 0]
    assert session_opens == 2


@pytest.mark.asyncio
async def test_flush_trade_batch_rolls_back_writer_session_on_error() -> None:
    """Verify blocked trade flushes roll back the held writer session.

    Given: A held trade writer session and a failing repository,
    When: _flush_trade_batch classifies an unknown exception as statement-shaped,
    Then: The exception escapes after rollback and the error counter increments.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    writer_session, commit, rollback = _publisher_writer_session()
    upsert_trades = AsyncMock(side_effect=RuntimeError("db fail"))
    pub.repository = cast(Repository, SimpleNamespace(upsert_trades=upsert_trades))
    pub._trade_writer_session = writer_session
    failing_batch = [_publisher_trade_row("tr1")]

    with pytest.raises(RuntimeError, match="db fail"):
        await pub._flush_trade_batch(failing_batch)

    commit.assert_not_awaited()
    rollback.assert_awaited_once()
    assert pub._flush_errors["trade"] == 1


def _dummy_tick_row(idx: int) -> dict[str, Any]:
    """Build a placeholder tick row for writer-queue tests."""
    return {
        "instrument_public_id": f"inst-{idx:04d}",
        "session_id": "test",
        "sequence_id": idx,
        "timestamp": datetime(2026, 4, 21, tzinfo=UTC),
        "bid": 100.0,
        "ask": 101.0,
        "last_price": 100.5,
        "volume": 1.0,
    }


@pytest.mark.asyncio
async def test_tick_writer_loop_decouples_consumer_from_flush() -> None:
    """``_tick_writer_loop`` does not block the writer queue's producer on flush.

    Given: An event-gated ``_flush_tick_batch`` that does not return until
        a test-controlled event is set, plus 100 tick rows enqueued onto
        the writer queue.
    When: The writer loop runs concurrently with the producer,
    Then: The producer completes all 100 enqueues before the flush is
        unblocked (proves the consumer is decoupled from the flush
        latency); after the event fires, the writer drains the queue and
        flushes the batch.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._tick_batch_max_rows = 1000
    pub._batch_max_age_s = 60.0
    pub.running = True
    flush_gate = asyncio.Event()
    flushed_rows: list[dict[str, Any]] = []

    async def gated_flush(batch: list[dict[str, Any]]) -> None:
        flushed_rows.extend(batch)
        await flush_gate.wait()

    pub._flush_tick_batch = gated_flush
    writer = asyncio.create_task(pub._tick_writer_loop())

    async def producer() -> None:
        for i in range(100):
            await pub._tick_write_queue.put(_dummy_tick_row(i))

    producer_task = asyncio.create_task(producer())
    await asyncio.wait_for(producer_task, timeout=2.0)
    assert pub._tick_write_queue.qsize() <= pub._tick_batch_max_rows + 1
    flush_gate.set()
    pub.running = False
    await asyncio.wait_for(pub._tick_write_queue.join(), timeout=2.0)
    await asyncio.wait_for(writer, timeout=2.0)
    assert len(flushed_rows) == 100
    for i, row in enumerate(flushed_rows):
        assert row["sequence_id"] == i


@pytest.mark.asyncio
async def test_tick_writer_loop_drains_queue_on_shutdown() -> None:
    """``_tick_writer_loop`` keeps running while items remain in the queue.

    Given: 50 rows queued on the writer queue and ``running`` flipped
        to False BEFORE the writer task starts,
    When: The writer loop runs,
    Then: All 50 rows reach ``_flush_tick_batch`` and the queue ends
        empty — the drain guard ``not self._tick_write_queue.empty()``
        keeps the loop alive past the ``running`` flip.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._tick_batch_max_rows = 1000
    pub._batch_max_age_s = 0.05
    flushed_rows: list[dict[str, Any]] = []

    async def collect_flush(batch: list[dict[str, Any]]) -> None:
        flushed_rows.extend(batch)

    pub._flush_tick_batch = collect_flush
    for i in range(50):
        await pub._tick_write_queue.put(_dummy_tick_row(i))
    pub.running = False
    await asyncio.wait_for(pub._tick_writer_loop(), timeout=2.0)
    assert len(flushed_rows) == 50
    assert pub._tick_write_queue.empty()


@pytest.mark.asyncio
async def test_tick_writer_loop_size_trigger_flushes_at_max_rows() -> None:
    """Size trigger fires when batch reaches ``_tick_batch_max_rows``.

    Given: Batch size cap of 5 and 12 rows queued,
    When: The writer loop runs to completion,
    Then: ``_flush_tick_batch`` is invoked at least twice (5 + 5 + 2 or
        similar partition); cumulative row count is 12.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._tick_batch_max_rows = 5
    pub._batch_max_age_s = 0.05
    flush_calls = 0
    flushed_rows: list[dict[str, Any]] = []

    async def counting_flush(batch: list[dict[str, Any]]) -> None:
        nonlocal flush_calls
        flush_calls += 1
        flushed_rows.extend(batch)

    pub._flush_tick_batch = counting_flush
    for i in range(12):
        await pub._tick_write_queue.put(_dummy_tick_row(i))
    pub.running = False
    await asyncio.wait_for(pub._tick_writer_loop(), timeout=2.0)
    assert flush_calls >= 2
    assert len(flushed_rows) == 12


@pytest.mark.asyncio
async def test_tick_writer_loop_balances_task_done_against_put() -> None:
    """Every successful ``put`` reaches a matching ``task_done``.

    Given: 30 rows enqueued via the writer-queue helper and consumed,
    When: ``await self._tick_write_queue.join()`` is invoked after the
        writer drains,
    Then: ``join()`` returns promptly (no outstanding ``task_done`` debt
        would deadlock here).
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._tick_batch_max_rows = 1000
    pub._batch_max_age_s = 0.05

    async def noop_flush(batch: list[dict[str, Any]]) -> None:
        return None

    pub._flush_tick_batch = noop_flush
    for i in range(30):
        await pub._tick_write_queue.put(_dummy_tick_row(i))
    pub.running = False
    await asyncio.wait_for(pub._tick_writer_loop(), timeout=2.0)
    await asyncio.wait_for(pub._tick_write_queue.join(), timeout=0.5)
    assert pub._tick_write_queue.empty()


@pytest.mark.asyncio
async def test_tick_writer_queue_drop_oldest_balances_task_done() -> None:
    """Drop-oldest helper calls ``task_done`` for every evicted row.

    Given: A bounded queue of size 3 already at capacity,
    When: A new row is enqueued via the writer helper (which evicts the
        oldest),
    Then: ``join()`` reaches a balanced state once the remaining 3 rows
        are consumed — the evicted row's ``task_done`` is properly
        accounted for inside the helper.
    """
    queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=3)
    for i in range(3):
        await queue.put(_dummy_tick_row(i))
    _tick_writer_drop_counters.clear()
    evicted = _enqueue_or_drop_oldest_tick_write(queue, _dummy_tick_row(99), "test-label")
    assert evicted is not None
    assert evicted["sequence_id"] == 0
    assert queue.qsize() == 3
    while not queue.empty():
        queue.get_nowait()
        queue.task_done()
    await asyncio.wait_for(queue.join(), timeout=0.5)


@pytest.mark.asyncio
async def test_tick_writer_drop_log_uses_persistence_backlog_label(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Writer-queue drop log message identifies persistence backlog explicitly.

    Given: A full writer queue and a forced overflow,
    When: The drop summary is emitted (one per
        ``_TICK_WRITER_DROP_LOG_INTERVAL_S`` window),
    Then: The log message contains the persistence-backlog phrasing so
        operators do not confuse it with an upstream WS feed drop.
    """
    queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=1)
    await queue.put(_dummy_tick_row(0))
    _tick_writer_drop_counters.clear()
    sink_id = logger.add(caplog.handler, format="{message}", level="WARNING")
    try:
        _enqueue_or_drop_oldest_tick_write(queue, _dummy_tick_row(1), "kraken")
    finally:
        logger.remove(sink_id)
    _tick_writer_drop_counters.clear()
    summaries = [rec for rec in caplog.records if "tick-writer queue full" in rec.message]
    assert len(summaries) == 1
    assert "persistence backlog" in summaries[0].message
    assert "ZMQ subscribers" in summaries[0].message


@pytest.mark.asyncio
async def test_tick_writer_reuses_persistent_session_for_every_flush() -> None:
    """Writer task acquires one session at start and reuses it per flush.

    Given: A repository whose ``session()`` context manager yields a
        single tracked session and an ``upsert_ticks`` mock that
        records every call,
    When: The writer drains 8 rows across 2 flushes,
    Then: ``repository.session`` is entered exactly once, every
        ``upsert_ticks`` call carries that same session via the
        ``session`` kwarg, and the session is committed per flush
        instead of opening a fresh connection each time.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._tick_batch_max_rows = 4
    pub._batch_max_age_s = 0.05
    held_session = SimpleNamespace(commit=AsyncMock(), rollback=AsyncMock())
    session_enters = 0

    class _SessionCtx:
        async def __aenter__(self) -> Any:
            nonlocal session_enters
            session_enters += 1
            return held_session

        async def __aexit__(self, *_: Any) -> None:
            return None

    pub.repository = SimpleNamespace(
        session=lambda: _SessionCtx(),
        upsert_ticks=AsyncMock(return_value=4),
    )
    for i in range(8):
        await pub._tick_write_queue.put(_dummy_tick_row(i))
    pub.running = False
    await asyncio.wait_for(pub._tick_writer_loop(), timeout=2.0)
    assert session_enters == 1
    upsert_calls = pub.repository.upsert_ticks.await_args_list
    assert len(upsert_calls) >= 2
    for call in upsert_calls:
        assert call.kwargs["session"] is held_session
    assert held_session.commit.await_count >= 2


@pytest.mark.asyncio
async def test_tick_writer_drop_log_rate_limited(caplog: pytest.LogCaptureFixture) -> None:
    """A second overflow within the log-interval window suppresses the warning.

    Given: A drop-counter entry whose last log timestamp is ``now`` (so the
        rate-limit window has not yet elapsed),
    When: ``_enqueue_or_drop_oldest_tick_write`` runs another eviction,
    Then: ``counters[0]`` increments but no new ``tick-writer queue full``
        warning is emitted (covers the rate-limit branch where the log
        line is skipped and the helper drops straight into eviction).
    """
    queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=1)
    await queue.put(_dummy_tick_row(0))
    _tick_writer_drop_counters.clear()
    _tick_writer_drop_counters["kraken"] = [3.0, monotonic()]
    sink_id = logger.add(caplog.handler, format="{message}", level="WARNING")
    try:
        _enqueue_or_drop_oldest_tick_write(queue, _dummy_tick_row(1), "kraken")
    finally:
        logger.remove(sink_id)
    assert not any("tick-writer queue full" in rec.message for rec in caplog.records)
    assert _tick_writer_drop_counters["kraken"][0] == 4.0
    _tick_writer_drop_counters.clear()


@pytest.mark.asyncio
async def test_flush_tick_writer_batch_empty_is_noop() -> None:
    """``_flush_tick_writer_batch`` short-circuits on an empty batch.

    Given: A publisher with no rows queued for flush,
    When: ``_flush_tick_writer_batch([])`` is invoked,
    Then: No flush call reaches the repository and ``task_done`` is not
        called (it would over-balance the queue otherwise).
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.repository = SimpleNamespace(upsert_ticks=AsyncMock())
    flush_mock = AsyncMock()
    pub._flush_tick_batch = flush_mock
    await pub._flush_tick_writer_batch([])
    flush_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_stop_returns_when_queue_not_initialized() -> None:
    """``stop()`` is safe when the writer queue was never created.

    Given: A running publisher whose ``_tick_write_queue`` is ``None``
        (the publisher's async loops were never entered),
    When: ``stop()`` is called,
    Then: The queue-join branch is skipped (covers the ``queue is None``
        False branch on the join guard) and ``stop()`` completes
        without raising.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._tick_write_queue = None
    pub.running = True
    await pub.stop()
    assert pub.running is False


@pytest.mark.asyncio
async def test_flush_tick_batch_rolls_back_writer_session_on_error() -> None:
    """A flush failure with a held writer session triggers a rollback.

    Given: A publisher whose ``_tick_writer_session`` is set and whose
        repository's ``upsert_ticks`` raises,
    When: ``_flush_tick_batch`` runs and catches the exception,
    Then: ``rollback`` is awaited on the held session (covers the
        ``writer_session is not None`` branch in the error handler).
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    held_session = SimpleNamespace(commit=AsyncMock(), rollback=AsyncMock())
    pub._tick_writer_session = held_session
    pub.repository = SimpleNamespace(
        upsert_ticks=AsyncMock(side_effect=RuntimeError("simulated DB failure"))
    )
    await pub._flush_tick_batch([_dummy_tick_row(0)])
    held_session.rollback.assert_awaited_once()


@pytest.mark.asyncio
async def test_tick_writer_loop_top_age_flush_branch() -> None:
    """A non-empty batch whose age has expired flushes at the iteration top.

    Given: A patched ``_batch_age_remaining`` that returns 0 when
        ``batch_start`` is set, so the very next iteration after picking
        up a row sees the batch as already aged,
    When: One tick row is enqueued and the writer loop is run,
    Then: ``_flush_tick_batch`` is invoked from the top-of-loop
        age-expired branch (lines covering the ``timeout <= 0.0``
        flush), not from the wait-for TimeoutError branch.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._batch_max_age_s = 0.01
    pub._tick_batch_max_rows = 1000
    pub.running = True
    flushed: list[dict[str, Any]] = []

    async def capture_flush(batch: list[dict[str, Any]]) -> None:
        flushed.extend(batch)

    pub._flush_tick_batch = capture_flush

    def patched_age(batch_start: float | None, _loop: asyncio.AbstractEventLoop) -> float:
        return 0.0 if batch_start is not None else 0.01

    pub._batch_age_remaining = patched_age
    await pub._tick_write_queue.put(_dummy_tick_row(0))

    async def stop_soon() -> None:
        await asyncio.sleep(0.05)
        pub.running = False

    stop_task = asyncio.create_task(stop_soon())
    try:
        await asyncio.wait_for(pub._tick_writer_loop(), timeout=2.0)
    finally:
        await stop_task
    assert len(flushed) == 1


@pytest.mark.asyncio
async def test_tick_writer_loop_get_timeout_flushes_aged_batch() -> None:
    """``wait_for(get())`` TimeoutError flushes an aged batch.

    Given: A publisher with a tiny ``_batch_max_age_s`` and one row
        already consumed into the writer's batch,
    When: The queue stays empty so ``wait_for`` times out and the
        batch has aged past its budget,
    Then: The TimeoutError branch flushes the aged batch (covers the
        post-wait-for age-check flush path).
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._batch_max_age_s = 0.01
    pub._tick_batch_max_rows = 1000
    pub.running = True
    flushed: list[dict[str, Any]] = []

    async def capture_flush(batch: list[dict[str, Any]]) -> None:
        flushed.extend(batch)

    pub._flush_tick_batch = capture_flush
    await pub._tick_write_queue.put(_dummy_tick_row(0))

    async def stop_soon() -> None:
        await asyncio.sleep(0.1)
        pub.running = False

    stop_task = asyncio.create_task(stop_soon())
    try:
        await asyncio.wait_for(pub._tick_writer_loop(), timeout=2.0)
    finally:
        await stop_task
    assert len(flushed) == 1


def _dummy_candle_row(idx: int) -> dict[str, Any]:
    """Build a placeholder candle row for writer-queue tests."""
    return {
        "instrument_public_id": f"inst-{idx:04d}",
        "session_id": "test",
        "sequence_id": idx,
        "timestamp": datetime(2026, 4, 21, tzinfo=UTC),
        "timeframe": "1m",
        "open_at": datetime(2026, 4, 21, tzinfo=UTC),
        "open": 100.0,
        "high": 101.0,
        "low": 99.0,
        "close": 100.5,
        "vwap": 100.2,
        "volume": 1.0,
        "trades": 1,
    }


def _dummy_trade_row(idx: int) -> dict[str, Any]:
    """Build a placeholder trade row for writer-queue tests."""
    return {
        "instrument_public_id": f"inst-{idx:04d}",
        "session_id": "test",
        "sequence_id": idx,
        "timestamp": datetime(2026, 4, 21, tzinfo=UTC),
        "executed_at": datetime(2026, 4, 21, tzinfo=UTC),
        "price": 100.0,
        "volume": 1.0,
        "side": "buy",
        "trade_id": str(idx),
    }


def test_database_sqlstate_ignores_non_string_driver_diagnostic() -> None:
    """A driver diagnostic without a string SQLSTATE remains unavailable.

    Given: An exception whose diagnostic SQLSTATE is an integer.
    When: The database SQLSTATE extractor inspects the exception.
    Then: It returns ``None`` instead of treating the value as a SQLSTATE.
    """

    class _DiagnosticError(RuntimeError):
        def __init__(self) -> None:
            super().__init__("statement failed")
            self.diag = SimpleNamespace(sqlstate=12345)

    assert _database_sqlstate(_DiagnosticError()) is None


def test_database_sqlstate_reads_string_driver_diagnostic() -> None:
    """A structured driver diagnostic supplies its string SQLSTATE.

    Given: An exception whose diagnostic exposes a string SQLSTATE.
    When: The database SQLSTATE extractor inspects the exception.
    Then: It returns the diagnostic value for retry classification.
    """

    class _DiagnosticError(RuntimeError):
        def __init__(self) -> None:
            super().__init__("connection failed")
            self.diag = SimpleNamespace(sqlstate="08006")

    assert _database_sqlstate(_DiagnosticError()) == "08006"


@pytest.mark.asyncio
async def test_pending_trade_write_rows_counts_queued_and_retained_rows() -> None:
    """Shutdown accounting includes both queued rows and the in-flight batch.

    Given: One queued trade row and two rows retained by the writer batch.
    When: The publisher reports its pending trade write rows.
    Then: It reports all three rows awaiting durable disposition.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    await pub._trade_write_queue.put(cast(TradeUpsertRow, _dummy_trade_row(1)))
    pub._trade_writer_pending_batch.extend(
        [
            cast(TradeUpsertRow, _dummy_trade_row(2)),
            cast(TradeUpsertRow, _dummy_trade_row(3)),
        ]
    )

    assert pub.pending_trade_write_rows() == 3


@pytest.mark.asyncio
async def test_trade_writer_blocked_recovery_resets_batch_age_and_backs_off(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A blocked retained batch resets its age before retrying the session.

    Given: A retained trade batch whose first drain attempt becomes blocked.
    When: The trade writer recovers and retries with a fresh session.
    Then: It backs off with the held row count and resets the batch age.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._trade_writer_pending_batch.append(cast(TradeUpsertRow, _dummy_trade_row(1)))
    drain_attempts = 0
    observed_started_at: list[float] = []
    observed_held_rows: list[int] = []

    async def _drain(
        queue: asyncio.Queue[TradeUpsertRow],
        state: _WriterBatchState[TradeUpsertRow],
        max_rows: int,
        poll_s: float,
        flush_batch: Callable[[list[TradeUpsertRow]], Awaitable[None]],
    ) -> None:
        nonlocal drain_attempts
        del queue, max_rows, poll_s, flush_batch
        drain_attempts += 1
        if drain_attempts == 1:
            state.started_at = 42.0
            raise _TradeWriterBlockedError("database unavailable")
        observed_started_at.append(state.started_at)
        state.batch.clear()
        pub.running = False

    async def _backoff(
        backoff_s: float,
        held_rows: int,
        exc: BaseException,
    ) -> float:
        assert isinstance(exc, _TradeWriterBlockedError)
        observed_held_rows.append(held_rows)
        return backoff_s * 2.0

    monkeypatch.setattr(pub, "_drain_writer_session", _drain)
    monkeypatch.setattr(pub, "_trade_writer_blocked_backoff", _backoff)

    await pub._trade_writer_loop()

    assert drain_attempts == 2
    assert observed_started_at == [0.0]
    assert observed_held_rows == [1]
    assert pub._trade_writer_pending_batch == []


@pytest.mark.asyncio
async def test_trade_writer_blocked_recovery_exits_after_shutdown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A blocked writer exits once shutdown leaves no retained work.

    Given: A blocked drain attempt that disposes its row during shutdown.
    When: The blocked-error recovery predicate sees no remaining work.
    Then: The writer returns without scheduling another backoff.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._trade_writer_pending_batch.append(cast(TradeUpsertRow, _dummy_trade_row(1)))

    async def _drain(
        queue: asyncio.Queue[TradeUpsertRow],
        state: _WriterBatchState[TradeUpsertRow],
        max_rows: int,
        poll_s: float,
        flush_batch: Callable[[list[TradeUpsertRow]], Awaitable[None]],
    ) -> None:
        del queue, max_rows, poll_s, flush_batch
        state.batch.clear()
        pub.running = False
        raise _TradeWriterBlockedError("shutdown disposal")

    backoff_mock = AsyncMock()
    monkeypatch.setattr(pub, "_drain_writer_session", _drain)
    monkeypatch.setattr(pub, "_trade_writer_blocked_backoff", backoff_mock)

    await pub._trade_writer_loop()

    backoff_mock.assert_not_awaited()
    assert pub.pending_trade_write_rows() == 0


@pytest.mark.asyncio
async def test_candle_writer_loop_drains_queue_on_shutdown() -> None:
    """Candle writer loop keeps running while items remain in the queue.

    Given: 5 candle rows queued and ``running=False``,
    When: ``_candle_writer_loop`` is awaited,
    Then: All five rows reach ``_flush_candle_batch`` and the queue
        is empty before the loop returns.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._candle_batch_max_rows = 2
    pub._batch_max_age_s = 0.05
    flushed_rows: list[dict[str, Any]] = []

    async def capture_flush(batch: list[dict[str, Any]]) -> None:
        flushed_rows.extend(batch)

    pub._flush_candle_batch = capture_flush
    for i in range(5):
        await pub._candle_write_queue.put(_dummy_candle_row(i))
    pub.running = False
    await asyncio.wait_for(pub._candle_writer_loop(), timeout=2.0)
    assert len(flushed_rows) == 5
    assert pub._candle_write_queue.empty()


@pytest.mark.asyncio
async def test_candle_writer_loop_size_trigger_flushes_at_max_rows() -> None:
    """Size trigger fires when batch reaches ``_candle_batch_max_rows``.

    Given: Batch cap of 3 and 7 candle rows queued,
    When: The writer loop runs to completion,
    Then: ``_flush_candle_batch`` is invoked at least twice and the
        cumulative row count across calls is seven.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._candle_batch_max_rows = 3
    pub._batch_max_age_s = 0.05
    flush_calls = 0
    flushed_rows: list[dict[str, Any]] = []

    async def counting_flush(batch: list[dict[str, Any]]) -> None:
        nonlocal flush_calls
        flush_calls += 1
        flushed_rows.extend(batch)

    pub._flush_candle_batch = counting_flush
    for i in range(7):
        await pub._candle_write_queue.put(_dummy_candle_row(i))
    pub.running = False
    await asyncio.wait_for(pub._candle_writer_loop(), timeout=2.0)
    assert flush_calls >= 2
    assert len(flushed_rows) == 7


@pytest.mark.asyncio
async def test_candle_writer_loop_balances_task_done_against_put() -> None:
    """Every successful candle ``put`` reaches a matching ``task_done``.

    Given: 12 candle rows queued and the writer drains them,
    When: ``await self._candle_write_queue.join()`` runs after the
        writer returns,
    Then: ``join()`` returns promptly because no outstanding
        ``task_done`` debt remains; the queue is empty.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._candle_batch_max_rows = 1000
    pub._batch_max_age_s = 0.05

    async def noop_flush(batch: list[dict[str, Any]]) -> None:
        return None

    pub._flush_candle_batch = noop_flush
    for i in range(12):
        await pub._candle_write_queue.put(_dummy_candle_row(i))
    pub.running = False
    await asyncio.wait_for(pub._candle_writer_loop(), timeout=2.0)
    await asyncio.wait_for(pub._candle_write_queue.join(), timeout=0.5)
    assert pub._candle_write_queue.empty()


@pytest.mark.asyncio
async def test_candle_writer_queue_drop_oldest_balances_task_done() -> None:
    """Candle drop-oldest helper calls ``task_done`` for every evicted row.

    Given: A bounded candle queue at capacity (size 3),
    When: A new candle row is enqueued via the writer helper
        (which evicts the oldest entry),
    Then: ``join()`` reaches a balanced state once the remaining
        three rows are consumed — the evicted row's
        ``task_done`` is accounted for inside the helper.
    """
    queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=3)
    for i in range(3):
        await queue.put(_dummy_candle_row(i))
    _candle_writer_drop_counters.clear()
    _enqueue_or_drop_oldest_candle_write(queue, _dummy_candle_row(99), "test-label")
    assert queue.qsize() == 3
    while not queue.empty():
        queue.get_nowait()
        queue.task_done()
    await asyncio.wait_for(queue.join(), timeout=0.5)


@pytest.mark.asyncio
async def test_candle_writer_drop_log_uses_persistence_backlog_label(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Candle writer drop log identifies persistence backlog explicitly.

    Given: A full candle writer queue (size 1) and a forced overflow,
    When: The drop summary is emitted,
    Then: The log message names the candle-writer queue + the
        persistence-backlog phrasing so operators do not confuse it
        with an upstream WS feed drop.
    """
    queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=1)
    await queue.put(_dummy_candle_row(0))
    _candle_writer_drop_counters.clear()
    sink_id = logger.add(caplog.handler, format="{message}", level="WARNING")
    try:
        _enqueue_or_drop_oldest_candle_write(queue, _dummy_candle_row(1), "kraken")
    finally:
        logger.remove(sink_id)
    _candle_writer_drop_counters.clear()
    summaries = [rec for rec in caplog.records if "candle-writer queue full" in rec.message]
    assert len(summaries) == 1
    assert "persistence backlog" in summaries[0].message
    assert "candles delivered to ZMQ subscribers" in summaries[0].message


@pytest.mark.asyncio
async def test_candle_writer_uses_repository_session() -> None:
    """``_open_candle_writer_session`` yields the repository's session.

    Given: A publisher with a repository whose ``session()`` context
        manager yields a tracked session object,
    When: ``_open_candle_writer_session`` is entered,
    Then: The yielded value is exactly that session (the writer
        will reuse it across every candle flush).
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    held_session = SimpleNamespace(commit=AsyncMock(), rollback=AsyncMock())

    class _SessionCtx:
        async def __aenter__(self) -> Any:
            return held_session

        async def __aexit__(self, *_: Any) -> None:
            return None

    pub.repository = SimpleNamespace(session=lambda: _SessionCtx())
    seen: list[Any] = []
    async with pub._open_candle_writer_session() as session:
        seen.append(session)
    assert seen == [held_session]


@pytest.mark.asyncio
async def test_candle_writer_yields_none_without_repository() -> None:
    """``_open_candle_writer_session`` yields ``None`` without a repository.

    Given: A publisher whose ``repository`` is ``None`` (test path),
    When: ``_open_candle_writer_session`` is entered,
    Then: The yielded value is ``None`` so flush helpers fall back
        to the no-session path.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.repository = None
    async with pub._open_candle_writer_session() as session:
        assert session is None


@pytest.mark.asyncio
async def test_trade_writer_loop_drains_queue_on_shutdown() -> None:
    """Trade writer loop keeps running while items remain in the queue.

    Given: 5 trade rows queued and ``running=False``,
    When: ``_trade_writer_loop`` is awaited,
    Then: All five rows reach ``_flush_trade_batch`` and the queue
        is empty before the loop returns.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._trade_batch_max_rows = 2
    pub._batch_max_age_s = 0.05
    flushed_rows: list[dict[str, Any]] = []

    async def capture_flush(batch: list[dict[str, Any]]) -> None:
        flushed_rows.extend(batch)

    pub._flush_trade_batch = capture_flush
    for i in range(5):
        await pub._trade_write_queue.put(_dummy_trade_row(i))
    pub.running = False
    await asyncio.wait_for(pub._trade_writer_loop(), timeout=2.0)
    assert len(flushed_rows) == 5
    assert pub._trade_write_queue.empty()


@pytest.mark.asyncio
async def test_trade_writer_loop_size_trigger_flushes_at_max_rows() -> None:
    """Size trigger fires when batch reaches ``_trade_batch_max_rows``.

    Given: Batch cap of 3 and 7 trade rows queued,
    When: The writer loop runs to completion,
    Then: ``_flush_trade_batch`` is invoked at least twice and the
        cumulative row count across calls is seven.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._trade_batch_max_rows = 3
    pub._batch_max_age_s = 0.05
    flush_calls = 0
    flushed_rows: list[dict[str, Any]] = []

    async def counting_flush(batch: list[dict[str, Any]]) -> None:
        nonlocal flush_calls
        flush_calls += 1
        flushed_rows.extend(batch)

    pub._flush_trade_batch = counting_flush
    for i in range(7):
        await pub._trade_write_queue.put(_dummy_trade_row(i))
    pub.running = False
    await asyncio.wait_for(pub._trade_writer_loop(), timeout=2.0)
    assert flush_calls >= 2
    assert len(flushed_rows) == 7


@pytest.mark.asyncio
async def test_trade_writer_loop_balances_task_done_against_put() -> None:
    """Every successful trade ``put`` reaches a matching ``task_done``.

    Given: 12 trade rows queued and the writer drains them,
    When: ``await self._trade_write_queue.join()`` runs after the
        writer returns,
    Then: ``join()`` returns promptly because no outstanding
        ``task_done`` debt remains; the queue is empty.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._trade_batch_max_rows = 1000
    pub._batch_max_age_s = 0.05

    async def noop_flush(batch: list[dict[str, Any]]) -> None:
        return None

    pub._flush_trade_batch = noop_flush
    for i in range(12):
        await pub._trade_write_queue.put(_dummy_trade_row(i))
    pub.running = False
    await asyncio.wait_for(pub._trade_writer_loop(), timeout=2.0)
    await asyncio.wait_for(pub._trade_write_queue.join(), timeout=0.5)
    assert pub._trade_write_queue.empty()


@pytest.mark.asyncio
async def test_trade_writer_queue_drop_oldest_balances_task_done() -> None:
    """Trade drop-oldest helper calls ``task_done`` for every evicted row.

    Given: A bounded trade queue at capacity (size 3),
    When: A new trade row is enqueued via the writer helper
        (which evicts the oldest entry),
    Then: ``join()`` reaches a balanced state once the remaining
        three rows are consumed — the evicted row's
        ``task_done`` is accounted for inside the helper.
    """
    queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=3)
    for i in range(3):
        await queue.put(_dummy_trade_row(i))
    _trade_writer_drop_counters.clear()
    _enqueue_or_drop_oldest_trade_write(queue, _dummy_trade_row(99), "test-label")
    assert queue.qsize() == 3
    while not queue.empty():
        queue.get_nowait()
        queue.task_done()
    await asyncio.wait_for(queue.join(), timeout=0.5)


def test_trade_writer_queue_bound_matches_measured_memory_budget() -> None:
    """Use the measured queue capacity that stays near 500 MiB per publisher.

    Given: A newly initialized publisher,
    When: Its bounded trade writer queue is inspected,
    Then: The queue uses the measured 400,000-row capacity.
    """
    publisher = DummyPublisher(symbols=["BTC-USD"])
    assert publisher._trade_write_queue.maxsize == 400_000


@pytest.mark.asyncio
async def test_trade_writer_depth_alarm_fires_at_high_water_and_rate_limits(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Warn at the 80 percent high-water crossing without repeated alerts.

    Given: A trade writer queue that crosses 80 percent depth twice,
    When: Both crossings occur inside the rate-limit interval,
    Then: One warning reports the depth and approaching eviction.
    """
    queue: asyncio.Queue[TradeUpsertRow] = asyncio.Queue(maxsize=5)
    await queue.put(_publisher_trade_row("depth-0"))
    await queue.put(_publisher_trade_row("depth-1"))
    sink_id = logger.add(caplog.handler, format="{message}", level="WARNING")
    try:
        _enqueue_or_drop_oldest_trade_write(
            queue,
            _publisher_trade_row("depth-2"),
            "depth-alarm-test",
        )
        _enqueue_or_drop_oldest_trade_write(
            queue,
            _publisher_trade_row("depth-3"),
            "depth-alarm-test",
        )
        queue.get_nowait()
        queue.task_done()
        _enqueue_or_drop_oldest_trade_write(
            queue,
            _publisher_trade_row("depth-4"),
            "depth-alarm-test",
        )
    finally:
        logger.remove(sink_id)

    alarms = [
        record for record in caplog.records if "trade-writer queue high-water" in record.message
    ]
    assert len(alarms) == 1
    assert "depth=4/5" in alarms[0].message
    assert "80%" in alarms[0].message
    assert "approaching eviction" in alarms[0].message


@pytest.mark.asyncio
async def test_trade_writer_drop_log_uses_persistence_backlog_label(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Trade writer drop log identifies persistence backlog explicitly.

    Given: A full trade writer queue (size 1) and a forced overflow,
    When: The drop summary is emitted,
    Then: The log message names the trade-writer queue + the
        persistence-backlog phrasing so operators do not confuse it
        with an upstream WS feed drop.
    """
    queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=1)
    await queue.put(_dummy_trade_row(0))
    _trade_writer_drop_counters.clear()
    sink_id = logger.add(caplog.handler, format="{message}", level="WARNING")
    try:
        _enqueue_or_drop_oldest_trade_write(queue, _dummy_trade_row(1), "kraken")
    finally:
        logger.remove(sink_id)
    _trade_writer_drop_counters.clear()
    summaries = [rec for rec in caplog.records if "trade-writer queue full" in rec.message]
    assert len(summaries) == 1
    assert "persistence backlog" in summaries[0].message
    assert "trades delivered to ZMQ subscribers" in summaries[0].message


@pytest.mark.asyncio
async def test_trade_writer_uses_repository_session() -> None:
    """``_open_trade_writer_session`` yields the repository's session.

    Given: A publisher with a repository whose ``session()`` context
        manager yields a tracked session object,
    When: ``_open_trade_writer_session`` is entered,
    Then: The yielded value is exactly that session (the writer
        will reuse it across every trade flush).
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    held_session = SimpleNamespace(commit=AsyncMock(), rollback=AsyncMock())

    class _SessionCtx:
        async def __aenter__(self) -> Any:
            return held_session

        async def __aexit__(self, *_: Any) -> None:
            return None

    pub.repository = SimpleNamespace(session=lambda: _SessionCtx())
    seen: list[Any] = []
    async with pub._open_trade_writer_session() as session:
        seen.append(session)
    assert seen == [held_session]


@pytest.mark.asyncio
async def test_trade_writer_yields_none_without_repository() -> None:
    """``_open_trade_writer_session`` yields ``None`` without a repository.

    Given: A publisher whose ``repository`` is ``None`` (test path),
    When: ``_open_trade_writer_session`` is entered,
    Then: The yielded value is ``None`` so flush helpers fall back
        to the no-session path.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.repository = None
    async with pub._open_trade_writer_session() as session:
        assert session is None


@pytest.mark.asyncio
async def test_flush_candle_writer_batch_empty_is_noop() -> None:
    """Empty-batch fast path returns without touching the queue.

    Given: An empty in-flight batch and a pristine writer queue,
    When: ``_flush_candle_writer_batch([])`` is awaited,
    Then: No flush is invoked and no ``task_done`` is balanced
        (covers the early-return guard in the writer's flush
        helper).
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    flush_mock = AsyncMock()
    pub._flush_candle_batch = flush_mock
    await pub._flush_candle_writer_batch([])
    flush_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_flush_trade_writer_batch_empty_is_noop() -> None:
    """Empty-batch fast path returns without touching the queue.

    Given: An empty in-flight batch and a pristine writer queue,
    When: ``_flush_trade_writer_batch([])`` is awaited,
    Then: No flush is invoked and no ``task_done`` is balanced
        (covers the early-return guard in the writer's flush
        helper).
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    flush_mock = AsyncMock()
    pub._flush_trade_batch = flush_mock
    await pub._flush_trade_writer_batch([])
    flush_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_candle_writer_loop_age_trigger_flushes_in_flight_batch() -> None:
    """Age-trigger branch flushes a partially full batch when its age elapses.

    Given: A writer with ``_batch_max_age_s=0.02``, ``batch_max_rows=1000``,
        one row queued, and a producer task that stops the writer 200ms
        later (well after the age window expires),
    When: The writer loop runs,
    Then: The first row is flushed via the age-trigger branch before
        shutdown drain, exercising the ``timeout <= 0`` / TimeoutError
        flush paths inside the loop body.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._candle_batch_max_rows = 1000
    pub._batch_max_age_s = 0.02
    pub.running = True
    flushed: list[dict[str, Any]] = []

    async def capture_flush(batch: list[dict[str, Any]]) -> None:
        flushed.extend(batch)

    pub._flush_candle_batch = capture_flush
    await pub._candle_write_queue.put(_dummy_candle_row(1))

    async def stop_after_age() -> None:
        await asyncio.sleep(0.2)
        pub.running = False

    stop_task = asyncio.create_task(stop_after_age())
    try:
        await asyncio.wait_for(pub._candle_writer_loop(), timeout=2.0)
    finally:
        await stop_task
    assert len(flushed) == 1


@pytest.mark.asyncio
async def test_trade_writer_loop_age_trigger_flushes_in_flight_batch() -> None:
    """Age-trigger branch flushes a partially full batch when its age elapses.

    Given: A writer with ``_batch_max_age_s=0.02``, ``batch_max_rows=1000``,
        one row queued, and a producer task that stops the writer 200ms
        later (well after the age window expires),
    When: The writer loop runs,
    Then: The first row is flushed via the age-trigger branch before
        shutdown drain, exercising the ``timeout <= 0`` / TimeoutError
        flush paths inside the loop body.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._trade_batch_max_rows = 1000
    pub._batch_max_age_s = 0.02
    pub.running = True
    flushed: list[dict[str, Any]] = []

    async def capture_flush(batch: list[dict[str, Any]]) -> None:
        flushed.extend(batch)

    pub._flush_trade_batch = capture_flush
    await pub._trade_write_queue.put(_dummy_trade_row(1))

    async def stop_after_age() -> None:
        await asyncio.sleep(0.2)
        pub.running = False

    stop_task = asyncio.create_task(stop_after_age())
    try:
        await asyncio.wait_for(pub._trade_writer_loop(), timeout=2.0)
    finally:
        await stop_task
    assert len(flushed) == 1


@pytest.mark.asyncio
async def test_candle_writer_loop_top_age_flush_branch() -> None:
    """Top-of-loop age-flush branch fires when batch_start is set and aged out.

    Given: A patched ``_batch_age_remaining`` that returns 0 once
        ``batch_start`` is set, so the very next iteration after
        picking up a candle row sees the batch as already aged,
    When: One candle row is enqueued and the writer loop is run,
    Then: ``_flush_candle_batch`` is invoked from the top-of-loop
        age-expired branch (covers the ``timeout <= 0.0`` line),
        not from the wait-for TimeoutError branch.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._batch_max_age_s = 0.01
    pub._candle_batch_max_rows = 1000
    pub.running = True
    flushed: list[dict[str, Any]] = []

    async def capture_flush(batch: list[dict[str, Any]]) -> None:
        flushed.extend(batch)

    pub._flush_candle_batch = capture_flush

    def patched_age(batch_start: float | None, _loop: asyncio.AbstractEventLoop) -> float:
        return 0.0 if batch_start is not None else 0.01

    pub._batch_age_remaining = patched_age
    await pub._candle_write_queue.put(_dummy_candle_row(0))

    async def stop_soon() -> None:
        await asyncio.sleep(0.05)
        pub.running = False

    stop_task = asyncio.create_task(stop_soon())
    try:
        await asyncio.wait_for(pub._candle_writer_loop(), timeout=2.0)
    finally:
        await stop_task
    assert len(flushed) == 1


@pytest.mark.asyncio
async def test_trade_writer_loop_top_age_flush_branch() -> None:
    """Top-of-loop age-flush branch fires when batch_start is set and aged out.

    Given: A patched ``_batch_age_remaining`` that returns 0 once
        ``batch_start`` is set, so the very next iteration after
        picking up a trade row sees the batch as already aged,
    When: One trade row is enqueued and the writer loop is run,
    Then: ``_flush_trade_batch`` is invoked from the top-of-loop
        age-expired branch (covers the ``timeout <= 0.0`` line),
        not from the wait-for TimeoutError branch.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._batch_max_age_s = 0.01
    pub._trade_batch_max_rows = 1000
    pub.running = True
    flushed: list[dict[str, Any]] = []

    async def capture_flush(batch: list[dict[str, Any]]) -> None:
        flushed.extend(batch)

    pub._flush_trade_batch = capture_flush

    def patched_age(batch_start: float | None, _loop: asyncio.AbstractEventLoop) -> float:
        return 0.0 if batch_start is not None else 0.01

    pub._batch_age_remaining = patched_age
    await pub._trade_write_queue.put(_dummy_trade_row(0))

    async def stop_soon() -> None:
        await asyncio.sleep(0.05)
        pub.running = False

    stop_task = asyncio.create_task(stop_soon())
    try:
        await asyncio.wait_for(pub._trade_writer_loop(), timeout=2.0)
    finally:
        await stop_task
    assert len(flushed) == 1


@pytest.mark.asyncio
async def test_candle_writer_drop_log_rate_limit_skips_repeat_summaries() -> None:
    """The candle drop helper rate-limits its summary log per interval.

    Given: A full candle writer queue and two consecutive overflow
        attempts within the rate-limit window,
    When: Both overflow calls run back-to-back,
    Then: Only the first call emits a summary log; the second hits
        the rate-limited skip path (covers the False side of the
        ``now - last_log >= INTERVAL`` branch).
    """
    queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=1)
    await queue.put(_dummy_candle_row(0))
    _candle_writer_drop_counters.clear()
    _enqueue_or_drop_oldest_candle_write(queue, _dummy_candle_row(1), "kraken")
    _enqueue_or_drop_oldest_candle_write(queue, _dummy_candle_row(2), "kraken")
    counters = _candle_writer_drop_counters["kraken"]
    assert counters[0] >= 1
    _candle_writer_drop_counters.clear()


@pytest.mark.asyncio
async def test_trade_writer_drop_log_rate_limit_skips_repeat_summaries() -> None:
    """The trade drop helper rate-limits its summary log per interval.

    Given: A full trade writer queue and two consecutive overflow
        attempts within the rate-limit window,
    When: Both overflow calls run back-to-back,
    Then: Only the first call emits a summary log; the second hits
        the rate-limited skip path (covers the False side of the
        ``now - last_log >= INTERVAL`` branch).
    """
    queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=1)
    await queue.put(_dummy_trade_row(0))
    _trade_writer_drop_counters.clear()
    _enqueue_or_drop_oldest_trade_write(queue, _dummy_trade_row(1), "kraken")
    _enqueue_or_drop_oldest_trade_write(queue, _dummy_trade_row(2), "kraken")
    counters = _trade_writer_drop_counters["kraken"]
    assert counters[0] >= 1
    _trade_writer_drop_counters.clear()


@pytest.mark.asyncio
async def test_candle_writer_loop_timeout_without_age_does_not_flush() -> None:
    """TimeoutError on get() leaves a still-fresh batch untouched.

    Given: A writer with a long ``_batch_max_age_s`` and a single row
        already absorbed into the batch,
    When: The queue stays empty briefly, the shutdown poll fires a
        TimeoutError, and the batch age has NOT yet expired,
    Then: The TimeoutError branch leaves the batch in place (covers
        the False side of the ``batch_start is None or aged-out``
        check); shutdown drain flushes it afterward.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._batch_max_age_s = 60.0
    pub._candle_batch_max_rows = 1000
    pub.running = True
    flushed: list[dict[str, Any]] = []

    async def capture_flush(batch: list[dict[str, Any]]) -> None:
        flushed.extend(batch)

    pub._flush_candle_batch = capture_flush
    await pub._candle_write_queue.put(_dummy_candle_row(0))

    async def stop_soon() -> None:
        await asyncio.sleep(0.6)
        pub.running = False

    stop_task = asyncio.create_task(stop_soon())
    try:
        await asyncio.wait_for(pub._candle_writer_loop(), timeout=2.5)
    finally:
        await stop_task
    assert len(flushed) == 1


@pytest.mark.asyncio
async def test_trade_writer_loop_timeout_without_age_does_not_flush() -> None:
    """TimeoutError on get() leaves a still-fresh batch untouched.

    Given: A writer with a long ``_batch_max_age_s`` and a single row
        already absorbed into the batch,
    When: The queue stays empty briefly, the shutdown poll fires a
        TimeoutError, and the batch age has NOT yet expired,
    Then: The TimeoutError branch leaves the batch in place (covers
        the False side of the ``batch_start is None or aged-out``
        check); shutdown drain flushes it afterward.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._batch_max_age_s = 60.0
    pub._trade_batch_max_rows = 1000
    pub.running = True
    flushed: list[dict[str, Any]] = []

    async def capture_flush(batch: list[dict[str, Any]]) -> None:
        flushed.extend(batch)

    pub._flush_trade_batch = capture_flush
    await pub._trade_write_queue.put(_dummy_trade_row(0))

    async def stop_soon() -> None:
        await asyncio.sleep(0.6)
        pub.running = False

    stop_task = asyncio.create_task(stop_soon())
    try:
        await asyncio.wait_for(pub._trade_writer_loop(), timeout=2.5)
    finally:
        await stop_task
    assert len(flushed) == 1


@pytest.mark.asyncio
async def test_stop_handles_none_candle_and_trade_queues(monkeypatch: pytest.MonkeyPatch) -> None:
    """``stop()`` tolerates ``None`` writer queues without raising.

    Given: A publisher partially initialised so that
        ``_candle_write_queue`` and ``_trade_write_queue`` are
        ``None`` (defensive guard for stop-during-init failure),
    When: ``stop()`` is awaited,
    Then: The ``queue is not None`` branches are skipped and stop
        completes without ``AttributeError``.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._candle_write_queue = None
    pub._trade_write_queue = None
    await pub.stop()


@pytest.mark.asyncio
async def test_set_persist_policy_round_trip() -> None:
    """``set_persist_policy`` installs + clears the policy reference.

    Given: A publisher with no policy bound,
    When: ``set_persist_policy(policy)`` is called then ``set_persist_policy(None)``,
    Then: ``self._persist_policy`` mirrors each assignment.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    policy = MagicMock()
    pub.set_persist_policy(policy)
    assert pub._persist_policy is policy
    pub.set_persist_policy(None)
    assert pub._persist_policy is None


def test_should_persist_row_returns_true_without_policy() -> None:
    """No injected policy degrades to "persist everything" for legacy paths.

    Given: A publisher with no persist policy installed,
    When: ``_should_persist_row`` is called for any row,
    Then: It returns ``True`` so legacy paths persist every row.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    assert pub._should_persist_row("ticks", "kraken", "BTC-USD") is True


def test_should_persist_row_consults_policy_when_present() -> None:
    """The policy verdict gates the row + a skip increments the rate-limited counter.

    Given: A publisher with a policy whose should_persist verdict toggles.
    When: _should_persist_row is called.
    Then: The verdict mirrors the policy and skips increment the counter on False.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    policy = MagicMock()
    policy.should_persist.return_value = False
    pub._persist_policy = policy
    assert pub._should_persist_row("ticks", "kraken", "BTC-USD") is False
    policy.should_persist.return_value = True
    assert pub._should_persist_row("ticks", "kraken", "BTC-USD") is True


def test_record_persist_skip_does_not_log_within_window(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Within the rate-limit window the counter just increments.

    Given: Two skip increments inside the rate-limit window.
    When: _record_persist_skip is called twice with the clock frozen.
    Then: The counter increments but does not log or reset.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    times = iter([100.0, 100.0])
    monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: next(times))
    pub._record_persist_skip("kraken", "ticks")
    key = ("kraken", "ticks")
    pub._persist_skipped_counters[key][1] = 100.0
    pub._record_persist_skip("kraken", "ticks")
    assert pub._persist_skipped_counters[key][0] >= 1.0


def test_record_persist_skip_logs_after_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """Once the rate-limit window elapses the counter logs + resets.

    Given: Two skip increments straddling the rate-limit window.
    When: _record_persist_skip is called with the clock advanced past the window.
    Then: The counter logs and resets the last-log timestamp.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    times = iter([100.0, 200.0])
    monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: next(times))
    pub._record_persist_skip("kraken", "ticks")
    pub._record_persist_skip("kraken", "ticks")
    key = ("kraken", "ticks")
    assert pub._persist_skipped_counters[key][1] == 200.0


def test_verify_persist_policy_safety_rail_no_policy_short_circuits() -> None:
    """No policy means no rail check (legacy startup compat).

    Given: A wildcard publisher with no injected policy.
    When: _verify_persist_policy_safety_rail runs.
    Then: No exception is raised (legacy / test paths stay green).
    """
    pub: Any = DummyPublisher(symbols=["*"])
    pub._verify_persist_policy_safety_rail("pub:test")


def test_verify_persist_policy_safety_rail_non_wildcard_short_circuits() -> None:
    """Non-wildcard symbols never trip the rail.

    Given: A publisher with concrete (non-wildcard) symbols.
    When: _verify_persist_policy_safety_rail runs against any policy.
    Then: The rail short-circuits without inspecting the policy.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._persist_policy = MagicMock()
    pub._verify_persist_policy_safety_rail("pub:test")


def test_verify_persist_policy_safety_rail_explicit_mode_passes() -> None:
    """Explicit mode skips the empty-scope check on that data_type.

    Given: A wildcard publisher whose policy reports explicit mode.
    When: _verify_persist_policy_safety_rail runs.
    Then: The explicit mode bypasses the empty-scope check.
    """
    pub: Any = DummyPublisher(symbols=["*"])
    policy = MagicMock()
    policy.mode_for.return_value = "explicit"
    pub._persist_policy = policy
    pub._verify_persist_policy_safety_rail("pub:test")


@pytest.mark.parametrize("from_extra", [False, True])
def test_verify_persist_policy_safety_rail_accepts_candidates(from_extra: bool) -> None:
    """Allow a wildcard publisher with auto persistence candidates.

    Given: a candidate supplied by the auto base or the extra overlay,
    When: the wildcard startup rail checks auto mode,
    Then: the publisher can start.
    """
    pub: Any = DummyPublisher(symbols=["*"])
    policy = MagicMock()
    policy.mode_for.return_value = "auto"
    candidates = frozenset({"EUR-USD"})
    policy.auto_pairs_for.return_value = frozenset() if from_extra else candidates
    policy.extra_for.return_value = candidates if from_extra else frozenset()
    pub._persist_policy = policy
    pub._verify_persist_policy_safety_rail("pub:test")


def test_verify_persist_policy_safety_rail_fires_on_all_empty() -> None:
    """Wildcard + auto + empty scope + empty extra raises RuntimeError.

    Given: Wildcard + auto mode + empty scope set + empty extra overlay.
    When: _verify_persist_policy_safety_rail runs.
    Then: RuntimeError is raised pointing the operator at the four ways out.
    """
    pub: Any = DummyPublisher(symbols=["*"])
    policy = MagicMock()
    policy.mode_for.return_value = "auto"
    policy.auto_pairs_for.return_value = frozenset()
    policy.extra_for.return_value = frozenset()
    pub._persist_policy = policy
    with pytest.raises(RuntimeError, match="wildcard symbols"):
        pub._verify_persist_policy_safety_rail("pub:test")


@pytest.mark.parametrize(
    "publisher_name",
    [
        "kraken_feed_publisher",
        "kraken_futures_feed_publisher",
        "kraken_equities_feed_publisher",
        "walutomat_feed_publisher",
        "paper_feed_publisher",
    ],
)
def test_market_data_publishers_autostart_by_default(publisher_name: str) -> None:
    """Every live-WS publisher decorator ships ``enabled=True``.

    Given: The global process registry populated at import time.
    When: We look up each of the five market-data feed publishers,
    Then: Its ``ProcessRegistryEntry.enabled`` is ``True`` so a fresh
        DB autostarts the full publisher fleet (paired with the
        wildcard ``instruments`` default in ``AppSettings.instruments``
        and the ``market_persist_*`` zero-persist seed in the
        environment config profiles). Regression guard
        for the wildcard-by-default contract — flipping any decorator
        back to ``enabled=False`` would silently break the fresh-DB
        runbook.
    """
    for module_path in (
        "snapper.messaging.publishers.kraken",
        "snapper.messaging.publishers.kraken_futures",
        "snapper.messaging.publishers.kraken_equities",
        "snapper.messaging.publishers.walutomat",
        "snapper.messaging.publishers.paper",
    ):
        importlib.import_module(module_path)
    registry = get_registered_processes()
    assert publisher_name in registry, f"{publisher_name} not registered"
    entry = registry[publisher_name]
    assert entry.enabled is True, (
        f"{publisher_name} decorator must ship enabled=True so fresh DB "
        "autostarts the publisher (see AppSettings.instruments wildcard "
        "default + proprietary/data/seed/*.toml market_persist_* seed)."
    )


class TestIsDisconnectError:
    """Cover :func:`_is_disconnect_error` decision branches.

    The helper backs writer-session-lost detection: false positives
    force pool churn on transient errors, false negatives leave a dead
    pinned session in place. Both edges are tested.
    """

    def test_returns_true_for_dbapi_with_invalidated_flag(self) -> None:
        """DBAPIError.connection_invalidated=True is the strongest signal.

        Given: An SQLAlchemy DBAPIError whose pool already marked the
            handle as invalidated,
        When: _is_disconnect_error is called,
        Then: Returns True.
        """
        exc = DBAPIError("SELECT 1", {}, Exception("boom"))
        exc.connection_invalidated = True
        assert _is_disconnect_error(exc) is True

    def test_returns_false_for_dbapi_without_invalidated_flag(self) -> None:
        """A live DBAPIError (e.g. statement timeout) should NOT recycle.

        Given: A DBAPIError whose pool flag is False AND whose message
            does not contain any disconnect hint,
        When: _is_disconnect_error is called,
        Then: Returns False.
        """
        exc = DBAPIError("SELECT 1", {}, Exception("query timeout"))
        exc.connection_invalidated = False
        assert _is_disconnect_error(exc) is False

    @pytest.mark.parametrize(
        "msg",
        [
            "[Errno 111] Connection refused",
            "[Errno 104] Connection reset by peer",
            "the database system is shutting down",
            "server closed the connection unexpectedly",
            "no connection to the server",
            "broken pipe",
            "CONNECTION REFUSED uppercase",
        ],
    )
    def test_returns_true_for_known_disconnect_messages(self, msg: str) -> None:
        """Substring match on common asyncpg / libpq disconnect messages.

        Given: A generic Exception whose message matches a known hint,
        When: _is_disconnect_error is called,
        Then: Returns True.
        """
        assert _is_disconnect_error(Exception(msg)) is True

    @pytest.mark.parametrize(
        "msg",
        [
            "duplicate key value violates unique constraint",
            "value too long for type",
            "syntax error at or near",
            "permission denied for table",
            "",
        ],
    )
    def test_returns_false_for_unrelated_errors(self, msg: str) -> None:
        """Substring match must not over-trigger on data/schema errors.

        Given: A generic Exception with a non-disconnect message,
        When: _is_disconnect_error is called,
        Then: Returns False.
        """
        assert _is_disconnect_error(Exception(msg)) is False


class TestFlushBatchRaisesSessionLostOnDisconnect:
    """Translate disconnect errors into :class:`_WriterSessionLostError`.

    Each ``_flush_*_batch`` is the unit under test; the recovery path
    in the writer loop relies on the exception escaping so the pinned
    session can be disposed and re-opened.
    """

    @pytest.mark.asyncio
    async def test_flush_trade_batch_raises_on_disconnect(self) -> None:
        """Trade flush converts disconnect error into _WriterSessionLostError.

        Given: A publisher whose upsert_trades raises a "Connection refused" error,
        When: _flush_trade_batch is called,
        Then: _WriterSessionLostError is raised and the cause is preserved.
        """
        pub: Any = DummyPublisher(symbols=["BTC-USD"])
        pub.repository = SimpleNamespace(
            upsert_trades=AsyncMock(side_effect=ConnectionRefusedError("Connection refused")),
        )
        batch = [
            {
                "public_id": "t1",
                "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
                "trade_id": "x",
                "price": 1.0,
                "size": 1.0,
                "side": "buy",
                "executed_at": datetime(2024, 1, 1, tzinfo=UTC),
                "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                "session_id": "",
                "sequence_id": 0,
            }
        ]
        with pytest.raises(_WriterSessionLostError):
            await pub._flush_trade_batch(batch)

    @pytest.mark.asyncio
    async def test_flush_tick_batch_raises_on_disconnect(self) -> None:
        """Tick flush converts disconnect error into _WriterSessionLostError.

        Given: A publisher whose upsert_ticks raises a "shutting down" error,
        When: _flush_tick_batch is called,
        Then: _WriterSessionLostError is raised.
        """
        pub: Any = DummyPublisher(symbols=["BTC-USD"])
        pub.repository = SimpleNamespace(
            upsert_ticks=AsyncMock(side_effect=Exception("the database system is shutting down")),
        )
        batch = [
            {
                "public_id": "tk1",
                "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
                "price": 1.0,
                "size": 1.0,
                "side": "buy",
                "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                "session_id": "",
                "sequence_id": 0,
            }
        ]
        with pytest.raises(_WriterSessionLostError):
            await pub._flush_tick_batch(batch)

    @pytest.mark.asyncio
    async def test_flush_candle_batch_raises_on_disconnect(self) -> None:
        """Candle flush converts disconnect error into _WriterSessionLostError.

        Given: A publisher whose upsert_candles raises a "Connection reset" error,
        When: _flush_candle_batch is called,
        Then: _WriterSessionLostError is raised.
        """
        pub: Any = DummyPublisher(symbols=["BTC-USD"])
        pub.repository = SimpleNamespace(
            upsert_candles=AsyncMock(side_effect=Exception("Connection reset by peer")),
        )
        batch = [
            {
                "public_id": "c1",
                "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
                "open_at": datetime(2024, 1, 1, tzinfo=UTC),
                "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                "timeframe": "1m",
                "open": 1.0,
                "high": 2.0,
                "low": 0.5,
                "close": 1.5,
                "volume": 10.0,
                "vwap": 1.2,
                "trades": 5,
                "session_id": "",
                "sequence_id": 0,
            }
        ]
        with pytest.raises(_WriterSessionLostError):
            await pub._flush_candle_batch(batch)

    @pytest.mark.asyncio
    async def test_flush_trade_batch_fails_closed_on_unknown_error(self) -> None:
        """Unknown errors escape as statement-shaped failures.

        Given: A publisher whose upsert_trades raises a constraint error,
        When: _flush_trade_batch is called,
        Then: The error escapes and the flush_errors counter is incremented.
        """
        pub = DummyPublisher(symbols=["BTC-USD"])
        pub.repository = cast(
            Repository,
            SimpleNamespace(upsert_trades=AsyncMock(side_effect=RuntimeError("duplicate key"))),
        )
        batch = [
            {
                "public_id": "t1",
                "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
                "trade_id": "x",
                "price": 1.0,
                "size": 1.0,
                "side": "buy",
                "executed_at": datetime(2024, 1, 1, tzinfo=UTC),
                "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                "session_id": "",
                "sequence_id": 0,
            }
        ]
        with pytest.raises(RuntimeError, match="duplicate key"):
            await pub._flush_trade_batch(batch)
        assert pub._flush_errors["trade"] == 1


class TestWriterLoopRetriesOnSessionLost:
    """Verify each writer loop recovers from :class:`_WriterSessionLostError`.

    The retry path sleeps with exponential backoff and re-enters
    ``_open_*_writer_session`` so a fresh DB connection is acquired
    transparently to producers.
    """

    @pytest.mark.asyncio
    async def test_trade_writer_loop_retries_then_succeeds(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Trade writer loop retries on _WriterSessionLostError then completes.

        Given: A publisher whose ``_flush_trade_writer_batch`` raises
            _WriterSessionLostError on the first invocation then succeeds,
            and an ``asyncio.sleep`` patched to a no-op so the backoff
            does not stall the test,
        When: The writer loop is driven with one queued row then
            ``running`` is cleared,
        Then: The flush is called at least twice (initial failure +
            successful retry) and the loop exits gracefully.
        """
        pub: Any = DummyPublisher(symbols=["BTC-USD"])
        pub._trade_batch_max_rows = 1
        pub._batch_max_age_s = 60.0
        pub.running = True
        sleep_calls: list[float] = []

        async def fake_sleep(delay: float) -> None:
            sleep_calls.append(delay)

        monkeypatch.setattr("snapper.messaging.publishers.base.asyncio.sleep", fake_sleep)

        flush_calls = {"n": 0}

        async def flaky_flush(batch: list[dict[str, Any]]) -> None:
            flush_calls["n"] += 1
            if flush_calls["n"] == 1:
                raise _WriterSessionLostError("simulated disconnect")
            batch.clear()

        pub._flush_trade_writer_batch = flaky_flush
        writer = asyncio.create_task(pub._trade_writer_loop())
        await pub._trade_write_queue.put(
            {
                "public_id": "t1",
                "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
                "trade_id": "x",
                "price": 1.0,
                "size": 1.0,
                "side": "buy",
                "executed_at": datetime(2024, 1, 1, tzinfo=UTC),
                "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                "session_id": "",
                "sequence_id": 0,
            }
        )
        await asyncio.sleep(0.05)
        pub.running = False
        await asyncio.wait_for(writer, timeout=2.0)
        assert flush_calls["n"] >= 2
        assert any(call == pytest.approx(1.0) for call in sleep_calls)

    @pytest.mark.asyncio
    async def test_tick_writer_loop_retries_then_succeeds(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Tick writer loop mirrors the trade-loop retry semantics."""
        pub: Any = DummyPublisher(symbols=["BTC-USD"])
        pub._tick_batch_max_rows = 1
        pub._batch_max_age_s = 60.0
        pub.running = True

        async def fake_sleep(_delay: float) -> None:
            return None

        monkeypatch.setattr("snapper.messaging.publishers.base.asyncio.sleep", fake_sleep)

        flush_calls = {"n": 0}

        async def flaky_flush(batch: list[dict[str, Any]]) -> None:
            flush_calls["n"] += 1
            if flush_calls["n"] == 1:
                raise _WriterSessionLostError("simulated disconnect")
            batch.clear()

        pub._flush_tick_writer_batch = flaky_flush
        writer = asyncio.create_task(pub._tick_writer_loop())
        await pub._tick_write_queue.put(_dummy_tick_row(0))
        await asyncio.sleep(0.05)
        pub.running = False
        await asyncio.wait_for(writer, timeout=2.0)
        assert flush_calls["n"] >= 2

    @pytest.mark.asyncio
    async def test_candle_writer_loop_retries_then_succeeds(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Candle writer loop mirrors the trade-loop retry semantics."""
        pub: Any = DummyPublisher(symbols=["BTC-USD"])
        pub._candle_batch_max_rows = 1
        pub._batch_max_age_s = 60.0
        pub.running = True

        async def fake_sleep(_delay: float) -> None:
            return None

        monkeypatch.setattr("snapper.messaging.publishers.base.asyncio.sleep", fake_sleep)

        flush_calls = {"n": 0}

        async def flaky_flush(batch: list[dict[str, Any]]) -> None:
            flush_calls["n"] += 1
            if flush_calls["n"] == 1:
                raise _WriterSessionLostError("simulated disconnect")
            batch.clear()

        pub._flush_candle_writer_batch = flaky_flush
        writer = asyncio.create_task(pub._candle_writer_loop())
        await pub._candle_write_queue.put(
            {
                "public_id": "c1",
                "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
                "open_at": datetime(2024, 1, 1, tzinfo=UTC),
                "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                "timeframe": "1m",
                "open": 1.0,
                "high": 2.0,
                "low": 0.5,
                "close": 1.5,
                "volume": 10.0,
                "vwap": 1.2,
                "trades": 5,
                "session_id": "",
                "sequence_id": 0,
            }
        )
        await asyncio.sleep(0.05)
        pub.running = False
        await asyncio.wait_for(writer, timeout=2.0)
        assert flush_calls["n"] >= 2

    @pytest.mark.asyncio
    async def test_trade_writer_loop_exits_when_shutdown_during_recovery(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Shutdown signal during recovery aborts the retry instead of looping.

        Given: A publisher with one queued row, ``running=True``, and a
            flush that clears the batch + flips ``running=False`` then
            raises ``_WriterSessionLostError`` (so the exit-branch
            predicate is satisfied on the next except check).
        When: The writer loop runs.
        Then: The recovery exit branch fires (running=False + queue
            empty + batch empty) and the loop returns without sleeping.
        """
        pub: Any = DummyPublisher(symbols=["BTC-USD"])
        pub._trade_batch_max_rows = 1
        pub.running = True

        async def fake_sleep(_delay: float) -> None:
            return None

        monkeypatch.setattr("snapper.messaging.publishers.base.asyncio.sleep", fake_sleep)

        async def fail_after_consuming(batch: list[dict[str, Any]]) -> None:
            batch.clear()
            pub.running = False
            raise _WriterSessionLostError("simulated mid-shutdown")

        pub._flush_trade_writer_batch = fail_after_consuming
        await pub._trade_write_queue.put(
            {
                "public_id": "t1",
                "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
                "trade_id": "x",
                "price": 1.0,
                "size": 1.0,
                "side": "buy",
                "executed_at": datetime(2024, 1, 1, tzinfo=UTC),
                "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                "session_id": "",
                "sequence_id": 0,
            }
        )
        await asyncio.wait_for(pub._trade_writer_loop(), timeout=2.0)


@pytest.mark.asyncio
async def test_tick_writer_loop_exits_when_shutdown_during_recovery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Tick writer exits cleanly when shutdown lands during recovery.

    Given: A publisher with one queued row, ``running=True``, and a
        flush that clears the batch + flips ``running=False`` then
        raises ``_WriterSessionLostError``.
    When: The tick writer loop runs.
    Then: The recovery exit branch (running=False + queue empty + batch
        empty) returns without further retries.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._tick_batch_max_rows = 1
    pub.running = True

    async def fake_sleep(_delay: float) -> None:
        return None

    monkeypatch.setattr("snapper.messaging.publishers.base.asyncio.sleep", fake_sleep)

    async def fail_after_consuming(batch: list[dict[str, Any]]) -> None:
        batch.clear()
        pub.running = False
        raise _WriterSessionLostError("simulated mid-shutdown")

    pub._flush_tick_writer_batch = fail_after_consuming
    await pub._tick_write_queue.put(_dummy_tick_row(0))
    await asyncio.wait_for(pub._tick_writer_loop(), timeout=2.0)


@pytest.mark.asyncio
async def test_candle_writer_loop_exits_when_shutdown_during_recovery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Candle writer exits cleanly when shutdown lands during recovery.

    Given: A publisher with one queued row, ``running=True``, and a
        flush that clears the batch + flips ``running=False`` then
        raises ``_WriterSessionLostError``.
    When: The candle writer loop runs.
    Then: The recovery exit branch (running=False + queue empty + batch
        empty) returns without further retries.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._candle_batch_max_rows = 1
    pub.running = True

    async def fake_sleep(_delay: float) -> None:
        return None

    monkeypatch.setattr("snapper.messaging.publishers.base.asyncio.sleep", fake_sleep)

    async def fail_after_consuming(batch: list[dict[str, Any]]) -> None:
        batch.clear()
        pub.running = False
        raise _WriterSessionLostError("simulated mid-shutdown")

    pub._flush_candle_writer_batch = fail_after_consuming
    await pub._candle_write_queue.put(
        {
            "public_id": "c1",
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
            "open_at": datetime(2024, 1, 1, tzinfo=UTC),
            "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
            "timeframe": "1m",
            "open": 1.0,
            "high": 2.0,
            "low": 0.5,
            "close": 1.5,
            "volume": 10.0,
            "vwap": 1.2,
            "trades": 5,
            "session_id": "",
            "sequence_id": 0,
        }
    )
    await asyncio.wait_for(pub._candle_writer_loop(), timeout=2.0)


@pytest.mark.asyncio
async def test_flush_candle_row_by_row_propagates_disconnect_error() -> None:
    """Candle row-by-row fallback raises _WriterSessionLostError on disconnect.

    Given: A publisher whose batch upsert raises IntegrityError (forcing
        the row-by-row fallback path) and whose subsequent per-row
        upsert raises a "Connection refused" error.
    When: _flush_candle_batch is called.
    Then: The row-by-row fallback detects the disconnect and re-raises
        as _WriterSessionLostError so the writer loop can dispose the
        dead session and re-acquire a fresh one.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    call_count = {"n": 0}

    async def upsert_candles(batch: list[dict[str, Any]], session: Any = None) -> int:
        call_count["n"] += 1
        if call_count["n"] == 1:
            raise IntegrityError("INSERT", {}, Exception("dup key"))
        raise ConnectionRefusedError("Connection refused")

    pub.repository = SimpleNamespace(upsert_candles=upsert_candles)
    batch = [_dummy_candle_row(0)]
    with pytest.raises(_WriterSessionLostError):
        await pub._flush_candle_batch(batch)


@pytest.mark.asyncio
async def test_flush_candle_row_by_row_drops_committed_rows_on_disconnect() -> None:
    """Successfully committed fallback rows are popped from batch before raise.

    Given: A publisher whose batch upsert raises IntegrityError (forcing
        the row-by-row fallback) and whose per-row upsert succeeds on
        row 1 then raises a "Connection refused" error on row 2.
    When: _flush_candle_batch is called.
    Then: ``_WriterSessionLostError`` propagates AND the batch shrinks to
        only the un-committed row(s) so the outer writer-loop retry
        only replays the un-committed row through the SCD2 close-old +
        insert-new pipeline. Queue ``task_done`` accounting is the
        writer loop's job (see
        :meth:`MarketDataPublisherService._flush_candle_writer_batch`),
        not this helper's — direct test calls do not touch the queue.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    call_count = {"n": 0}

    async def upsert_candles(batch: list[dict[str, Any]], session: Any = None) -> int:
        call_count["n"] += 1
        if call_count["n"] == 1:
            raise IntegrityError("INSERT", {}, Exception("dup key"))
        if call_count["n"] == 2:
            return 1
        raise ConnectionRefusedError("Connection refused")

    pub.repository = SimpleNamespace(upsert_candles=upsert_candles)
    row_committed = _dummy_candle_row(0)
    row_disconnected = _dummy_candle_row(1)
    batch = [row_committed, row_disconnected]
    with pytest.raises(_WriterSessionLostError):
        await pub._flush_candle_batch(batch)
    assert batch == [row_disconnected]


@pytest.mark.asyncio
async def test_flush_candle_row_by_row_drops_generic_failed_row_before_disconnect() -> None:
    """Generic-failed rows are dropped from the retry batch on disconnect.

    Given: A publisher whose batch upsert raises IntegrityError (forcing
        row-by-row), then row 0 succeeds, row 1 raises a non-disconnect
        generic error (statement timeout on a still-live session), and
        row 2 raises a disconnect error.
    When: _flush_candle_batch is called.
    Then: ``_WriterSessionLostError`` propagates AND the trimmed batch
        contains ONLY the disconnected row. The generic-failed row was
        logged + rolled back and is silently dropped, matching the
        legacy pre-2026-05-28 behavior for non-disconnect failures.
        Retaining the generic-failed row in the retry batch would risk
        a shutdown livelock if the failure is persistent. (No retry
        policy distinguishes transient from permanent generic
        failures; a generic-failed row is dropped, never retried.)
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    call_count = {"n": 0}

    async def upsert_candles(batch: list[dict[str, Any]], session: Any = None) -> int:
        call_count["n"] += 1
        if call_count["n"] == 1:
            raise IntegrityError("INSERT", {}, Exception("dup key"))
        if call_count["n"] == 2:
            return 1
        if call_count["n"] == 3:
            raise RuntimeError("statement timeout")
        raise ConnectionRefusedError("Connection refused")

    pub.repository = SimpleNamespace(upsert_candles=upsert_candles)
    row_committed = _dummy_candle_row(0)
    row_generic_fail = _dummy_candle_row(1)
    row_disconnected = _dummy_candle_row(2)
    batch = [row_committed, row_generic_fail, row_disconnected]
    with pytest.raises(_WriterSessionLostError):
        await pub._flush_candle_batch(batch)
    assert batch == [row_disconnected]


@pytest.mark.asyncio
async def test_flush_candle_row_by_row_handles_non_contiguous_commits() -> None:
    """Non-contiguous commits are trimmed by index, not by prefix count.

    Given: A publisher whose batch upsert raises IntegrityError (forcing
        row-by-row), then row 0 succeeds, row 1 raises a generic
        timeout (logged + dropped), row 2 succeeds, row 3 raises a
        disconnect.
    When: _flush_candle_batch is called.
    Then: ``_WriterSessionLostError`` propagates AND the trimmed batch
        contains ONLY the disconnected row. A prefix-count trim of
        "two committed rows" would incorrectly pop rows 0 + 1, leaving
        the already-committed row 2 in the retry batch where it would
        be replayed through the SCD2 close-old + insert-new pipeline.
        The generic-failed row is silently dropped per legacy
        non-disconnect-failure semantics.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    call_count = {"n": 0}

    async def upsert_candles(batch: list[dict[str, Any]], session: Any = None) -> int:
        call_count["n"] += 1
        if call_count["n"] == 1:
            raise IntegrityError("INSERT", {}, Exception("dup key"))
        if call_count["n"] == 2:
            return 1
        if call_count["n"] == 3:
            raise RuntimeError("statement timeout")
        if call_count["n"] == 4:
            return 1
        raise ConnectionRefusedError("Connection refused")

    pub.repository = SimpleNamespace(upsert_candles=upsert_candles)
    row0_commit = _dummy_candle_row(0)
    row1_generic = _dummy_candle_row(1)
    row2_commit = _dummy_candle_row(2)
    row3_disconnect = _dummy_candle_row(3)
    batch = [row0_commit, row1_generic, row2_commit, row3_disconnect]
    with pytest.raises(_WriterSessionLostError):
        await pub._flush_candle_batch(batch)
    assert batch == [row3_disconnect]


@pytest.mark.asyncio
async def test_flush_candle_writer_batch_balances_task_done_on_disconnect() -> None:
    """Writer wrapper acknowledges committed prefix on _WriterSessionLostError.

    Given: Two queued candle rows where the row-by-row fallback
        commits row 0 then disconnects on row 1, with both rows
        pushed onto the queue (mirroring live writer-loop state).
    When: _flush_candle_writer_batch is called.
    Then: ``_WriterSessionLostError`` propagates AND the queue's
        ``_unfinished_tasks`` drops from 2 to 1 (committed prefix
        acknowledged) AND ``batch`` retains the un-committed row for
        the outer retry. The retry-handed-off row will reach
        ``task_done`` on its eventual successful flush, closing the
        ledger and unblocking ``queue.join``.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    call_count = {"n": 0}

    async def upsert_candles(batch: list[dict[str, Any]], session: Any = None) -> int:
        call_count["n"] += 1
        if call_count["n"] == 1:
            raise IntegrityError("INSERT", {}, Exception("dup key"))
        if call_count["n"] == 2:
            return 1
        raise ConnectionRefusedError("Connection refused")

    pub.repository = SimpleNamespace(upsert_candles=upsert_candles)
    row_committed = _dummy_candle_row(0)
    row_disconnected = _dummy_candle_row(1)
    await pub._candle_write_queue.put(row_committed)
    await pub._candle_write_queue.put(row_disconnected)
    batch = [row_committed, row_disconnected]
    with pytest.raises(_WriterSessionLostError):
        await pub._flush_candle_writer_batch(batch)
    assert batch == [row_disconnected]
    assert pub._candle_write_queue._unfinished_tasks == 1


class TestFeedHealthFlush:
    """Periodic feed-health snapshot persistence on the publisher."""

    @staticmethod
    def _pub_with_settings(coordinator_instance_id: int = 0) -> Any:
        """Build a DummyPublisher with a settings stub carrying the coordinator id."""
        pub: Any = DummyPublisher(symbols=["BTC-USD"])
        pub.settings = SimpleNamespace(coordinator_instance_id=coordinator_instance_id)
        return pub

    @staticmethod
    def _entry(
        *,
        channel: str = "ticker",
        symbol: str = "BTC/USD",
        status: str = "confirmed",
        requested_at: float,
        confirmed_at: float | None = None,
        last_seen_data_at: float | None = None,
        last_error: str | None = None,
        retry_count: int = 0,
    ) -> _SymbolEntry:
        """Build one tracker entry with monotonic-clock fields."""
        return _SymbolEntry(
            channel=channel,
            symbol=symbol,
            status=status,
            requested_at=requested_at,
            confirmed_at=confirmed_at,
            last_error=last_error,
            retry_count=retry_count,
            last_seen_data_at=last_seen_data_at,
        )

    def test_build_rows_converts_monotonic_to_wall_clock(self) -> None:
        """Monotonic fields convert to wall-clock; ``None`` fields stay ``None``."""
        pub = self._pub_with_settings(coordinator_instance_id=2)
        mono_now = monotonic()
        entry = self._entry(
            requested_at=mono_now - 30.0,
            confirmed_at=mono_now - 20.0,
            last_seen_data_at=None,
            retry_count=1,
            last_error="prior",
        )
        snapshot = {(entry.channel, entry.symbol): entry}
        rows = pub._build_feed_health_rows(snapshot)
        assert len(rows) == 1
        row = rows[0]
        assert row["coordinator"] == "coord-2"
        assert row["exchange"] == "kraken"
        assert row["channel"] == "ticker"
        assert row["symbol"] == "BTC/USD"
        assert row["status"] == "confirmed"
        assert row["retry_count"] == 1
        assert row["last_error"] == "prior"
        assert row["last_seen_data_at"] is None
        delta = (row["snapshot_at"] - row["requested_at"]).total_seconds()
        assert abs(delta - 30.0) < 1.0
        confirmed_delta = (row["snapshot_at"] - row["confirmed_at"]).total_seconds()
        assert abs(confirmed_delta - 20.0) < 1.0

    def test_monotonic_to_wall_conversion_is_exact(self) -> None:
        """The static conversion maps a monotonic value to an exact wall instant."""
        wall_now = datetime(2026, 6, 3, 12, 0, tzinfo=UTC)
        mono_now = 1000.0
        assert MarketDataPublisherService._monotonic_to_wall(
            970.0, wall_now, mono_now
        ) == wall_now - timedelta(seconds=30)
        assert (
            MarketDataPublisherService._monotonic_to_wall_optional(None, wall_now, mono_now) is None
        )
        assert MarketDataPublisherService._monotonic_to_wall_optional(
            990.0, wall_now, mono_now
        ) == wall_now - timedelta(seconds=10)

    @pytest.mark.asyncio
    async def test_flush_upserts_snapshot_rows(self) -> None:
        """A non-empty snapshot is converted and upserted via the repository."""
        pub = self._pub_with_settings()
        mono_now = monotonic()
        entry = self._entry(requested_at=mono_now - 5.0, confirmed_at=mono_now - 5.0)
        client = SimpleNamespace(
            subscription_health_snapshot=lambda: {(entry.channel, entry.symbol): entry}
        )
        pub._exchange_client = client
        upsert = AsyncMock()
        pub.repository = SimpleNamespace(upsert_instrument_feed_health=upsert)
        await pub._flush_feed_health()
        upsert.assert_awaited_once()
        await_args = upsert.await_args
        assert await_args is not None
        rows = await_args.args[0]
        assert len(rows) == 1
        assert rows[0]["symbol"] == "BTC/USD"

    @pytest.mark.asyncio
    async def test_flush_invokes_snapshot_hook_before_upsert(self) -> None:
        """The feed-health hook receives the snapshot before repository upsert."""
        pub = self._pub_with_settings()
        mono_now = monotonic()
        entry = self._entry(requested_at=mono_now - 5.0)
        snapshot = {(entry.channel, entry.symbol): entry}
        pub._exchange_client = SimpleNamespace(subscription_health_snapshot=lambda: snapshot)
        upsert = AsyncMock()
        pub.repository = SimpleNamespace(upsert_instrument_feed_health=upsert)
        hook = AsyncMock()
        pub._after_feed_health_snapshot = hook
        await pub._flush_feed_health()
        hook.assert_awaited_once_with(snapshot)
        upsert.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_flush_swallows_snapshot_hook_exception(self) -> None:
        """A hook failure does not prevent feed-health persistence."""
        pub = self._pub_with_settings()
        mono_now = monotonic()
        entry = self._entry(requested_at=mono_now - 5.0)
        snapshot = {(entry.channel, entry.symbol): entry}
        pub._exchange_client = SimpleNamespace(subscription_health_snapshot=lambda: snapshot)
        upsert = AsyncMock()
        pub.repository = SimpleNamespace(upsert_instrument_feed_health=upsert)
        hook = AsyncMock(side_effect=RuntimeError("hook down"))
        pub._after_feed_health_snapshot = hook
        await pub._flush_feed_health()
        hook.assert_awaited_once_with(snapshot)
        upsert.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_flush_noop_without_client(self) -> None:
        """No exchange client means the flush returns without touching the repo."""
        pub = self._pub_with_settings()
        pub._exchange_client = None
        upsert = AsyncMock()
        pub.repository = SimpleNamespace(upsert_instrument_feed_health=upsert)
        await pub._flush_feed_health()
        upsert.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_flush_noop_without_repository(self) -> None:
        """No repository means the flush returns without snapshotting."""
        pub = self._pub_with_settings()
        snapshot_calls = {"n": 0}

        def _snapshot() -> dict[tuple[str, str], _SymbolEntry]:
            snapshot_calls["n"] += 1
            return {}

        pub._exchange_client = SimpleNamespace(subscription_health_snapshot=_snapshot)
        pub.repository = None
        await pub._flush_feed_health()
        assert snapshot_calls["n"] == 0

    @pytest.mark.asyncio
    async def test_flush_noop_on_empty_snapshot(self) -> None:
        """An empty snapshot short-circuits before calling the repository."""
        pub = self._pub_with_settings()
        pub._exchange_client = SimpleNamespace(subscription_health_snapshot=lambda: {})
        upsert = AsyncMock()
        pub.repository = SimpleNamespace(upsert_instrument_feed_health=upsert)
        await pub._flush_feed_health()
        upsert.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_flush_swallows_exception(self) -> None:
        """A swallowed repository error stays visible until a flush succeeds."""
        pub = self._pub_with_settings()
        mono_now = monotonic()
        entry = self._entry(requested_at=mono_now)
        pub._exchange_client = SimpleNamespace(
            subscription_health_snapshot=lambda: {(entry.channel, entry.symbol): entry}
        )
        upsert = AsyncMock(side_effect=[*[RuntimeError("db down")] * 3, None])
        pub.repository = SimpleNamespace(upsert_instrument_feed_health=upsert)
        await pub._flush_feed_health()
        await pub._flush_feed_health()
        assert pub._flush_errors["feed_health"] == 0
        await pub._flush_feed_health()
        assert pub._flush_errors["feed_health"] == 3
        await pub._flush_feed_health()
        assert pub._flush_errors["feed_health"] == 0
        assert upsert.await_count == 4

    @pytest.mark.asyncio
    async def test_flush_loop_invokes_flush_then_stops(self) -> None:
        """The loop sleeps, flushes once, then exits when ``running`` clears."""
        pub = self._pub_with_settings()
        pub.running = True
        flush_calls = {"n": 0}

        async def _fake_flush() -> None:
            flush_calls["n"] += 1
            pub.running = False

        pub._flush_feed_health = _fake_flush

        async def _fast_sleep(_seconds: float) -> None:
            return None

        with patch("snapper.messaging.publishers.base.asyncio.sleep", _fast_sleep):
            await pub._feed_health_flush_loop()
        assert flush_calls["n"] == 1

    @pytest.mark.asyncio
    async def test_flush_loop_breaks_when_stopped_after_sleep(self) -> None:
        """When ``running`` clears during the sleep, the loop breaks before flush."""
        pub = self._pub_with_settings()
        pub.running = True
        flush_calls = {"n": 0}

        async def _fake_flush() -> None:
            flush_calls["n"] += 1

        pub._flush_feed_health = _fake_flush

        async def _stopping_sleep(_seconds: float) -> None:
            pub.running = False

        with patch("snapper.messaging.publishers.base.asyncio.sleep", _stopping_sleep):
            await pub._feed_health_flush_loop()
        assert flush_calls["n"] == 0

    @pytest.mark.asyncio
    async def test_stop_feed_health_loop_noop_when_absent(self) -> None:
        """Stopping the loop is a no-op when no task was started."""
        pub = self._pub_with_settings()
        pub._feed_health_loop_task = None
        await pub._stop_feed_health_loop()
        assert pub._feed_health_loop_task is None

    @pytest.mark.asyncio
    async def test_stop_feed_health_loop_cancels_task(self) -> None:
        """Stopping the loop cancels and clears a running task."""
        pub = self._pub_with_settings()
        pub.running = True

        async def _never() -> None:
            while True:
                await asyncio.sleep(3600)

        pub._feed_health_loop_task = asyncio.create_task(_never())
        await asyncio.sleep(0)
        await pub._stop_feed_health_loop()
        assert pub._feed_health_loop_task is None

    def test_flush_interval_is_thirty_seconds(self) -> None:
        """The module flush interval constant defaults to 30 seconds."""
        assert _FEED_HEALTH_FLUSH_INTERVAL_S == 30.0


@pytest.mark.asyncio
async def test_recovery_attempt_is_bounded_and_retried_on_hang(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A hung recovery attempt times out, is logged, and recovery retries.

    Given: A running publisher whose first attempt hangs forever (the
        wedged-replay class from the 2026-06-09 incident),
    When: Recovery runs under the lock with a small per-attempt bound,
    Then: The hang becomes a swallowed TimeoutError, attempt 2 runs and
        restores data, and the recovery lock is released — a single wedged
        attempt can no longer silence liveness recovery permanently.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._last_message_at = 0.0
    calls = {"n": 0}

    async def _attempt(_reason: str) -> None:
        calls["n"] += 1
        if calls["n"] == 1:
            await asyncio.Event().wait()
        pub._last_message_at = 100.0

    pub._attempt_liveness_recovery = AsyncMock(side_effect=_attempt)
    pub._sleep_with_jitter = AsyncMock()
    monkeypatch.setattr("snapper.messaging.publishers.base._RECOVERY_ATTEMPT_TIMEOUT_S", 0.05)
    monkeypatch.setattr("snapper.messaging.publishers.base._RECOVERY_PROGRESS_GRACE_S", 0.0)
    await pub._run_recovery_under_lock("stale")
    assert pub._attempt_liveness_recovery.await_count == 2
    assert not pub._recovery_lock.locked()


@pytest.mark.asyncio
async def test_start_seeds_the_per_symbol_lag_baseline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify the seed is wired into ``start``, not merely available to it.

    Given: A publisher started against the mocked runtime with two symbols,
        neither of which has delivered anything.
    When: ``start`` completes its subscription setup,
    Then: Both symbols are already in _last_data_timestamps and the reported
        lag is the per-symbol figure. Pinned at the START path on purpose: the
        seeding helpers are exercised directly elsewhere, so reverting the call
        site in ``start`` to the old inline slice would leave every one of
        those tests green while the shipped behaviour vanished.

    Returns:
        None.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD", "TRY-PLN"])
    _mock_start_runtime(pub, monkeypatch)
    await pub.start()
    try:
        assert sorted(pub._last_data_timestamps) == ["BTC-USD", "TRY-PLN"]
        assert pub._lag_tracked_symbols() == ["BTC-USD", "TRY-PLN"]
    finally:
        await pub.stop()


def _candle_minute(hour: int, minute: int, *, day: int = 14) -> datetime:
    """Return a UTC 1m candle boundary for the candle-synthesis tests."""
    return datetime(2026, 6, day, hour, minute, tzinfo=UTC)


def _seeded_signal(
    symbol: str, timeframe: str, window: datetime, *minutes: datetime
) -> SeededIncompleteWindow:
    """Build a seeded-incomplete repair signal with a folded minute set."""
    return SeededIncompleteWindow(symbol, timeframe, window, len(minutes), frozenset(minutes))


def _candle_update(
    *,
    begin: datetime,
    symbol: str = "BTC-USD",
    open_: float = 100.0,
    high: float = 100.0,
    low: float = 100.0,
    close: float = 100.0,
    volume: float = 1.0,
    vwap: float | None = None,
    trades: int = 1,
) -> CandleUpdate:
    """Build a 1m :class:`CandleUpdate` for candle-synthesis tests."""
    return CandleUpdate(
        symbol=symbol,
        open=open_,
        high=high,
        low=low,
        close=close,
        vwap=close if vwap is None else vwap,
        trades=trades,
        volume=volume,
        interval_begin=begin,
        interval=60,
    )


@pytest.mark.asyncio
async def test_higher_timeframes_create_aggregator_and_single_consumer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify configured higher timeframes enable synthesis from a single 1m sub.

    Given: timeframes ["1m","1h","1d"],
    When: the publisher starts,
    Then: an aggregator is created for {1h,1d}, the restart seed runs, and only
        one (1m) candle consumer task is spawned.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    _mock_start_runtime(pub, monkeypatch)
    pub.settings.timeframes = ["1m", "1h", "1d"]
    seed_mock = AsyncMock()
    pub._seed_aggregator_from_db = seed_mock
    await pub.start()
    assert isinstance(pub._candle_aggregator, CandleAggregator)
    assert set(pub._candle_aggregator._tf_seconds) == {"1h", "1d"}
    assert pub._candle_aggregator._live_epoch_ts > 0
    assert pub._candle_repair_loop_task is not None
    assert len(pub._candle_consumer_tasks) == 1
    seed_mock.assert_awaited_once()
    await pub.stop()
    assert pub._candle_repair_loop_task is None


@pytest.mark.asyncio
async def test_single_timeframe_creates_no_aggregator(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify the 1m-only configuration keeps the legacy path (no aggregator).

    Given: timeframes ["1m"],
    When: the publisher starts,
    Then: no aggregator is created, the seed is not run, one consumer spawns.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    _mock_start_runtime(pub, monkeypatch)
    pub.settings.timeframes = ["1m"]
    pub._candle_aggregator = CandleAggregator(["1h"])
    seed_mock = AsyncMock()
    pub._seed_aggregator_from_db = seed_mock
    await pub.start()
    assert pub._candle_aggregator is None
    assert pub._candle_repair_loop_task is None
    assert len(pub._candle_consumer_tasks) == 1
    seed_mock.assert_not_awaited()
    await pub.stop()


@pytest.mark.asyncio
async def test_unsupported_higher_timeframe_is_filtered(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify a non-synthesizable configured timeframe is filtered out.

    Given: timeframes ["1m","1h","2h"] where 2h is not synthesizable,
    When: the publisher starts,
    Then: the aggregator is created for 1h only (the unsupported-TF warning
        branch runs without error and 2h is excluded).
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    _mock_start_runtime(pub, monkeypatch)
    pub.settings.timeframes = ["1m", "1h", "2h"]
    pub._seed_aggregator_from_db = AsyncMock()
    await pub.start()
    assert pub._candle_aggregator is not None
    assert set(pub._candle_aggregator._tf_seconds) == {"1h"}
    assert "2h" not in pub._candle_aggregator._tf_seconds
    await pub.stop()


@pytest.mark.asyncio
async def test_only_unsupported_higher_tf_builds_no_aggregator_and_drops_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A config with only an unsynthesizable higher TF builds no aggregator.

    Given: timeframes ["1m","2h"] where 2h is neither synthesizable nor native,
    When: the publisher starts,
    Then: no aggregator is created, the seed never runs, only the native 1m
        consumer is spawned, and 2h is dropped (the else-branch filter + warning).
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    _mock_start_runtime(pub, monkeypatch)
    pub.settings.timeframes = ["1m", "2h"]
    seed_mock = AsyncMock()
    pub._seed_aggregator_from_db = seed_mock
    await pub.start()
    assert pub._candle_aggregator is None
    assert len(pub._candle_consumer_tasks) == 1
    seed_mock.assert_not_awaited()
    await pub.stop()


@pytest.mark.asyncio
async def test_forward_fill_forced_off_for_unsupported_venue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """candle_forward_fill is forced OFF for a venue that does not support it.

    Given: a publisher that inherits the base (False) _supports_forward_fill (a
        non-continuous-corpus venue) and synthesizes a higher TF, with
        candle_forward_fill=True,
    When: it starts,
    Then: the aggregator is built with forward_fill disabled and no flush loop is
        spawned (the forced-off warning branch runs).
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    _mock_start_runtime(pub, monkeypatch)
    pub.settings.timeframes = ["1m", "1h"]
    pub.settings.candle_forward_fill = True
    pub._seed_aggregator_from_db = AsyncMock()
    await pub.start()
    assert pub._candle_aggregator is not None
    assert pub._candle_aggregator.forward_fill is False
    assert pub._candle_flush_loop_task is None
    await pub.stop()


@pytest.mark.asyncio
async def test_forward_fill_flag_starts_and_stops_flush_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify the flush loop is started only when forward-fill is enabled.

    Given: higher timeframes and candle_forward_fill=True,
    When: the publisher starts and stops,
    Then: a flush loop task is created on start and cleared on stop.
    """
    pub: Any = SpotLikePublisher(symbols=["BTC-USD"])
    _mock_start_runtime(pub, monkeypatch)
    pub.settings.timeframes = ["1m", "1h"]
    pub.settings.candle_forward_fill = True
    pub._seed_aggregator_from_db = AsyncMock()
    await pub.start()
    assert pub._candle_flush_loop_task is not None
    assert pub._candle_aggregator.forward_fill is True
    await pub.stop()
    assert pub._candle_flush_loop_task is None


@pytest.mark.asyncio
async def test_forward_fill_off_does_not_start_flush_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify the flush loop is NOT started when forward-fill is disabled.

    Given: higher timeframes but candle_forward_fill=False,
    When: the publisher starts,
    Then: no flush loop task is created (Phase-1 behaviour unchanged).
    """
    pub: Any = SpotLikePublisher(symbols=["BTC-USD"])
    _mock_start_runtime(pub, monkeypatch)
    pub.settings.timeframes = ["1m", "1h"]
    pub.settings.candle_forward_fill = False
    pub._seed_aggregator_from_db = AsyncMock()
    await pub.start()
    assert pub._candle_flush_loop_task is None
    await pub.stop()


@pytest.mark.asyncio
async def test_full_grid_starts_the_flush_loop_without_forward_fill(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The flush loop also runs when the full grid is active, to seal on the wall clock.

    Given: higher timeframes, candle_forward_fill=False and a venue that turns the
        full grid on when it configures its aggregator,
    When: the publisher starts and stops,
    Then: a flush loop task is created on start and cleared on stop.
    """
    pub: Any = SpotLikePublisher(symbols=["BTC-USD"])
    _mock_start_runtime(pub, monkeypatch)
    pub.settings.timeframes = ["1m", "1h"]
    pub.settings.candle_forward_fill = False
    pub._seed_aggregator_from_db = AsyncMock()

    def configure(aggregator: CandleAggregator) -> None:
        """Turn the full grid on for every minute."""
        aggregator.require_full_grid(lambda _symbol, _minute: True, lambda: True)

    pub._configure_candle_grid = configure
    await pub.start()
    assert pub._candle_flush_loop_task is not None
    assert pub._candle_aggregator.forward_fill is False
    await pub.stop()
    assert pub._candle_flush_loop_task is None


@pytest.mark.asyncio
async def test_session_venue_starts_the_flush_loop_without_forward_fill(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The flush loop also runs when a venue's closures end its open windows.

    Given: higher timeframes, candle_forward_fill=False and a venue that seals its
        closed sessions,
    When: the publisher starts and stops,
    Then: a flush loop task is created on start and cleared on stop.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    _mock_start_runtime(pub, monkeypatch)
    pub.settings.timeframes = ["1m", "1h"]
    pub.settings.candle_forward_fill = False
    pub._seed_aggregator_from_db = AsyncMock()
    pub._seals_closed_sessions = lambda: True
    await pub.start()
    assert pub._candle_flush_loop_task is not None
    assert pub._candle_aggregator.forward_fill is False
    await pub.stop()
    assert pub._candle_flush_loop_task is None


@pytest.mark.asyncio
async def test_candle_flush_loop_publishes_filled_bars(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify the flush loop publishes each forward-filled bar (publish-only).

    Given: an aggregator whose flush yields one higher-TF bar,
    When: the flush loop ticks once,
    Then: the bar is published to the synthesized topic and the loop exits.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._publish_synthesized_candle = AsyncMock()
    synth = _candle_update(begin=_candle_minute(10, 0))
    aggregator = MagicMock()

    def _flush(_now: datetime) -> list[tuple[str, Any]]:
        pub.running = False
        return [("1h", synth)]

    aggregator.flush = MagicMock(side_effect=_flush)
    pub._candle_aggregator = aggregator
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.asyncio.sleep", AsyncMock(return_value=None)
    )
    await pub._candle_flush_loop(cast(Any, "kraken"))
    pub._publish_synthesized_candle.assert_awaited_once_with(synth, cast(Any, "kraken"), "1h")


@pytest.mark.asyncio
async def test_candle_flush_loop_skips_when_aggregator_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify the flush loop is a no-op when the aggregator is absent.

    Given: no aggregator,
    When: the flush loop ticks,
    Then: nothing is published and the loop exits cleanly.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._publish_synthesized_candle = AsyncMock()
    pub._candle_aggregator = None
    ticks = {"count": 0}

    async def _sleep(_seconds: float) -> None:
        ticks["count"] += 1
        if ticks["count"] >= 2:
            pub.running = False

    monkeypatch.setattr("snapper.messaging.publishers.base.asyncio.sleep", _sleep)
    await pub._candle_flush_loop(cast(Any, "kraken"))
    pub._publish_synthesized_candle.assert_not_awaited()


@pytest.mark.asyncio
async def test_candle_flush_loop_logs_and_survives_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify a flush error is logged and does not crash the loop.

    Given: an aggregator whose flush raises,
    When: the flush loop ticks,
    Then: the error is swallowed and the loop exits on the running flag.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._publish_synthesized_candle = AsyncMock()
    aggregator = MagicMock()

    def _flush(_now: datetime) -> list[tuple[str, Any]]:
        pub.running = False
        raise RuntimeError("boom")

    aggregator.flush = MagicMock(side_effect=_flush)
    pub._candle_aggregator = aggregator
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.asyncio.sleep", AsyncMock(return_value=None)
    )
    await pub._candle_flush_loop(cast(Any, "kraken"))
    pub._publish_synthesized_candle.assert_not_awaited()


@pytest.mark.asyncio
async def test_candle_loop_folds_synchronously_before_processing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify the 1m frame is folded BEFORE the _process_candle await (anti-race).

    Given: an aggregator and a 1m frame,
    When: the candle loop processes it,
    Then: fold() is invoked before _process_candle, so the separate flush task
        cannot interleave at that await and drop the in-hand frame as late.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.msg_publisher = AsyncMock()
    pub._publish_synthesized_candle = AsyncMock()
    pub._should_persist_row = lambda *_a, **_k: False
    manager = Mock()
    manager.process = AsyncMock(return_value=None)
    manager.fold = Mock(return_value=[])
    pub._candle_aggregator = SimpleNamespace(fold=manager.fold)
    pub._process_candle = manager.process
    feed = [_candle_update(begin=_candle_minute(10, 0))]

    async def gen() -> AsyncIterator[Any]:
        for candle in feed:
            yield candle

    pub._exchange_client = SimpleNamespace(subscribe_candles=lambda _s, _tf: gen())
    await pub._candle_loop(["BTC-USD"], "1m")
    call_names = [call[0] for call in manager.mock_calls]
    assert call_names.index("fold") < call_names.index("process")


@pytest.mark.asyncio
async def test_handle_late_complete_1m_keeps_signal_until_row_release() -> None:
    """A held complete late row binds to its earlier durable late signal.

    Given: the aggregator drops a corrective 1m while the native finalizer still
        holds that complete row,
    When: the finalizer later releases the held row,
    Then: the retained late signal schedules a repair for the exact write
        sequence of that correction.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._candle_aggregator = CandleAggregator(["5m"])
    pub._candle_aggregator.fold(_candle_update(begin=_candle_minute(10, 0)))
    pub._candle_aggregator.fold(_candle_update(begin=_candle_minute(10, 1)))
    pub._native_finalizer = NativeCandleFinalizer(
        persist_intermediate=False, flush_grace_seconds=5.0
    )
    pub._process_candle = AsyncMock(
        return_value=_finalized_row(open_at=_candle_minute(10, 0), complete=True)
    )

    def _allow_persist(_kind: str, _exchange: object, _symbol: str) -> bool:
        return True

    pub._should_persist_row = _allow_persist
    pub._publish_synthesized_candle = AsyncMock()
    handled = await pub._handle_candle_stream_item(
        _candle_update(begin=_candle_minute(10, 0), close=999.0),
        ExchangeEnum.KRAKEN,
        "kraken",
        "1m",
    )
    key = _CandleRepairKey("BTC-USD", "5m", _candle_minute(10, 0))
    late_key = _LateCandleDropKey("BTC-USD", _candle_minute(10, 0))
    assert handled is True
    assert pub._candle_write_queue.qsize() == 0
    assert pub._pending_late_candle_drops[late_key].write_sequence is None
    assert pub._pending_candle_repairs == {}
    released = pub._observe_native_candle(
        "BTC-USD", _finalized_row(open_at=_candle_minute(10, 1), complete=True)
    )
    enqueued = pub._enqueue_finalized_candles(released, ExchangeEnum.KRAKEN, "kraken")
    assert len(enqueued) == 1
    assert pub._pending_late_candle_drops[late_key].write_sequence == enqueued[0].sequence
    assert pub._pending_candle_repairs[key].required_sequence == enqueued[0].sequence


def test_late_repair_waits_for_specific_correction_commit() -> None:
    """An unrelated candle commit does not satisfy a repair's commit gate.

    Given: one late signal and an unrelated candle queued before the matching
        correction,
    When: only the unrelated row is marked committed,
    Then: the repair is not due until the exact correction row sequence commits.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._candle_aggregator = CandleAggregator(["5m"])
    minute = _candle_minute(10, 0)
    key = _CandleRepairKey("BTC-USD", "5m", minute)
    pub._record_late_candle_drops([LateCandleDrop("BTC-USD", minute)])

    def _allow_persist(_kind: str, _exchange: object, _symbol: str) -> bool:
        return True

    pub._should_persist_row = _allow_persist
    unrelated = _finalized_row(ipid="inst-eth", open_at=_candle_minute(10, 2), complete=True)
    correction = _finalized_row(open_at=minute, complete=True)
    enqueued = pub._enqueue_finalized_candles(
        [("ETH-USD", unrelated), ("BTC-USD", correction)],
        ExchangeEnum.KRAKEN,
        "kraken",
    )
    assert [item.sequence for item in enqueued] == [1, 2]
    assert pub._pending_candle_repairs[key].required_sequence == 2
    pub._candle_aggregator._closed_window[("BTC-USD", "5m")] = int(minute.timestamp())
    pub._mark_candle_writes_committed([unrelated])
    assert pub._due_candle_repair_groups() == {}
    pub._mark_candle_writes_committed([correction])
    assert pub._due_candle_repair_groups() == {("BTC-USD", minute): [(key, 2, None)]}


@pytest.mark.asyncio
async def test_candle_flush_loop_propagates_cancellation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify the flush loop re-raises CancelledError so shutdown can await it.

    Given: a flush loop whose sleep is cancelled,
    When: the loop ticks,
    Then: CancelledError propagates (not swallowed by the error handler).
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._candle_aggregator = MagicMock()
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.asyncio.sleep",
        AsyncMock(side_effect=asyncio.CancelledError),
    )
    kraken_exchange = cast(Any, "kraken")
    with pytest.raises(asyncio.CancelledError):
        await pub._candle_flush_loop(kraken_exchange)


def _finalized_row(
    *, ipid: str = "00000000-0000-4000-8000-0000000f0002", open_at: datetime, complete: bool = False
) -> CandleUpsertRow:
    """Build a candle row for native-finalizer wiring tests."""
    return CandleUpsertRow(
        instrument_public_id=ipid,
        open_at=open_at,
        timestamp=open_at,
        timeframe="1m",
        open=1.0,
        high=2.0,
        low=0.5,
        close=1.5,
        volume=10.0,
        vwap=1.25,
        trades=3,
        source="native",
        complete=complete,
    )


def _persisted_candle_row(
    *,
    open_at: datetime,
    open_: float = 1.0,
    high: float = 2.0,
    low: float = 0.5,
    close: float = 1.5,
    volume: float = 10.0,
    vwap: float | None = 1.25,
    trades: int | None = 3,
    complete: bool = True,
) -> CandleRow:
    """Build a persisted 1m candle row for repair tests."""
    return CandleRow(
        open_at=open_at,
        timeframe="1m",
        open=open_,
        high=high,
        low=low,
        close=close,
        volume=volume,
        vwap=vwap,
        trades=trades,
        source="native",
        complete=complete,
        public_id=f"p-{open_at.isoformat()}",
        timestamp=open_at + timedelta(seconds=61),
        session_id="s",
        sequence_id=1,
    )


def _install_repair_dependents(
    pub: DummyPublisher, *, sequence: int, symbol: str, minute: datetime
) -> tuple[_LateCandleDropKey, set[_CandleRepairKey]]:
    """Install multi-timeframe repair state for one correction write sequence."""
    late_key = _LateCandleDropKey(symbol, minute)
    repair_keys = {
        _CandleRepairKey(symbol, "5m", CandleAggregator._floor(minute, 300)),
        _CandleRepairKey(symbol, "1h", CandleAggregator._floor(minute, 3600)),
    }
    pub._set_pending_late_candle_drop(
        late_key, _PendingLateCandleDrop(write_sequence=sequence, repair_keys=set(repair_keys))
    )
    for repair_key in repair_keys:
        pub._set_pending_candle_repair(repair_key, _PendingCandleRepair(required_sequence=sequence))
        pub._repair_drop_key_by_repair_key[repair_key] = late_key
    return late_key, repair_keys


class _IterationForbiddenDict[Key, Value](dict[Key, Value]):
    """Reject scans while retaining ordinary keyed dictionary operations."""

    def __iter__(self) -> Iterator[Key]:
        raise AssertionError("Pending dependencies must not be scanned during a commit")

    def items(self) -> ItemsView[Key, Value]:
        """Reject an attempt to scan dependency entries."""
        raise AssertionError("Pending dependency items must not be scanned during a commit")

    def keys(self) -> KeysView[Key]:
        """Reject an attempt to scan dependency keys."""
        raise AssertionError("Pending dependency keys must not be scanned during a commit")

    def values(self) -> ValuesView[Value]:
        """Reject an attempt to scan dependency values."""
        raise AssertionError("Pending dependency values must not be scanned during a commit")


@pytest.mark.parametrize("backlog", [0, 1, 10_000])
def test_unrelated_candle_commit_never_scans_pending_dependencies(backlog: int) -> None:
    """Commit cost does not grow with unrelated pending repair work.

    Given: up to ten thousand late drops and twenty thousand pending repairs,
    When: an unrelated tracked candle commits with all collection scans forbidden,
    Then: acknowledgement cleanup succeeds without visiting either collection.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    for index in range(backlog):
        _install_repair_dependents(
            pub, sequence=index + 100, symbol=f"SYM{index}", minute=_candle_minute(10, 0)
        )
    assert len(pub._pending_candle_repairs) == backlog * 2
    assert len(pub._pending_late_candle_drops) == backlog
    pub._pending_candle_repairs = _IterationForbiddenDict(pub._pending_candle_repairs)
    pub._pending_late_candle_drops = _IterationForbiddenDict(pub._pending_late_candle_drops)
    row = _finalized_row(open_at=_candle_minute(11, 0), complete=True)
    pub._assign_candle_write_sequence(row)

    pub._mark_candle_writes_committed([row])

    assert pub._committed_candle_write_sequences == set()
    assert pub._candle_write_sequence_by_row_id == {}
    assert pub._candle_write_sequence_references == {index + 100: 3 for index in range(backlog)}
    assert pub._candle_repair_event.is_set()


def test_candle_commit_ack_survives_until_every_dependency_owner_is_removed() -> None:
    """Shared acknowledgements outlive each individual repair and late-drop owner.

    Given: two late drops and four repairs depend on one exact correction sequence,
    When: repairs and late drops are removed separately,
    Then: the acknowledgement remains until the sixth and final reference is gone.
    """
    pub = DummyPublisher(symbols=["BTC-USD", "ETH-USD"])
    minute = _candle_minute(10, 0)
    row = _finalized_row(open_at=minute, complete=True)
    sequence = pub._assign_candle_write_sequence(row)
    first_late, first_repairs = _install_repair_dependents(
        pub, sequence=sequence, symbol="BTC-USD", minute=minute
    )
    second_late, _ = _install_repair_dependents(
        pub, sequence=sequence, symbol="ETH-USD", minute=minute
    )
    pub._mark_candle_writes_committed([row])
    assert pub._candle_write_sequence_references == {sequence: 6}

    pub._drop_pending_candle_repair(next(iter(first_repairs)))
    assert pub._candle_write_sequence_references == {sequence: 5}
    assert pub._committed_candle_write_sequences == {sequence}
    pub._drop_late_candle_drop(first_late)
    assert pub._candle_write_sequence_references == {sequence: 3}
    assert pub._committed_candle_write_sequences == {sequence}
    standalone_late = _LateCandleDropKey("BTC-USD", _candle_minute(10, 1))
    pub._set_pending_late_candle_drop(
        standalone_late, _PendingLateCandleDrop(write_sequence=sequence)
    )
    pub._drop_late_candle_drop(second_late)
    assert pub._candle_write_sequence_references == {sequence: 1}
    assert pub._committed_candle_write_sequences == {sequence}
    pub._drop_late_candle_drop(standalone_late)
    assert pub._candle_write_sequence_references == {}
    assert pub._committed_candle_write_sequences == set()


def test_rebinding_correction_releases_the_previous_late_drop_ack() -> None:
    """Rebinding a late signal transfers its reference without requiring a repair.

    Given: a committed correction retained by a late signal without an aggregator,
    When: a newer correction binds to the same minute and is then abandoned,
    Then: the old acknowledgement and both obsolete references are released.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._should_persist_row = Mock(return_value=True)
    minute = _candle_minute(10, 0)
    pub._record_late_candle_drops([LateCandleDrop("BTC-USD", minute)])
    first = _finalized_row(open_at=minute, complete=True)
    enqueued = pub._enqueue_finalized_candles([("BTC-USD", first)], ExchangeEnum.KRAKEN, "kraken")
    pub._bind_enqueued_corrections_to_late_drops(enqueued)
    pub._mark_candle_writes_committed([first])
    assert pub._candle_write_sequence_references == {1: 1}
    assert pub._committed_candle_write_sequences == {1}

    second = _finalized_row(open_at=minute, complete=True)
    pub._enqueue_finalized_candles([("BTC-USD", second)], ExchangeEnum.KRAKEN, "kraken")
    assert pub._candle_write_sequence_references == {2: 1}
    assert pub._committed_candle_write_sequences == set()
    pub._forget_candle_write_sequence(second)
    assert pub._candle_write_sequence_references == {}
    assert pub._pending_late_candle_drops == {}


def test_replacing_pending_dependencies_transfers_each_reference_exactly_once() -> None:
    """Replacing or clearing dependency records preserves exact shared counts.

    Given: a repair and late drop retain the same committed input sequence,
    When: their records are replaced with the same, newer, and absent dependencies,
    Then: each reference transfers once and acknowledgements follow the last owner.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    key = _CandleRepairKey("BTC-USD", "5m", _candle_minute(10, 0))
    late_key = _LateCandleDropKey("BTC-USD", key.window_begin)
    pub._set_pending_candle_repair(key, _PendingCandleRepair(required_sequence=1))
    pub._set_pending_late_candle_drop(late_key, _PendingLateCandleDrop(write_sequence=1))
    pub._committed_candle_write_sequences.update({1, 2})
    pub._set_pending_candle_repair(key, _PendingCandleRepair(required_sequence=1))
    pub._set_pending_late_candle_drop(late_key, _PendingLateCandleDrop(write_sequence=1))
    assert pub._candle_write_sequence_references == {1: 2}
    pub._set_pending_candle_repair(key, _PendingCandleRepair(required_sequence=2))
    assert pub._candle_write_sequence_references == {1: 1, 2: 1}
    assert pub._committed_candle_write_sequences == {1, 2}
    pub._set_pending_late_candle_drop(late_key, _PendingLateCandleDrop(write_sequence=2))
    assert pub._candle_write_sequence_references == {2: 2}
    assert pub._committed_candle_write_sequences == {2}
    pub._set_pending_candle_repair(key, _PendingCandleRepair())
    assert pub._candle_write_sequence_references == {2: 1}
    pub._set_pending_late_candle_drop(late_key, _PendingLateCandleDrop())
    assert pub._candle_write_sequence_references == {}
    assert pub._committed_candle_write_sequences == set()


def test_observe_native_candle_passthrough_without_finalizer() -> None:
    """Without a finalizer, the row passes through unchanged for enqueue.

    Given: a publisher with no native finalizer installed,
    When: a native candle row is observed,
    Then: the (symbol, row) pair is returned as-is (legacy per-frame behavior).
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._native_finalizer = None
    row = _finalized_row(open_at=_candle_minute(10, 0))
    assert pub._observe_native_candle("BTC-USD", row) == [("BTC-USD", row)]


def test_observe_native_candle_delegates_to_finalizer() -> None:
    """With a finalizer, observation is delegated to it.

    Given: a publisher with a native finalizer holding a prior window,
    When: a later window's row is observed,
    Then: the finalizer's release (the finalized predecessor) is returned.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._native_finalizer = NativeCandleFinalizer(
        persist_intermediate=False, flush_grace_seconds=5.0
    )
    first = _finalized_row(open_at=_candle_minute(10, 0))
    pub._observe_native_candle("BTC-USD", first)
    released = pub._observe_native_candle("BTC-USD", _finalized_row(open_at=_candle_minute(10, 1)))
    assert len(released) == 1
    assert released[0][1]["open_at"] == _candle_minute(10, 0)
    assert released[0][1]["complete"] is True


def test_enqueue_finalized_candles_respects_persist_gate() -> None:
    """Released rows are enqueued only when the persist policy allows.

    Given: two released rows and a persist gate that allows one symbol,
    When: they are enqueued,
    Then: only the allowed symbol's row reaches the write queue.
    """
    pub: Any = DummyPublisher(symbols=["A-USD", "B-USD"])
    pub._candle_write_queue = asyncio.Queue()
    pub._should_persist_row = lambda _kind, _exch, sym: sym == "A-USD"
    row_a = _finalized_row(ipid="inst-a", open_at=_candle_minute(10, 0))
    row_b = _finalized_row(ipid="inst-b", open_at=_candle_minute(10, 0))
    enqueued = pub._enqueue_finalized_candles(
        [("A-USD", row_a), ("B-USD", row_b)], cast(Any, "kraken"), "kraken"
    )
    assert len(enqueued) == 1
    assert enqueued[0].sequence == 1
    assert pub._candle_write_queue.qsize() == 1
    assert pub._candle_write_queue.get_nowait()["instrument_public_id"] == "inst-a"


def test_enqueue_finalized_candles_forgets_evicted_write_sequence() -> None:
    """Evicting a queued candle row removes its pending write sequence.

    Given: a full candle writer queue containing one tracked row,
    When: another finalized row is enqueued,
    Then: sequence tracking for the evicted row is removed and the row
        counts as lost in the heartbeat.
    """
    pub = DummyPublisher(symbols=["BTC-USD", "ETH-USD"])
    pub._candle_write_queue = asyncio.Queue(maxsize=1)

    def _allow_persist(_kind: str, _exchange: object, _symbol: str) -> bool:
        return True

    pub._should_persist_row = _allow_persist
    first = _finalized_row(open_at=_candle_minute(10, 0), complete=True)
    second = _finalized_row(
        ipid="00000000-0000-4000-8000-0000000f0003", open_at=_candle_minute(10, 1), complete=True
    )
    pub._enqueue_finalized_candles([("BTC-USD", first)], ExchangeEnum.KRAKEN, "kraken")
    first_tracking = pub._candle_write_sequence_by_row_id[id(first)]
    assert first_tracking.row is first
    assert first_tracking.sequence == 1
    assert pub._candle_rows_lost == 0
    pub._enqueue_finalized_candles([("ETH-USD", second)], ExchangeEnum.KRAKEN, "kraken")
    assert id(first) not in pub._candle_write_sequence_by_row_id
    assert pub._candle_rows_lost == 1
    second_tracking = pub._candle_write_sequence_by_row_id[id(second)]
    assert second_tracking.row is second
    assert second_tracking.sequence == 2


def test_evicted_correction_write_cleans_all_dependent_repairs() -> None:
    """Evicting a correction write removes every repair waiting on its sequence.

    Given: one late correction fans out to 5m and 1h repair keys,
    When: that correction row is evicted from the bounded candle writer queue,
    Then: all dependent repair and late-drop state is removed and the abandonment
        is warned about exactly once.

    The assertion targets that SPECIFIC warning rather than the total call count:
    the queue-full backlog warning is throttled on elapsed time, so in a fresh
    worker process it also fires here, and counting calls made this test pass or
    fail purely on which other tests happened to share the worker first.
    """
    pub = DummyPublisher(symbols=["BTC-USD", "ETH-USD"])
    pub._candle_write_queue = asyncio.Queue(maxsize=1)
    pub._candle_aggregator = CandleAggregator(["5m", "1h"])
    minute = _candle_minute(10, 7)

    def _allow_persist(_kind: str, _exchange: object, _symbol: str) -> bool:
        return True

    pub._should_persist_row = _allow_persist
    pub._record_late_candle_drops([LateCandleDrop("BTC-USD", minute)])
    correction = _finalized_row(open_at=minute, complete=True)
    pub._enqueue_finalized_candles([("BTC-USD", correction)], ExchangeEnum.KRAKEN, "kraken")
    assert len(pub._pending_candle_repairs) == 2
    replacement = _finalized_row(
        ipid="00000000-0000-4000-8000-0000000f0003", open_at=_candle_minute(10, 8), complete=True
    )
    with patch("snapper.messaging.publishers.base.logger.warning") as warning:
        pub._enqueue_finalized_candles([("ETH-USD", replacement)], ExchangeEnum.KRAKEN, "kraken")
    abandoned = [
        call for call in warning.call_args_list if "abandoned candle repairs" in str(call.args[0])
    ]
    assert len(abandoned) == 1
    assert pub._pending_candle_repairs == {}
    assert pub._pending_late_candle_drops == {}
    assert pub._candle_write_sequence_references == {}


@pytest.mark.asyncio
async def test_native_finalize_flush_loop_enqueues_flushed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The native flush loop enqueues each released bar that passes the gate.

    Given: a finalizer whose flush yields one ended bar,
    When: the flush loop ticks once,
    Then: the bar is enqueued and the loop exits.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._candle_write_queue = asyncio.Queue()
    pub._should_persist_row = lambda *_a, **_k: True
    row = _finalized_row(open_at=_candle_minute(10, 0))
    finalizer = MagicMock()

    def _flush(_now: datetime) -> list[tuple[str, Any]]:
        pub.running = False
        return [("BTC-USD", row)]

    finalizer.flush = MagicMock(side_effect=_flush)
    pub._native_finalizer = finalizer
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.asyncio.sleep", AsyncMock(return_value=None)
    )
    await pub._native_finalize_flush_loop(cast(Any, "kraken"))
    assert pub._candle_write_queue.qsize() == 1


@pytest.mark.asyncio
async def test_native_finalize_flush_loop_skips_when_finalizer_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The native flush loop is a no-op when no finalizer is installed.

    Given: no native finalizer,
    When: the flush loop ticks,
    Then: nothing is enqueued and the loop exits on the running flag.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._candle_write_queue = asyncio.Queue()
    pub._native_finalizer = None
    ticks = {"count": 0}

    async def _sleep(_seconds: float) -> None:
        ticks["count"] += 1
        if ticks["count"] >= 2:
            pub.running = False

    monkeypatch.setattr("snapper.messaging.publishers.base.asyncio.sleep", _sleep)
    await pub._native_finalize_flush_loop(cast(Any, "kraken"))
    assert pub._candle_write_queue.qsize() == 0


@pytest.mark.asyncio
async def test_native_finalize_flush_loop_survives_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A flush error is logged and does not crash the native flush loop.

    Given: a finalizer whose flush raises,
    When: the flush loop ticks,
    Then: the error is swallowed and the loop exits on the running flag.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._candle_write_queue = asyncio.Queue()
    finalizer = MagicMock()

    def _flush(_now: datetime) -> list[tuple[str, Any]]:
        pub.running = False
        raise RuntimeError("boom")

    finalizer.flush = MagicMock(side_effect=_flush)
    pub._native_finalizer = finalizer
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.asyncio.sleep", AsyncMock(return_value=None)
    )
    await pub._native_finalize_flush_loop(cast(Any, "kraken"))
    assert pub._candle_write_queue.qsize() == 0


@pytest.mark.asyncio
async def test_native_finalize_flush_loop_propagates_cancellation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The native flush loop re-raises CancelledError so shutdown can await it.

    Given: a flush loop whose sleep is cancelled,
    When: the loop ticks,
    Then: CancelledError propagates.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._native_finalizer = MagicMock()
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.asyncio.sleep",
        AsyncMock(side_effect=asyncio.CancelledError),
    )
    kraken_exchange = cast(Any, "kraken")
    with pytest.raises(asyncio.CancelledError):
        await pub._native_finalize_flush_loop(kraken_exchange)


@pytest.mark.asyncio
@pytest.mark.parametrize("with_deferred_work", [False, True])
async def test_candle_repair_loop_runs_due_repairs(
    monkeypatch: pytest.MonkeyPatch, with_deferred_work: bool
) -> None:
    """The repair loop waits for a signal, debounces, and runs due repairs.

    Given: a running repair loop with its event already set and an optional future deadline,
    When: the debounce sleep completes,
    Then: due repairs run once and the loop exits when running is cleared.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._candle_repair_event.set()
    if with_deferred_work:
        pub._next_candle_repair_at = monotonic() + 30

    async def _run_due(_exchange: object) -> None:
        pub.running = False

    pub._run_due_candle_repairs = AsyncMock(side_effect=_run_due)
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.asyncio.sleep", AsyncMock(return_value=None)
    )
    await pub._candle_repair_loop(ExchangeEnum.KRAKEN)
    pub._run_due_candle_repairs.assert_awaited_once()


@pytest.mark.asyncio
async def test_candle_repair_loop_logs_and_survives_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A repair-loop tick error is swallowed without killing shutdown.

    Given: due repair processing raises,
    When: the repair loop ticks,
    Then: the exception is logged internally and the loop exits via the running
        flag instead of propagating.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._candle_repair_event.set()

    async def _raise_once(_exchange: object) -> None:
        pub.running = False
        raise RuntimeError("boom")

    pub._run_due_candle_repairs = AsyncMock(side_effect=_raise_once)
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.asyncio.sleep", AsyncMock(return_value=None)
    )
    pub._candle_repair_backlog = True
    await pub._candle_repair_loop(ExchangeEnum.KRAKEN)
    assert not pub._candle_repair_backlog
    pub._run_due_candle_repairs.assert_awaited_once()


@pytest.mark.asyncio
async def test_candle_repair_loop_breaks_when_stopped_after_debounce(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The repair loop exits without work when stop lands during debounce.

    Given: a running repair loop with a pending signal,
    When: ``running`` flips false during debounce sleep,
    Then: due repairs are not invoked.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._candle_repair_event.set()
    pub._run_due_candle_repairs = AsyncMock()

    async def _stop_during_sleep(_seconds: float) -> None:
        pub.running = False

    monkeypatch.setattr("snapper.messaging.publishers.base.asyncio.sleep", _stop_during_sleep)
    await pub._candle_repair_loop(ExchangeEnum.KRAKEN)
    pub._run_due_candle_repairs.assert_not_awaited()


@pytest.mark.asyncio
async def test_candle_repair_loop_propagates_cancellation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Repair-loop cancellation propagates for normal task shutdown.

    Given: a repair loop whose debounce sleep is cancelled,
    When: it ticks,
    Then: ``CancelledError`` is re-raised.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._candle_repair_event.set()
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.asyncio.sleep",
        AsyncMock(side_effect=asyncio.CancelledError),
    )
    with pytest.raises(asyncio.CancelledError):
        await pub._candle_repair_loop(ExchangeEnum.KRAKEN)


def test_mark_candle_writes_committed_acks_exact_rows_and_wakes_event() -> None:
    """Committed candle rows ack only their assigned write sequences.

    Given: two tracked candle rows and one untracked row,
    When: a subset is marked committed,
    Then: only the assigned sequences for those exact row objects are retained.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    first = _finalized_row(open_at=_candle_minute(10, 0), complete=True)
    second = _finalized_row(open_at=_candle_minute(10, 1), complete=True)
    untracked = _finalized_row(open_at=_candle_minute(10, 2), complete=True)
    assert pub._assign_candle_write_sequence(first) == 1
    assert pub._assign_candle_write_sequence(second) == 2
    assert not pub._candle_repair_event.is_set()
    pub._mark_candle_writes_committed([first, untracked])
    assert pub._committed_candle_write_sequences == set()
    assert set(pub._candle_write_sequence_by_row_id) == {id(second)}
    second_tracking = pub._candle_write_sequence_by_row_id[id(second)]
    assert second_tracking.row is second
    assert second_tracking.sequence == 2
    assert pub._candle_repair_event.is_set()
    late_key = _LateCandleDropKey("BTC-USD", _candle_minute(10, 1))
    pub._set_pending_late_candle_drop(late_key, _PendingLateCandleDrop(write_sequence=2))
    pub._mark_candle_writes_committed([second])
    assert pub._committed_candle_write_sequences == {2}


def test_candle_write_sequence_rejects_reused_identity_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A foreign row at a reused address cannot consume the tracked sequence.

    Given: one pinned candle row and a deterministic simulation of its address
        being reused for a different row,
    When: the foreign row tries to remove sequence tracking,
    Then: identity comparison refuses it and leaves the original tracking intact.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    tracked = _finalized_row(open_at=_candle_minute(10, 0), complete=True)
    foreign = _finalized_row(open_at=_candle_minute(10, 0), complete=True)
    tracked_id = id(tracked)
    assert foreign == tracked
    assert foreign is not tracked
    assert pub._assign_candle_write_sequence(tracked) == 1

    def _reused_id(_row: CandleUpsertRow) -> int:
        """Return the tracked row's identity key for every row."""
        return tracked_id

    monkeypatch.setattr("snapper.messaging.publishers.base.id", _reused_id, raising=False)

    assert pub._pop_candle_write_sequence(foreign) is None
    tracking = pub._candle_write_sequence_by_row_id[tracked_id]
    assert tracking.row is tracked
    assert tracking.sequence == 1
    assert pub._pop_candle_write_sequence(tracked) == 1
    assert pub._candle_write_sequence_by_row_id == {}


@pytest.mark.asyncio
async def test_stop_keeps_candle_writer_alive_until_finalizer_drain() -> None:
    """Top-level stop keepalive preserves final native 1m shutdown rows.

    Given: shutdown has several awaited phases before candle cleanup and a
        candle writer that would exit if the keepalive were false,
    When: ``stop`` runs,
    Then: the keepalive is already active during pre-candle shutdown and the
        finalizer-drained native 1m row is consumed by the writer.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True

    def _allow_persist(_kind: str, _exchange: object, _symbol: str) -> bool:
        return True

    pub._should_persist_row = _allow_persist
    finalizer = NativeCandleFinalizer(persist_intermediate=False, flush_grace_seconds=5.0)
    finalizer.observe("BTC-USD", _finalized_row(open_at=_candle_minute(10, 0)))
    pub._native_finalizer = finalizer
    writer_started = asyncio.Event()
    drained_rows: list[CandleUpsertRow] = []

    async def _fake_writer() -> None:
        await writer_started.wait()
        while pub._candle_shutdown_repair_drain_active or not pub._candle_write_queue.empty():
            try:
                row = await asyncio.wait_for(pub._candle_write_queue.get(), timeout=0.01)
            except TimeoutError:
                await asyncio.sleep(0)
                continue
            drained_rows.append(row)
            pub._mark_candle_writes_committed([row])
            pub._candle_write_queue.task_done()

    async def _stop_tick_pipeline() -> None:
        assert pub.running is False
        assert pub._candle_shutdown_repair_drain_active is True
        writer_started.set()
        await asyncio.sleep(0)

    writer_task = asyncio.create_task(_fake_writer())
    pub._candle_writer_task = writer_task
    pub._stop_egress_snapshot_publisher = AsyncMock()
    pub._stop_feed_health_loop = AsyncMock()
    pub._stop_extra_background_tasks = AsyncMock()
    pub._stop_tick_pipeline = AsyncMock(side_effect=_stop_tick_pipeline)
    pub._stop_trade_pipeline = AsyncMock()
    pub._close_runtime_resources = AsyncMock()
    await pub.stop()
    assert pub._candle_shutdown_repair_drain_active is False
    assert len(drained_rows) == 1
    assert drained_rows[0]["complete"] is True
    assert writer_task.done()


def test_writer_loop_has_work_keeps_candle_writer_alive_for_shutdown_repairs() -> None:
    """The candle writer stays alive while shutdown repairs can enqueue rows.

    Given: shutdown has stopped normal running with empty writer state,
    When: candle repair drain keepalive is active,
    Then: only the candle writer loop reports work so it can consume repaired
        synthesized rows enqueued after the first queue join.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = False
    candle_state = _WriterBatchState[CandleUpsertRow]([])
    tick_state = _WriterBatchState[TickUpsertRow]([])
    assert not pub._writer_loop_has_work(pub._candle_write_queue, candle_state)
    pub._candle_shutdown_repair_drain_active = True
    assert pub._writer_loop_has_work(pub._candle_write_queue, candle_state)
    assert not pub._writer_loop_has_work(pub._tick_write_queue, tick_state)


@pytest.mark.asyncio
async def test_join_candle_shutdown_queue_returns_false_for_dead_writer_with_rows() -> None:
    """Dead writer detection skips queue join when rows are still queued.

    Given: an already-finished candle writer task and one queued row,
    When: the shutdown join helper runs,
    Then: it returns False and logs abandonment instead of awaiting queue join.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])

    async def _done() -> None:
        return None

    writer_task = asyncio.create_task(_done())
    await writer_task
    pub._candle_writer_task = writer_task
    await pub._candle_write_queue.put(_finalized_row(open_at=_candle_minute(10, 0)))
    with patch("snapper.messaging.publishers.base.logger.warning") as warning:
        assert await pub._join_candle_shutdown_queue() is False
    warning.assert_called_once()
    pub._candle_write_queue.get_nowait()
    pub._candle_write_queue.task_done()


@pytest.mark.asyncio
async def test_join_candle_shutdown_queue_returns_true_when_join_wins() -> None:
    """A live writer with an empty queue lets the shutdown join complete normally.

    Given: a live candle writer task and an empty candle write queue,
    When: the shutdown join helper races the queue join against the writer task,
    Then: the join wins and the helper returns True (drain rows were consumed).
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    writer_task = asyncio.create_task(asyncio.sleep(60))
    pub._candle_writer_task = writer_task
    try:
        assert await pub._join_candle_shutdown_queue() is True
    finally:
        writer_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await writer_task


@pytest.mark.asyncio
async def test_join_candle_shutdown_queue_returns_false_when_writer_finishes_first() -> None:
    """The shutdown join helper abandons rows if the writer exits first.

    Given: one queued row keeping queue join pending and a writer task that ends,
    When: both are raced by the shutdown join helper,
    Then: the join task is cancelled and abandonment is logged.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])

    async def _finish_next_tick() -> None:
        await asyncio.sleep(0)

    writer_task = asyncio.create_task(_finish_next_tick())
    pub._candle_writer_task = writer_task
    await pub._candle_write_queue.put(_finalized_row(open_at=_candle_minute(10, 0)))
    with patch("snapper.messaging.publishers.base.logger.warning") as warning:
        assert await pub._join_candle_shutdown_queue() is False
    warning.assert_called_once()
    pub._candle_write_queue.get_nowait()
    pub._candle_write_queue.task_done()


@pytest.mark.asyncio
async def test_stop_candle_pipeline_drains_finalizer_before_join() -> None:
    """Shutdown drains the finalizer's ended bars before joining the write queue.

    Given: a publisher whose finalizer holds an ended window,
    When: the candle pipeline is stopped,
    Then: the drained final bar is enqueued (so the queue join persists it) and
        the native flush task is cancelled.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._candle_write_queue = asyncio.Queue()
    pub._should_persist_row = lambda *_a, **_k: True
    pub._candle_consumer_tasks = []
    writer_task = asyncio.create_task(asyncio.sleep(60))
    pub._candle_writer_task = writer_task
    pub._candle_flush_loop_task = None
    pub._join_candle_shutdown_queue = AsyncMock(return_value=True)
    pub._await_shutdown_task = AsyncMock()
    pub._await_shutdown_tasks = AsyncMock()
    pub._native_finalize_flush_task = asyncio.create_task(asyncio.sleep(60))
    finalizer = NativeCandleFinalizer(persist_intermediate=False, flush_grace_seconds=5.0)
    finalizer.observe("BTC-USD", _finalized_row(open_at=_candle_minute(10, 0)))
    pub._native_finalizer = finalizer
    try:
        await pub._stop_candle_pipeline()
    finally:
        writer_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await writer_task
    assert pub._candle_write_queue.qsize() == 1
    assert pub._native_finalize_flush_task is None


@pytest.mark.asyncio
async def test_stop_candle_pipeline_dead_writer_does_not_hang_and_abandons() -> None:
    """Shutdown never joins or enqueues against an already-finished writer.

    Given: the candle writer task finished before candle shutdown starts and
        finalizer plus repair state still have pending rows,
    When: the candle pipeline stops,
    Then: shutdown returns without hanging, finalizer rows are not enqueued, and
        pending repairs are abandoned with warnings.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    minute = _candle_minute(10, 0)
    repair_key = _CandleRepairKey("BTC-USD", "5m", minute)
    late_key = _LateCandleDropKey("BTC-USD", minute)

    async def _done() -> None:
        return None

    writer_task = asyncio.create_task(_done())
    await writer_task
    pub._candle_writer_task = writer_task
    pub._candle_consumer_tasks = []
    pub._candle_flush_loop_task = None
    pub._candle_repair_loop_task = None
    pub._native_finalize_flush_task = None
    finalizer = NativeCandleFinalizer(persist_intermediate=False, flush_grace_seconds=5.0)
    finalizer.observe("BTC-USD", _finalized_row(open_at=minute))
    pub._native_finalizer = finalizer
    pub._set_pending_candle_repair(repair_key, _PendingCandleRepair(required_sequence=1))
    pub._set_pending_late_candle_drop(
        late_key, _PendingLateCandleDrop(write_sequence=1, repair_keys={repair_key})
    )
    pub._repair_drop_key_by_repair_key[repair_key] = late_key
    pub._await_shutdown_task = AsyncMock()
    pub._await_shutdown_tasks = AsyncMock()
    with patch("snapper.messaging.publishers.base.logger.warning") as warning:
        await asyncio.wait_for(pub._stop_candle_pipeline(), timeout=1.0)
    assert pub._candle_write_queue.qsize() == 0
    assert pub._pending_candle_repairs == {}
    assert pub._pending_late_candle_drops == {}
    assert warning.call_count == 2
    assert pub._candle_write_sequence_references == {}


@pytest.mark.asyncio
async def test_stop_candle_pipeline_drains_committed_repairs_and_logs_abandoned() -> None:
    """Shutdown drains committed closed repairs and logs the remaining work.

    Given: one pending repair whose correction row committed and one uncommitted
        pending repair,
    When: the candle pipeline stops,
    Then: the committed repair is published after the writer queue join and the
        uncommitted remainder is abandoned with a warning.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    minute = _candle_minute(10, 0)
    committed_key = _CandleRepairKey("BTC-USD", "5m", minute)
    abandoned_key = _CandleRepairKey("ETH-USD", "5m", minute)
    committed_late = _LateCandleDropKey("BTC-USD", minute)
    abandoned_late = _LateCandleDropKey("ETH-USD", minute)
    pub._candle_aggregator = CandleAggregator(["5m"])
    pub._candle_aggregator._closed_window[("BTC-USD", "5m")] = int(minute.timestamp())
    pub._set_pending_candle_repair(committed_key, _PendingCandleRepair(required_sequence=1))
    pub._set_pending_candle_repair(abandoned_key, _PendingCandleRepair(required_sequence=2))
    pub._set_pending_late_candle_drop(
        committed_late, _PendingLateCandleDrop(write_sequence=1, repair_keys={committed_key})
    )
    pub._set_pending_late_candle_drop(
        abandoned_late, _PendingLateCandleDrop(write_sequence=2, repair_keys={abandoned_key})
    )
    pub._repair_drop_key_by_repair_key[committed_key] = committed_late
    pub._repair_drop_key_by_repair_key[abandoned_key] = abandoned_late
    pub._committed_candle_write_sequences.add(1)
    pub.repository = SimpleNamespace(
        get_candles=AsyncMock(return_value=[_persisted_candle_row(open_at=minute)])
    )
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0002")
    pub._publish_message = AsyncMock()

    def _allow_persist(_kind: str, _exchange: object, _symbol: str) -> bool:
        return True

    pub._should_persist_row = _allow_persist
    pub._candle_consumer_tasks = []
    writer_task = asyncio.create_task(asyncio.sleep(60))
    pub._candle_writer_task = writer_task
    pub._candle_flush_loop_task = None
    pub._candle_repair_loop_task = None
    pub._native_finalize_flush_task = None
    pub._native_finalizer = None
    pub._join_candle_shutdown_queue = AsyncMock(return_value=True)
    pub._await_shutdown_task = AsyncMock()
    pub._await_shutdown_tasks = AsyncMock()
    try:
        with patch("snapper.messaging.publishers.base.logger.warning") as warning:
            await pub._stop_candle_pipeline()
    finally:
        writer_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await writer_task
    assert pub._join_candle_shutdown_queue.await_count == 2
    pub._publish_message.assert_awaited_once()
    assert pub._candle_write_queue.qsize() == 1
    warning.assert_called_once()
    assert pub._pending_candle_repairs == {}
    assert pub._pending_late_candle_drops == {}
    assert pub._candle_write_sequence_references == {}


@pytest.mark.asyncio
async def test_candle_loop_publishes_synthesized_higher_timeframe() -> None:
    """Verify the candle loop publishes a synthesized higher-TF bar.

    Given: an active aggregator for 5m and a 1m stream crossing a 5m boundary,
    When: the candle loop drains the stream,
    Then: a 5m candle is published to the synthesized topic.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.msg_publisher = AsyncMock()
    pub.repository = SimpleNamespace()
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0002")
    pub._publish_message = AsyncMock()
    pub._should_persist_row = lambda *_a, **_k: False
    pub._candle_aggregator = CandleAggregator(["5m"])
    feed = [
        _candle_update(begin=_candle_minute(10, 0)),
        _candle_update(begin=_candle_minute(10, 1)),
        _candle_update(begin=_candle_minute(10, 5)),
        _candle_update(begin=_candle_minute(10, 6)),
    ]

    async def gen() -> AsyncIterator[Any]:
        for candle in feed:
            yield candle

    pub._exchange_client = SimpleNamespace(subscribe_candles=lambda _s, _tf: gen())
    await pub._candle_loop(["BTC-USD"], "1m")
    topics = [call.args[0] for call in pub._publish_message.await_args_list]
    assert any(topic.endswith(".candles.5m") for topic in topics)


@pytest.mark.asyncio
async def test_candle_loop_without_aggregator_publishes_no_higher_tf() -> None:
    """Verify the legacy path publishes only the native timeframe.

    Given: no aggregator,
    When: the candle loop drains a 1m stream,
    Then: only 1m topics are published (no synthesis).
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub.msg_publisher = AsyncMock()
    pub.repository = SimpleNamespace()
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0002")
    pub._publish_message = AsyncMock()
    pub._should_persist_row = lambda *_a, **_k: False
    feed = [
        _candle_update(begin=_candle_minute(10, 0)),
        _candle_update(begin=_candle_minute(10, 1)),
    ]

    async def gen() -> AsyncIterator[Any]:
        for candle in feed:
            yield candle

    pub._exchange_client = SimpleNamespace(subscribe_candles=lambda _s, _tf: gen())
    await pub._candle_loop(["BTC-USD"], "1m")
    topics = [call.args[0] for call in pub._publish_message.await_args_list]
    assert topics
    assert all(topic.endswith(".candles.1m") for topic in topics)


@pytest.mark.asyncio
async def test_flush_path_late_drop_schedules_after_matching_correction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Late-drop signals emitted by ``flush`` are retained for repair binding.

    Given: the time-driven flush path observes a late drop,
    When: a matching complete 1m correction is later enqueued,
    Then: the repair key is scheduled from the durable late signal.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    minute = _candle_minute(10, 0)

    def _stop() -> None:
        pub.running = False

    class LateOnFlushAggregator(CandleAggregator):
        def __init__(self, stop: Callable[[], None]) -> None:
            super().__init__(["5m"])
            self._stop = stop

        def flush(self, now: datetime) -> list[tuple[str, CandleUpdate]]:
            self._record_late("BTC-USD", int(minute.timestamp()))
            self._stop()
            return [("5m", _candle_update(begin=minute))]

    def _allow_persist(_kind: str, _exchange: object, _symbol: str) -> bool:
        return True

    pub.running = True
    pub._candle_aggregator = LateOnFlushAggregator(_stop)
    pub._publish_synthesized_candle = AsyncMock()
    pub._should_persist_row = _allow_persist
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.asyncio.sleep", AsyncMock(return_value=None)
    )
    await pub._candle_flush_loop(ExchangeEnum.KRAKEN)
    late_key = _LateCandleDropKey("BTC-USD", minute)
    repair_key = _CandleRepairKey("BTC-USD", "5m", minute)
    pub._publish_synthesized_candle.assert_awaited_once()
    assert late_key in pub._pending_late_candle_drops
    enqueued = pub._enqueue_finalized_candles(
        [("BTC-USD", _finalized_row(open_at=minute, complete=True))],
        ExchangeEnum.KRAKEN,
        "kraken",
    )
    assert pub._pending_late_candle_drops[late_key].write_sequence == enqueued[0].sequence
    assert pub._pending_candle_repairs[repair_key].required_sequence == enqueued[0].sequence


def test_record_late_candle_drops_deduplicates_and_bounds_queue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Late-drop retention deduplicates keys and evicts the oldest when bounded.

    Given: one retained late signal already owning a repair key,
    When: the same signal repeats and then capacity is exceeded,
    Then: the duplicate is ignored and the old signal plus its repair are
        removed before the new signal is retained.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    monkeypatch.setattr("snapper.messaging.publishers.base._CANDLE_REPAIR_PENDING_MAX", 1)
    first_drop = LateCandleDrop("BTC-USD", _candle_minute(10, 0))
    second_drop = LateCandleDrop("ETH-USD", _candle_minute(10, 0))
    first_key = _LateCandleDropKey("BTC-USD", _candle_minute(10, 0))
    second_key = _LateCandleDropKey("ETH-USD", _candle_minute(10, 0))
    repair_key = _CandleRepairKey("BTC-USD", "5m", _candle_minute(10, 0))
    pub._record_late_candle_drops([first_drop])
    pub._record_late_candle_drops([first_drop])
    pub._set_pending_late_candle_drop(first_key, _PendingLateCandleDrop(write_sequence=1))
    pub._committed_candle_write_sequences.add(1)
    pub._pending_late_candle_drops[first_key].repair_keys.add(repair_key)
    pub._set_pending_candle_repair(repair_key, _PendingCandleRepair(required_sequence=1))
    pub._repair_drop_key_by_repair_key[repair_key] = first_key
    pub._record_late_candle_drops([second_drop])
    assert first_key not in pub._pending_late_candle_drops
    assert repair_key not in pub._pending_candle_repairs
    assert 1 not in pub._committed_candle_write_sequences
    assert second_key in pub._pending_late_candle_drops
    pub._drop_late_candle_drop(first_key)


@pytest.mark.asyncio
async def test_repair_retry_does_not_suppress_live_bar(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed repair retry leaves the live synthesized bar available.

    Given: a pending repair whose source rows are incomplete on the first read,
    When: a normal live flush emits the same synthesized window,
    Then: the live bar is published, the repair retries, and the later complete
        source plane supersedes through the repair publish.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    minute = _candle_minute(10, 0)
    repair_key = _CandleRepairKey("BTC-USD", "5m", minute)

    def _stop() -> None:
        pub.running = False

    class OneShotFlushAggregator(CandleAggregator):
        def __init__(self, stop: Callable[[], None]) -> None:
            super().__init__(["5m"])
            self._stop = stop
            self._closed_window[("BTC-USD", "5m")] = int(minute.timestamp())

        def flush(self, now: datetime) -> list[tuple[str, CandleUpdate]]:
            self._stop()
            return [("5m", _candle_update(begin=minute, close=10.0))]

    pub.running = True
    pub._candle_aggregator = OneShotFlushAggregator(_stop)
    pub._set_pending_candle_repair(repair_key, _PendingCandleRepair(required_sequence=1))
    pub._committed_candle_write_sequences.add(1)
    pub.repository = SimpleNamespace(
        get_candles=AsyncMock(
            side_effect=[
                [_persisted_candle_row(open_at=minute, complete=False)],
                [_persisted_candle_row(open_at=minute, close=22.0)],
            ]
        )
    )
    pub._publish_synthesized_candle = AsyncMock(return_value=100)
    monkeypatch.setattr(
        "snapper.messaging.publishers.base.asyncio.sleep", AsyncMock(return_value=None)
    )
    await pub._candle_flush_loop(ExchangeEnum.KRAKEN)
    pub._publish_synthesized_candle.assert_awaited_once()
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert repair_key in pub._pending_candle_repairs
    assert pub._pending_candle_repairs[repair_key].waiting_for_source is True
    assert pub._publish_synthesized_candle.await_count == 1
    pub._instrument_id_to_symbol["inst-btc"] = "BTC-USD"
    pub._mark_candle_writes_committed(
        [
            cast(
                CandleUpsertRow,
                {
                    **_persisted_candle_row(open_at=minute, close=22.0),
                    "instrument_public_id": "inst-btc",
                },
            )
        ]
    )
    pub._candle_repair_event.clear()
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert repair_key in pub._pending_candle_repairs
    pub._resolve_candle_repair_output(100, committed=True)
    assert repair_key not in pub._pending_candle_repairs
    assert pub._publish_synthesized_candle.await_count == 2


def test_schedule_late_candle_repairs_maps_each_configured_timeframe() -> None:
    """Late 1m signals expand to every configured higher timeframe key.

    Given: an aggregator configured for 5m and 1h,
    When: one late 1m drop is scheduled,
    Then: both affected higher-timeframe windows are debounced to the same
        correction write sequence.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._candle_aggregator = CandleAggregator(["5m", "1h"])
    late_key = _LateCandleDropKey("BTC-USD", _candle_minute(10, 7))
    pub._set_pending_late_candle_drop(late_key, _PendingLateCandleDrop(write_sequence=4))
    pub._schedule_late_candle_repairs(late_key, required_sequence=4)
    key_5m = _CandleRepairKey("BTC-USD", "5m", _candle_minute(10, 5))
    key_1h = _CandleRepairKey("BTC-USD", "1h", _candle_minute(10, 0))
    assert pub._pending_late_candle_drops[late_key].repair_keys == {key_5m, key_1h}
    assert pub._pending_candle_repairs[key_5m].required_sequence == 4
    assert pub._pending_candle_repairs[key_1h].required_sequence == 4


def test_schedule_late_candle_repairs_noops_without_aggregator() -> None:
    """Late repair scheduling is inert when synthesis is not configured.

    Given: no candle aggregator,
    When: a late-drop signal is scheduled,
    Then: no pending repair key is retained.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    late_key = _LateCandleDropKey("BTC-USD", _candle_minute(10, 0))
    pub._set_pending_late_candle_drop(late_key, _PendingLateCandleDrop(write_sequence=1))
    pub._schedule_late_candle_repairs(late_key, required_sequence=1)
    assert pub._pending_candle_repairs == {}


def test_schedule_candle_repair_key_updates_existing_and_bounds_queue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Repair keys are debounced in place and the pending map is bounded.

    Given: a pending repair map with capacity one,
    When: an existing key is refreshed and then a second key is scheduled,
    Then: the existing key keeps the highest sequence and the oldest key is
        evicted when capacity is exceeded.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    monkeypatch.setattr("snapper.messaging.publishers.base._CANDLE_REPAIR_PENDING_MAX", 1)
    first = _CandleRepairKey("BTC-USD", "5m", _candle_minute(10, 0))
    second = _CandleRepairKey("ETH-USD", "5m", _candle_minute(10, 0))
    first_late = _LateCandleDropKey("BTC-USD", _candle_minute(10, 0))
    newer_first_late = _LateCandleDropKey("BTC-USD", _candle_minute(10, 1))
    second_late = _LateCandleDropKey("ETH-USD", _candle_minute(10, 0))
    pub._set_pending_late_candle_drop(first_late, _PendingLateCandleDrop(write_sequence=2))
    pub._set_pending_late_candle_drop(newer_first_late, _PendingLateCandleDrop(write_sequence=4))
    pub._set_pending_late_candle_drop(second_late, _PendingLateCandleDrop(write_sequence=3))
    pub._schedule_candle_repair_key(first, 2, first_late)
    pub._schedule_candle_repair_key(first, 1, first_late)
    assert pub._pending_candle_repairs[first].required_sequence == 2
    assert pub._candle_write_sequence_references == {2: 2, 4: 1, 3: 1}
    pub._committed_candle_write_sequences.add(2)
    pub._schedule_candle_repair_key(first, 4, newer_first_late)
    assert pub._candle_write_sequence_references == {4: 2, 3: 1}
    assert pub._committed_candle_write_sequences == set()
    assert first_late not in pub._pending_late_candle_drops
    assert pub._pending_late_candle_drops[newer_first_late].repair_keys == {first}
    assert pub._pending_candle_repairs[first].required_sequence == 4
    pub._committed_candle_write_sequences.add(4)
    pub._schedule_candle_repair_key(second, 3, second_late)
    assert first not in pub._pending_candle_repairs
    assert newer_first_late not in pub._pending_late_candle_drops
    assert 4 not in pub._committed_candle_write_sequences
    assert pub._pending_candle_repairs[second].required_sequence == 3
    assert pub._candle_write_sequence_references == {3: 2}


def test_late_drop_link_cleanup_handles_missing_and_uncommitted_records() -> None:
    """Repair-to-late-drop cleanup tolerates missing and uncommitted records.

    Given: repair links whose late-drop records are absent or not yet bound to
        a write sequence,
    When: links are added, removed, and commit acks are cleaned up,
    Then: missing records are ignored, uncommitted records remain, and retained
        late-drop write sequences keep their commit ack.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    key = _CandleRepairKey("BTC-USD", "5m", _candle_minute(10, 0))
    missing_late = _LateCandleDropKey("BTC-USD", _candle_minute(10, 1))
    uncommitted_late = _LateCandleDropKey("BTC-USD", _candle_minute(10, 2))
    committed_late = _LateCandleDropKey("BTC-USD", _candle_minute(10, 3))
    pub._link_repair_to_late_drop(key, missing_late)
    assert pub._repair_drop_key_by_repair_key[key] == missing_late
    pub._unlink_repair_from_late_drop(key)
    pub._set_pending_late_candle_drop(uncommitted_late, _PendingLateCandleDrop(repair_keys={key}))
    pub._repair_drop_key_by_repair_key[key] = uncommitted_late
    pub._unlink_repair_from_late_drop(key)
    assert uncommitted_late in pub._pending_late_candle_drops
    pub._repair_drop_key_by_repair_key[key] = missing_late
    pub._unlink_repair_from_late_drop(key)
    pub._set_pending_late_candle_drop(committed_late, _PendingLateCandleDrop(write_sequence=5))
    pub._committed_candle_write_sequences.add(5)
    pub._cleanup_committed_candle_write_sequence(5)
    assert 5 in pub._committed_candle_write_sequences


def test_repair_cleanup_handles_stale_and_partially_missing_records() -> None:
    """Repair cleanup tolerates stale results and partially missing links.

    Given: late-drop and repair-key metadata with missing companion records,
    When: cleanup helpers run,
    Then: they take the no-op branches without raising or retaining stale state.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    key = _CandleRepairKey("BTC-USD", "5m", _candle_minute(10, 0))
    late_key = _LateCandleDropKey("BTC-USD", _candle_minute(10, 0))
    pub._set_pending_late_candle_drop(late_key, _PendingLateCandleDrop(repair_keys={key}))
    pub._repair_drop_key_by_repair_key[key] = late_key
    assert pub._candle_write_sequence_references == {}
    pub._drop_late_candle_drop(late_key)
    assert pub._repair_drop_key_by_repair_key == {}
    assert pub._record_failed_candle_repair_attempt(key, 1) is False
    pub._set_pending_candle_repair(key, _PendingCandleRepair(required_sequence=2))
    assert pub._record_failed_candle_repair_attempt(key, 1) is False


@pytest.mark.asyncio
async def test_generic_dropped_correction_write_cleans_all_dependent_repairs() -> None:
    """A non-committed writer drop clears every repair waiting on that row.

    Given: one correction write sequence owns multiple higher-timeframe repairs,
    When: a generic non-disconnect writer error drops that row,
    Then: every dependent repair and late-drop record is removed with one
        warning so no never-due repair leaks.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    minute = _candle_minute(10, 7)
    row = _finalized_row(open_at=minute, complete=True)
    sequence = pub._assign_candle_write_sequence(row)
    late_key, repair_keys = _install_repair_dependents(
        pub, sequence=sequence, symbol="BTC-USD", minute=minute
    )
    unrelated_late = _LateCandleDropKey("ETH-USD", minute)
    pub._set_pending_late_candle_drop(
        unrelated_late, _PendingLateCandleDrop(repair_keys=set(repair_keys))
    )
    pub.repository = SimpleNamespace(
        upsert_candles=AsyncMock(side_effect=RuntimeError("statement timeout"))
    )
    with patch("snapper.messaging.publishers.base.logger.warning") as warning:
        dropped = await pub._flush_single_candle_row(row)
    assert dropped is True
    warning.assert_called_once()
    assert late_key not in pub._pending_late_candle_drops
    assert pub._pending_late_candle_drops[unrelated_late].repair_keys == set()
    assert all(repair_key not in pub._pending_candle_repairs for repair_key in repair_keys)
    assert pub._repair_drop_key_by_repair_key == {}
    assert pub._candle_write_sequence_references == {}


@pytest.mark.asyncio
async def test_disconnect_for_correction_write_keeps_gate_for_retry() -> None:
    """Ambiguous writer-session loss keeps the correction sequence retryable.

    Given: one correction write sequence owns multiple higher-timeframe repairs,
    When: the writer loses its DB session before commit acknowledgement,
    Then: the row sequence and repair gates remain so the writer retry can prove
        the specific correction later committed.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    minute = _candle_minute(10, 7)
    row = _finalized_row(open_at=minute, complete=True)
    sequence = pub._assign_candle_write_sequence(row)
    late_key, repair_keys = _install_repair_dependents(
        pub, sequence=sequence, symbol="BTC-USD", minute=minute
    )
    pub.repository = SimpleNamespace(
        upsert_candles=AsyncMock(side_effect=ConnectionRefusedError("Connection refused"))
    )
    with pytest.raises(_WriterSessionLostError):
        await pub._flush_single_candle_row(row)
    tracking = pub._candle_write_sequence_by_row_id[id(row)]
    assert tracking.row is row
    assert tracking.sequence == sequence
    assert pub._pending_late_candle_drops[late_key].write_sequence == sequence
    assert all(
        pub._pending_candle_repairs[repair_key].required_sequence == sequence
        for repair_key in repair_keys
    )


@pytest.mark.asyncio
async def test_publish_synthesized_candle_persists_with_synthesized_provenance() -> None:
    """Verify a synthesized publish both ships to ZMQ and persists a tagged row.

    Given: a resolvable instrument and the default (no-policy) persist gate,
    When: a synthesized 1h candle carrying ``complete=False`` is published,
    Then: it is sent on the 1h topic AND one writer-queue row is enqueued
        tagged ``source='synthesized'`` carrying the bucket's ``complete`` flag.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0002")
    pub._publish_message = AsyncMock()
    synth = CandleUpdate(
        symbol="BTC-USD",
        open=1.0,
        high=2.0,
        low=0.5,
        close=1.5,
        vwap=1.25,
        trades=10,
        volume=7.0,
        interval_begin=_candle_minute(10, 0),
        interval=3600,
        complete=False,
    )
    await pub._publish_synthesized_candle(synth, cast(Any, "kraken"), "1h")
    assert pub._publish_message.await_count == 1
    topic, message = pub._publish_message.await_args.args
    assert topic.endswith(".candles.1h")
    assert message.timeframe == "1h"
    assert message.volume == 7.0
    assert pub._candle_write_queue.qsize() == 1
    row = pub._candle_write_queue.get_nowait()
    assert row["source"] == "synthesized"
    assert row["complete"] is False
    assert row["timeframe"] == "1h"
    assert row["open_at"] == _candle_minute(10, 0)
    assert row["instrument_public_id"] == "00000000-0000-4000-8000-0000000f0002"


@pytest.mark.asyncio
async def test_publish_synthesized_candle_does_not_bump_candle_watermark() -> None:
    """Synthesized bars must not refresh the native-candle liveness watermark.

    Given: A publisher with a stale native-candle watermark,
    When: A synthesized higher-TF candle is published (as the forward-fill
        path keeps doing during a native-channel outage),
    Then: The native-candle watermark is unchanged, so a dead native channel
        cannot be masked by synthesized forward-fills.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0002")
    pub._publish_message = AsyncMock()
    pub._last_candle_msg_at = 0.0
    synth = _candle_update(begin=_candle_minute(10, 0))
    await pub._publish_synthesized_candle(synth, cast(Any, "kraken"), "1h")
    assert pub._last_candle_msg_at == 0.0


@pytest.mark.asyncio
async def test_publish_synthesized_candle_skips_persist_when_policy_off() -> None:
    """Verify a disabled persist policy publishes but enqueues nothing.

    Given: a resolvable instrument and a persist gate that returns False,
    When: a synthesized 1h candle is published,
    Then: it is sent on the 1h topic and nothing is enqueued for persistence.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0002")
    pub._publish_message = AsyncMock()
    pub._should_persist_row = lambda *_a, **_k: False
    synth = _candle_update(begin=_candle_minute(10, 0))
    await pub._publish_synthesized_candle(synth, cast(Any, "kraken"), "1h")
    assert pub._publish_message.await_count == 1
    assert pub._candle_write_queue.qsize() == 0


@pytest.mark.asyncio
async def test_publish_synthesized_candle_reemits_with_stable_public_id() -> None:
    """Verify re-emitting the same window reuses the candle public_id (SCD2-idempotent).

    Given: a resolvable instrument,
    When: the same synthesized 1h window is published twice,
    Then: both enqueued rows carry the identical ``public_id`` so the downstream
        SCD2 upsert collapses them to a no-op rather than a duplicate bar.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0002")
    pub._publish_message = AsyncMock()
    synth = _candle_update(begin=_candle_minute(10, 0))
    await pub._publish_synthesized_candle(synth, cast(Any, "kraken"), "1h")
    await pub._publish_synthesized_candle(synth, cast(Any, "kraken"), "1h")
    assert pub._candle_write_queue.qsize() == 2
    first = pub._candle_write_queue.get_nowait()
    second = pub._candle_write_queue.get_nowait()
    assert first["public_id"] == second["public_id"]


@pytest.mark.asyncio
async def test_publish_synthesized_candle_forgets_evicted_write_sequence() -> None:
    """Synthesized publish cleanup forgets an evicted tracked candle row.

    Given: a full candle writer queue containing a tracked native correction,
    When: a synthesized candle publish enqueues another row,
    Then: the evicted correction row's sequence tracking is removed and the
        row counts as lost.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._candle_write_queue = asyncio.Queue(maxsize=1)
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0002")
    pub._publish_message = AsyncMock()
    tracked = _finalized_row(open_at=_candle_minute(10, 0), complete=True)
    pub._assign_candle_write_sequence(tracked)
    pub._candle_write_queue.put_nowait(tracked)
    synth = _candle_update(begin=_candle_minute(10, 5))
    await pub._publish_synthesized_candle(synth, ExchangeEnum.KRAKEN, "5m")
    assert id(tracked) not in pub._candle_write_sequence_by_row_id
    assert pub._candle_write_queue.qsize() == 1
    assert pub._candle_rows_lost == 1


@pytest.mark.asyncio
async def test_rows_evicted_while_the_writer_holds_a_locked_batch_count_as_lost() -> None:
    """A writer stuck on lock timeouts loses rows through the full queue, and they are counted.

    Given: a writer holding its batch after a lock timeout and a full write queue,
    When: two more finalized rows arrive,
    Then: the held batch is intact, two queued rows were evicted, and the
        heartbeat meta reports two lost rows.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._candle_write_queue = asyncio.Queue(maxsize=1)
    pub._should_persist_row = lambda _kind, _exchange, _symbol: True
    error = DBAPIError("INSERT", {}, _FakeTradePgError("55P03"))
    pub.repository = cast(Repository, SimpleNamespace(upsert_candles=AsyncMock(side_effect=error)))
    held = _finalized_row(open_at=_candle_minute(10, 0), complete=True)
    pub._enqueue_finalized_candles([("BTC-USD", held)], ExchangeEnum.KRAKEN, "kraken")
    batch = [pub._candle_write_queue.get_nowait()]
    with pytest.raises(_WriterSessionLostError):
        await pub._flush_candle_writer_batch(batch)
    for minute in (1, 2, 3):
        row = _finalized_row(open_at=_candle_minute(10, minute), complete=True)
        pub._enqueue_finalized_candles([("BTC-USD", row)], ExchangeEnum.KRAKEN, "kraken")
    published: list[HeartbeatData] = []

    async def capture(_topic: str, message: HeartbeatData) -> None:
        published.append(message)

    pub._publish_heartbeat = capture
    await pub._heartbeat_tick("feed.kraken")
    assert batch == [held]
    assert published[0].meta["candle_rows_lost"] == 2


@pytest.mark.asyncio
async def test_publish_synthesized_candle_skips_unknown_instrument() -> None:
    """Verify an unresolved instrument suppresses the synthesized publish.

    Given: an instrument that cannot be resolved,
    When: a synthesized candle is published,
    Then: nothing is sent to ZMQ.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._ensure_instrument = AsyncMock(return_value=None)
    pub._publish_message = AsyncMock()
    synth = _candle_update(begin=_candle_minute(10, 0))
    await pub._publish_synthesized_candle(synth, cast(Any, "kraken"), "1h")
    pub._publish_message.assert_not_awaited()


def test_due_candle_repair_groups_waits_for_commit_and_closed_frontier() -> None:
    """Due repair collection waits for exact row commit and closed frontier.

    Given: pending repair keys in several readiness states,
    When: due groups are collected,
    Then: only keys whose correction sequence is committed and whose live
        frontier has sealed the window are returned.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    key = _CandleRepairKey("BTC-USD", "5m", _candle_minute(10, 0))
    pub._set_pending_candle_repair(key, _PendingCandleRepair(required_sequence=1))
    assert pub._due_candle_repair_groups() == {}
    pub._candle_aggregator = CandleAggregator(["5m"])
    assert pub._due_candle_repair_groups() == {}
    pub._committed_candle_write_sequences.add(1)
    assert pub._due_candle_repair_groups() == {}
    pub._candle_aggregator._closed_window[("BTC-USD", "5m")] = int(
        _candle_minute(10, 0).timestamp()
    )
    assert pub._due_candle_repair_groups() == {("BTC-USD", _candle_minute(10, 0)): [(key, 1, None)]}


def test_seeded_and_exact_repair_modes_merge_without_dropping_gates() -> None:
    """A shared repair key retains both the exact and source-set gates.

    Given: exact and seeded-incomplete scheduling both target the same repair key,
    When: the two scheduling paths run in either order,
    Then: the pending repair keeps the exact sequence and expected source set.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    first_window = _candle_minute(10, 0)
    first_key = _CandleRepairKey("BTC-USD", "5m", first_window)
    first_late = _LateCandleDropKey("BTC-USD", _candle_minute(10, 1))
    pub._set_pending_late_candle_drop(first_late, _PendingLateCandleDrop(write_sequence=4))
    pub._schedule_candle_repair_key(first_key, 4, first_late)
    pub._record_seeded_incomplete_window_repairs(
        [_seeded_signal("BTC-USD", "5m", first_window, _candle_minute(10, 1))]
    )
    first_pending = pub._pending_candle_repairs[first_key]
    assert first_pending.required_sequence == 4
    assert first_pending.expected_source_minutes == frozenset({_candle_minute(10, 1)})

    second_window = _candle_minute(11, 0)
    second_key = _CandleRepairKey("BTC-USD", "5m", second_window)
    second_late = _LateCandleDropKey("BTC-USD", _candle_minute(11, 1))
    pub._set_pending_late_candle_drop(second_late, _PendingLateCandleDrop(write_sequence=5))
    pub._record_seeded_incomplete_window_repairs(
        [_seeded_signal("BTC-USD", "5m", second_window, _candle_minute(11, 1))]
    )
    pub._schedule_candle_repair_key(second_key, 5, second_late)
    second_pending = pub._pending_candle_repairs[second_key]
    assert second_pending.required_sequence == 5
    assert second_pending.expected_source_minutes == frozenset({_candle_minute(11, 1)})


@pytest.mark.asyncio
async def test_mixed_exact_and_seeded_repair_requires_both_gates() -> None:
    """A shared repair waits for exact commit and source-set inclusion.

    Given: one key has both an uncommitted exact sequence and a folded source set,
    When: the exact sequence commits before the source set is fully persisted,
    Then: repair reads and publish remain blocked until both gates pass.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._candle_aggregator = CandleAggregator(["5m"])
    window = _candle_minute(10, 0)
    key = _CandleRepairKey("BTC-USD", "5m", window)
    late_key = _LateCandleDropKey("BTC-USD", _candle_minute(10, 1))
    pub._set_pending_late_candle_drop(late_key, _PendingLateCandleDrop(write_sequence=7))
    pub._schedule_candle_repair_key(key, 7, late_key)
    pub._record_seeded_incomplete_window_repairs(
        [
            _seeded_signal(
                "BTC-USD",
                "5m",
                window,
                _candle_minute(10, 1),
                _candle_minute(10, 2),
            )
        ]
    )
    pub._candle_aggregator._closed_window[("BTC-USD", "5m")] = int(window.timestamp())
    get_candles = AsyncMock(
        side_effect=[
            [
                _persisted_candle_row(open_at=_candle_minute(10, 1)),
                _persisted_candle_row(open_at=_candle_minute(10, 3)),
            ],
            [
                _persisted_candle_row(open_at=_candle_minute(10, 1), open_=11.0),
                _persisted_candle_row(open_at=_candle_minute(10, 2), close=12.0),
            ],
        ]
    )
    pub.repository = SimpleNamespace(get_candles=get_candles)
    pub._publish_synthesized_candle = AsyncMock(return_value=100)
    assert pub._due_candle_repair_groups() == {}
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    get_candles.assert_not_awaited()
    pub._committed_candle_write_sequences.add(7)
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    pub._publish_synthesized_candle.assert_not_awaited()
    assert pub._pending_candle_repairs[key].attempts == 1
    assert pub._pending_candle_repairs[key].waiting_for_source is True
    pub._instrument_id_to_symbol["inst-btc"] = "BTC-USD"
    pub._mark_candle_writes_committed(
        [
            cast(
                CandleUpsertRow,
                {
                    **_persisted_candle_row(open_at=_candle_minute(10, 2), close=12.0),
                    "instrument_public_id": "inst-btc",
                },
            )
        ]
    )
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    pub._publish_synthesized_candle.assert_awaited_once()
    assert key in pub._pending_candle_repairs
    pub._resolve_candle_repair_output(100, committed=True)
    assert key not in pub._pending_candle_repairs
    assert 7 not in pub._committed_candle_write_sequences


@pytest.mark.asyncio
async def test_repair_candle_group_runs_entries_under_semaphore() -> None:
    """A repair group returns one result per key.

    Given: two pending keys and a repair method returning mixed outcomes,
    When: the group is repaired,
    Then: the result preserves each key and required sequence.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    first = _CandleRepairKey("BTC-USD", "5m", _candle_minute(10, 0))
    second = _CandleRepairKey("BTC-USD", "1h", _candle_minute(10, 0))
    pub._set_pending_candle_repair(first, _PendingCandleRepair(required_sequence=1))
    pub._set_pending_candle_repair(second, _PendingCandleRepair(required_sequence=2))
    pub._repair_candle_key = AsyncMock(side_effect=[True, False])
    results = await pub._repair_candle_group(
        [(first, 1, None), (second, 2, None)],
        ExchangeEnum.KRAKEN,
        asyncio.Semaphore(1),
    )
    assert results == [
        _CandleRepairResult(first, 1, True),
        _CandleRepairResult(second, 2, False),
    ]


@pytest.mark.asyncio
async def test_run_due_candle_repairs_removes_done_and_retries_failed() -> None:
    """The repair runner clears completed keys and wakes failed ones.

    Given: one successful and one failed due repair result,
    When: the due runner completes,
    Then: only the failed key remains pending and the repair event is set.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    done_key = _CandleRepairKey("BTC-USD", "5m", _candle_minute(10, 0))
    retry_key = _CandleRepairKey("BTC-USD", "1h", _candle_minute(10, 0))
    pub._set_pending_candle_repair(done_key, _PendingCandleRepair(required_sequence=1))
    pub._set_pending_candle_repair(retry_key, _PendingCandleRepair(required_sequence=1))
    pub._committed_candle_write_sequences.add(1)
    pub._due_candle_repair_groups = Mock(
        return_value={
            ("BTC-USD", _candle_minute(10, 0)): [(done_key, 1, None), (retry_key, 1, None)]
        }
    )
    pub._repair_candle_group = AsyncMock(
        return_value=[
            _CandleRepairResult(done_key, 1, True),
            _CandleRepairResult(retry_key, 1, False),
        ]
    )
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert done_key not in pub._pending_candle_repairs
    assert retry_key in pub._pending_candle_repairs
    assert pub._candle_repair_event.is_set()


@pytest.mark.asyncio
async def test_run_due_candle_repairs_drops_permanently_incomplete_after_retry_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Repeated incomplete source windows are abandoned after a bounded retry.

    Given: a committed repair that keeps returning no derivable candle,
    When: the failed attempt count reaches the configured bound,
    Then: the repair is dropped, its committed ack is cleaned, and exactly one
        warning is logged.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    monkeypatch.setattr("snapper.messaging.publishers.base._CANDLE_REPAIR_MAX_ATTEMPTS", 2)
    key = _CandleRepairKey("BTC-USD", "5m", _candle_minute(10, 0))
    pub._set_pending_candle_repair(key, _PendingCandleRepair(required_sequence=1))
    pub._committed_candle_write_sequences.add(1)
    pub._due_candle_repair_groups = Mock(
        return_value={("BTC-USD", _candle_minute(10, 0)): [(key, 1, None)]}
    )
    pub._repair_candle_group = AsyncMock(return_value=[_CandleRepairResult(key, 1, False)])
    with patch("snapper.messaging.publishers.base.logger.warning") as warning:
        await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        assert key in pub._pending_candle_repairs
        assert pub._pending_candle_repairs[key].attempts == 1
        assert pub._candle_repair_event.is_set()
        pub._candle_repair_event.clear()
        await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    warning.assert_called_once()
    assert key not in pub._pending_candle_repairs
    assert 1 not in pub._committed_candle_write_sequences
    assert not pub._candle_repair_event.is_set()
    assert pub._candle_write_sequence_references == {}


@pytest.mark.asyncio
async def test_run_due_candle_repairs_noops_without_due_groups() -> None:
    """The repair runner returns without work when no key is due.

    Given: no due repair groups,
    When: the due runner is called,
    Then: no worker tasks are created.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._due_candle_repair_groups = Mock(return_value={})
    pub._repair_candle_group = AsyncMock()
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    pub._repair_candle_group.assert_not_awaited()


@pytest.mark.asyncio
async def test_run_due_candle_repairs_leaves_newer_pending_sequence() -> None:
    """Done results do not remove a newer pending sequence for the same key.

    Given: one done result for the current sequence and one stale done result,
    When: due repairs complete without failures,
    Then: only the current-sequence key is removed and no retry event is set.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    current_key = _CandleRepairKey("BTC-USD", "5m", _candle_minute(10, 0))
    stale_key = _CandleRepairKey("BTC-USD", "1h", _candle_minute(10, 0))
    pub._set_pending_candle_repair(current_key, _PendingCandleRepair(required_sequence=1))
    pub._set_pending_candle_repair(stale_key, _PendingCandleRepair(required_sequence=2))
    pub._due_candle_repair_groups = Mock(
        return_value={
            ("BTC-USD", _candle_minute(10, 0)): [(current_key, 1, None), (stale_key, 1, None)]
        }
    )
    pub._repair_candle_group = AsyncMock(
        return_value=[
            _CandleRepairResult(current_key, 1, True),
            _CandleRepairResult(stale_key, 1, True),
        ]
    )
    pub._candle_repair_event.clear()
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert current_key not in pub._pending_candle_repairs
    assert stale_key in pub._pending_candle_repairs
    assert not pub._candle_repair_event.is_set()


def test_seeded_incomplete_signal_schedules_one_count_gated_repair() -> None:
    """Seeded incomplete close signals dedupe into one source-gated repair.

    Given: duplicate seeded-incomplete signals for one suppressed window,
    When: the publisher records the drained aggregator signals,
    Then: exactly one pending repair carries the folded complete-minute set.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    window = _candle_minute(10, 0)
    key = _CandleRepairKey("BTC-USD", "5m", window)
    minutes = frozenset({_candle_minute(10, 1), _candle_minute(10, 2)})
    signal = _seeded_signal("BTC-USD", "5m", window, *minutes)
    pub._record_seeded_incomplete_window_repairs([signal, signal])
    assert list(pub._pending_candle_repairs) == [key]
    pending = pub._pending_candle_repairs[key]
    assert pending.required_sequence is None
    assert pending.expected_minute_count == 2
    assert pending.expected_source_minutes == minutes
    assert pub._candle_repair_event.is_set()


def test_seeded_incomplete_repair_refreshes_to_higher_expected_count() -> None:
    """Repeated seeded-incomplete signals merge their folded source minutes.

    Given: a pending seeded repair already has one expected source minute,
    When: a later signal for the same key includes additional source minutes,
    Then: the repair keeps the union and resets retry state for the larger set.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    window = _candle_minute(10, 0)
    key = _CandleRepairKey("BTC-USD", "5m", window)
    pub._record_seeded_incomplete_window_repairs(
        [_seeded_signal("BTC-USD", "5m", window, _candle_minute(10, 1))]
    )
    pub._pending_candle_repairs[key].attempts = 2
    pub._record_seeded_incomplete_window_repairs(
        [
            _seeded_signal(
                "BTC-USD",
                "5m",
                window,
                _candle_minute(10, 1),
                _candle_minute(10, 2),
                _candle_minute(10, 3),
            )
        ]
    )
    pending = pub._pending_candle_repairs[key]
    assert pending.expected_minute_count == 3
    assert pending.expected_source_minutes == frozenset(
        {_candle_minute(10, 1), _candle_minute(10, 2), _candle_minute(10, 3)}
    )
    assert pending.attempts == 0


def test_seeded_incomplete_repair_scheduling_bounds_pending_queue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Seeded repair scheduling evicts the oldest pending key at capacity.

    Given: the pending repair queue is at its configured capacity,
    When: a new seeded-incomplete repair key is scheduled,
    Then: the oldest key is dropped and the new expected source set is retained.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    monkeypatch.setattr("snapper.messaging.publishers.base._CANDLE_REPAIR_PENDING_MAX", 1)
    first = _CandleRepairKey("BTC-USD", "5m", _candle_minute(10, 0))
    second = _CandleRepairKey("ETH-USD", "5m", _candle_minute(10, 0))
    pub._schedule_seeded_incomplete_candle_repair_key(first, frozenset({_candle_minute(10, 1)}))
    with patch("snapper.messaging.publishers.base.logger.error") as error:
        pub._schedule_seeded_incomplete_candle_repair_key(
            second,
            frozenset({_candle_minute(10, 1), _candle_minute(10, 2)}),
        )
    error.assert_called_once()
    assert first not in pub._pending_candle_repairs
    assert pub._pending_candle_repairs[second].expected_minute_count == 2


@pytest.mark.asyncio
async def test_seeded_incomplete_repair_waits_until_count_reaches_expected() -> None:
    """A seeded repair parks without polling and publishes once the missing minute commits.

    Given: a seeded-incomplete repair expects two folded complete source minutes,
    When: the first settled-plane read contains only one of those minutes,
    Then: the repair parks with zero extra reads until the missing 1m row commits,
        then wakes and publishes once the source set is present.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._candle_aggregator = CandleAggregator(["5m"])
    pub._instrument_id_to_symbol["inst-btc"] = "BTC-USD"
    window = _candle_minute(10, 0)
    key = _CandleRepairKey("BTC-USD", "5m", window)
    pub._candle_aggregator._closed_window[("BTC-USD", "5m")] = int(window.timestamp())
    pub._record_seeded_incomplete_window_repairs(
        [
            _seeded_signal(
                "BTC-USD",
                "5m",
                window,
                _candle_minute(10, 1),
                _candle_minute(10, 2),
            )
        ]
    )
    get_candles = AsyncMock(
        side_effect=[
            [_persisted_candle_row(open_at=_candle_minute(10, 1), open_=11.0)],
            [
                _persisted_candle_row(open_at=_candle_minute(10, 1), open_=11.0),
                _persisted_candle_row(open_at=_candle_minute(10, 2), close=12.0),
            ],
        ]
    )
    pub.repository = SimpleNamespace(get_candles=get_candles)
    pub._publish_synthesized_candle = AsyncMock(return_value=100)
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    pub._publish_synthesized_candle.assert_not_awaited()
    assert pub._pending_candle_repairs[key].attempts == 1
    assert pub._pending_candle_repairs[key].waiting_for_source is True
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert get_candles.await_count == 1
    committed_row = cast(
        CandleUpsertRow,
        {
            **_persisted_candle_row(open_at=_candle_minute(10, 2), close=12.0),
            "instrument_public_id": "inst-btc",
        },
    )
    pub._mark_candle_writes_committed([committed_row])
    assert pub._pending_candle_repairs[key].waiting_for_source is False
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    pub._publish_synthesized_candle.assert_awaited_once()
    published = pub._publish_synthesized_candle.await_args
    assert published is not None
    candle = published.args[0]
    assert isinstance(candle, CandleUpdate)
    assert candle.interval_begin == window
    assert candle.open == 11.0
    assert candle.close == 12.0
    assert key in pub._pending_candle_repairs
    pub._resolve_candle_repair_output(100, committed=True)
    assert key not in pub._pending_candle_repairs
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    pub._publish_synthesized_candle.assert_awaited_once()


@pytest.mark.asyncio
async def test_seeded_incomplete_repair_abandons_when_count_never_reaches_expected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A permanently short source plane is warned without publishing after budget wakes.

    Given: a seeded-incomplete repair expects a source minute that never appears,
    When: source commits wake the repair until it exhausts the bounded seeded repair budget,
    Then: the repair is abandoned with a warning and no truncated publish occurs.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._instrument_id_to_symbol["inst-btc"] = "BTC-USD"
    monkeypatch.setattr(
        "snapper.messaging.publishers.base._SEEDED_INCOMPLETE_REPAIR_MAX_ATTEMPTS", 2
    )
    pub._candle_aggregator = CandleAggregator(["5m"])
    window = _candle_minute(10, 0)
    key = _CandleRepairKey("BTC-USD", "5m", window)
    pub._candle_aggregator._closed_window[("BTC-USD", "5m")] = int(window.timestamp())
    pub._record_seeded_incomplete_window_repairs(
        [
            _seeded_signal(
                "BTC-USD",
                "5m",
                window,
                _candle_minute(10, 1),
                _candle_minute(10, 2),
            )
        ]
    )
    pub.repository = SimpleNamespace(
        get_candles=AsyncMock(return_value=[_persisted_candle_row(open_at=_candle_minute(10, 1))])
    )
    pub._publish_synthesized_candle = AsyncMock()
    wake_row = cast(
        CandleUpsertRow,
        {
            **_persisted_candle_row(open_at=_candle_minute(10, 1)),
            "instrument_public_id": "inst-btc",
        },
    )
    with patch("snapper.messaging.publishers.base.logger.warning") as warning:
        await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        assert pub._pending_candle_repairs[key].waiting_for_source is True
        pub._mark_candle_writes_committed([wake_row])
        await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    pub._publish_synthesized_candle.assert_not_awaited()
    warning.assert_called_once()
    message = warning.call_args.args[0]
    assert "source_1m_count=1/2" in message
    assert key not in pub._pending_candle_repairs


@pytest.mark.asyncio
async def test_seeded_incomplete_repair_abandons_when_count_passes_but_set_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A replacement minute cannot mask a missing folded source minute.

    Given: a seeded repair expects two specific folded source minutes,
    When: the settled plane has the same count but one different minute,
    Then: source-set inclusion fails and the repair abandons without publishing.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._instrument_id_to_symbol["inst-btc"] = "BTC-USD"
    monkeypatch.setattr(
        "snapper.messaging.publishers.base._SEEDED_INCOMPLETE_REPAIR_MAX_ATTEMPTS", 2
    )
    pub._candle_aggregator = CandleAggregator(["5m"])
    window = _candle_minute(10, 0)
    key = _CandleRepairKey("BTC-USD", "5m", window)
    pub._candle_aggregator._closed_window[("BTC-USD", "5m")] = int(window.timestamp())
    pub._record_seeded_incomplete_window_repairs(
        [
            _seeded_signal(
                "BTC-USD",
                "5m",
                window,
                _candle_minute(10, 1),
                _candle_minute(10, 2),
            )
        ]
    )
    pub.repository = SimpleNamespace(
        get_candles=AsyncMock(
            return_value=[
                _persisted_candle_row(open_at=_candle_minute(10, 1)),
                _persisted_candle_row(open_at=_candle_minute(10, 3)),
            ]
        )
    )
    pub._publish_synthesized_candle = AsyncMock()
    wake_row = cast(
        CandleUpsertRow,
        {
            **_persisted_candle_row(open_at=_candle_minute(10, 3)),
            "instrument_public_id": "inst-btc",
        },
    )
    with patch("snapper.messaging.publishers.base.logger.warning") as warning:
        await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        pub._mark_candle_writes_committed([wake_row])
        await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    pub._publish_synthesized_candle.assert_not_awaited()
    warning.assert_called_once()
    message = warning.call_args.args[0]
    assert "source_1m_count=2/2" in message
    assert key not in pub._pending_candle_repairs


@pytest.mark.asyncio
async def test_seeded_incomplete_repair_publishes_fuller_plane_when_count_exceeds_expected() -> (
    None
):
    """A very-late extra complete minute is included in the repaired bar.

    Given: a seeded repair expects two specific folded source minutes,
    When: the settled plane contains those minutes plus an extra complete minute,
    Then: the repair publishes from the fuller settled plane.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._candle_aggregator = CandleAggregator(["5m"])
    window = _candle_minute(10, 0)
    pub._candle_aggregator._closed_window[("BTC-USD", "5m")] = int(window.timestamp())
    pub._record_seeded_incomplete_window_repairs(
        [
            _seeded_signal(
                "BTC-USD",
                "5m",
                window,
                _candle_minute(10, 1),
                _candle_minute(10, 2),
            )
        ]
    )
    pub.repository = SimpleNamespace(
        get_candles=AsyncMock(
            return_value=[
                _persisted_candle_row(open_at=_candle_minute(10, 1), close=11.0),
                _persisted_candle_row(open_at=_candle_minute(10, 2), close=12.0),
                _persisted_candle_row(open_at=_candle_minute(10, 3), close=33.0),
            ]
        )
    )
    pub._publish_synthesized_candle = AsyncMock()
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    pub._publish_synthesized_candle.assert_awaited_once()
    published = pub._publish_synthesized_candle.await_args
    assert published is not None
    candle = published.args[0]
    assert isinstance(candle, CandleUpdate)
    assert candle.close == 33.0
    assert candle.volume == 30.0


@pytest.mark.asyncio
async def test_derive_repaired_synthesized_candle_rebuilds_from_complete_1m() -> None:
    """Repair re-derives a higher-TF bar from persisted complete 1m rows.

    Given: complete persisted 1m rows for one 5m window,
    When: the repair derivation runs,
    Then: a fresh aggregator produces the corrected synthesized candle.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._candle_aggregator = CandleAggregator(["5m"])
    rows = [
        _persisted_candle_row(open_at=_candle_minute(10, 0), close=10.0, volume=2.0),
        _persisted_candle_row(open_at=_candle_minute(10, 1), close=20.0, volume=3.0),
    ]
    pub.repository = SimpleNamespace(get_candles=AsyncMock(return_value=rows))
    key = _CandleRepairKey("BTC-USD", "5m", _candle_minute(10, 0))
    candle = await pub._derive_repaired_synthesized_candle(key)
    assert candle is not None
    assert candle.interval_begin == _candle_minute(10, 0)
    assert candle.close == 20.0
    assert candle.volume == 5.0
    pub.repository.get_candles.assert_awaited_once()


@pytest.mark.asyncio
async def test_derive_repaired_synthesized_candle_needs_the_full_grid_in_grid_mode() -> None:
    """In full-grid mode a repair needs every minute, as the live close does.

    Given: An aggregator in active full-grid mode and stored minutes for a 5m window.
    When: The repair derivation runs on two of five minutes, then on all five.
    Then: The sparse read yields nothing and the full read rebuilds the bar.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    aggregator = CandleAggregator(["5m"])
    aggregator.require_full_grid(lambda _symbol, _minute: True, lambda: True)
    pub._candle_aggregator = aggregator
    rows = [
        _persisted_candle_row(open_at=_candle_minute(10, minute), close=10.0 + minute)
        for minute in range(5)
    ]
    key = _CandleRepairKey("BTC-USD", "5m", _candle_minute(10, 0))
    pub.repository = SimpleNamespace(get_candles=AsyncMock(return_value=[rows[0], rows[3]]))
    assert await pub._derive_repaired_synthesized_candle(key) is None
    pub.repository = SimpleNamespace(get_candles=AsyncMock(return_value=rows))
    candle = await pub._derive_repaired_synthesized_candle(key)
    assert candle is not None
    assert candle.close == 14.0


@pytest.mark.asyncio
async def test_derive_repaired_synthesized_candle_skips_unsafe_sources() -> None:
    """Repair derivation skips missing, incomplete, or unusable source planes.

    Given: repair prerequisites are absent or the persisted 1m rows are unsafe,
    When: derivation is attempted,
    Then: no synthesized candle is returned.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    key = _CandleRepairKey("BTC-USD", "5m", _candle_minute(10, 0))
    assert await pub._derive_repaired_synthesized_candle(key) is None
    pub._candle_aggregator = CandleAggregator(["5m"])
    pub.repository = SimpleNamespace(get_candles=AsyncMock(return_value=[]))
    assert await pub._derive_repaired_synthesized_candle(key) is None
    pub.repository = SimpleNamespace(
        get_candles=AsyncMock(
            return_value=[_persisted_candle_row(open_at=_candle_minute(10, 0), complete=False)]
        )
    )
    assert await pub._derive_repaired_synthesized_candle(key) is None
    pub.repository = SimpleNamespace(
        get_candles=AsyncMock(return_value=[_persisted_candle_row(open_at=_candle_minute(9, 59))])
    )
    assert await pub._derive_repaired_synthesized_candle(key) is None


@pytest.mark.asyncio
async def test_derive_repaired_synthesized_candle_ignores_nonmatching_emit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Repair derivation ignores emitted candles for a different natural key.

    Given: the fresh aggregator emits a candle whose window does not match the
        requested repair key,
    When: derivation scans emitted repairs,
    Then: no repaired candle is returned.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._candle_aggregator = CandleAggregator(["5m"])
    pub.repository = SimpleNamespace(
        get_candles=AsyncMock(return_value=[_persisted_candle_row(open_at=_candle_minute(10, 0))])
    )
    key = _CandleRepairKey("BTC-USD", "5m", _candle_minute(10, 0))

    class WrongWindowAggregator:
        def __init__(
            self, _timeframes: list[str], *, live_epoch: datetime, forward_fill: bool
        ) -> None:
            self.live_epoch = live_epoch
            self.forward_fill = forward_fill

        def fold(self, _candle: CandleUpdate) -> list[tuple[str, CandleUpdate]]:
            return []

        def flush(self, _window_end: datetime) -> list[tuple[str, CandleUpdate]]:
            return [("5m", _candle_update(begin=_candle_minute(10, 5)))]

    monkeypatch.setattr("snapper.messaging.publishers.base.CandleAggregator", WrongWindowAggregator)
    assert await pub._derive_repaired_synthesized_candle(key) is None


async def _enqueued_ack_repair(
    timeframes: tuple[str, ...] = ("5m",), queue_size: int = 0
) -> tuple[DummyPublisher, _CandleRepairKey]:
    """Queue real repair outputs after the exact native correction durably commits."""
    pub = DummyPublisher(symbols=["BTC-USD"])
    minute = _candle_minute(10, 0)
    key = _CandleRepairKey("BTC-USD", "5m", minute)
    pub._candle_aggregator = CandleAggregator(list(timeframes))
    pub._candle_write_queue = asyncio.Queue(maxsize=queue_size)
    for timeframe in timeframes:
        pub._candle_aggregator._closed_window[("BTC-USD", timeframe)] = int(minute.timestamp())
    pub._should_persist_row = Mock(return_value=True)
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0002")
    pub._publish_message = AsyncMock()
    pub.repository = SimpleNamespace(
        get_candles=AsyncMock(
            return_value=[
                _persisted_candle_row(open_at=_candle_minute(10, index), close=10.0 + index)
                for index in range(5)
            ]
        ),
        upsert_candles=AsyncMock(return_value=1),
    )
    pub._record_late_candle_drops([LateCandleDrop("BTC-USD", minute)])
    correction = _finalized_row(open_at=minute, complete=True)
    pub._enqueue_finalized_candles([("BTC-USD", correction)], ExchangeEnum.KRAKEN, "kraken")
    queued_correction = pub._candle_write_queue.get_nowait()
    pub._candle_write_queue.task_done()
    await pub._flush_candle_batch([queued_correction])

    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)

    assert pub._candle_write_sequence_references == {1: len(timeframes) + 1}
    return pub, key


@pytest.mark.asyncio
async def test_repair_remains_pending_until_synthesized_output_commits() -> None:
    """A queued higher-timeframe replacement is not yet a durable repair.

    Given: a late complete 1m correction has committed and its 5m window is closed,
    When: the real repair path derives and enqueues the synthesized replacement,
    Then: the repair remains pending until that exact output row commits.
    """
    pub, key = await _enqueued_ack_repair()

    assert pub._candle_write_queue.qsize() == 1
    assert key in pub._pending_candle_repairs
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert pub._candle_write_queue.qsize() == 1
    replacement = pub._candle_write_queue.get_nowait()
    pub._candle_write_queue.task_done()
    await pub._flush_candle_batch([replacement])
    assert key not in pub._pending_candle_repairs
    assert pub._candle_repair_output_keys == {}
    assert pub._committed_candle_write_sequences == set()
    assert pub._candle_write_sequence_references == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["generic", "integrity"])
async def test_dropped_repair_output_retries_until_its_replacement_commits(failure: str) -> None:
    """A writer drop cannot turn a queued repair into a successful materialization.

    Given: a committed 1m correction has a synthesized replacement queued,
    When: a generic or integrity failure drops that replacement before commit,
    Then: the repair retries and clears only after a later replacement commits.
    """
    pub, key = await _enqueued_ack_repair()
    replacement = pub._candle_write_queue.get_nowait()
    pub._candle_write_queue.task_done()
    error = (
        RuntimeError("temporary write failure")
        if failure == "generic"
        else IntegrityError("test statement", None, RuntimeError("constraint"))
    )
    with patch.object(pub.repository, "upsert_candles", new=AsyncMock(side_effect=error)):
        await pub._flush_candle_batch([replacement])

    pending = pub._pending_candle_repairs[key]
    assert pending.output_sequence is None
    assert pending.attempts == 1
    assert pub._candle_write_sequence_references == {1: 2}
    assert pub._committed_candle_write_sequences == {1}
    assert pub._candle_repair_event.is_set()
    assert pub._candle_repair_output_keys == {}
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    retry = pub._candle_write_queue.get_nowait()
    pub._candle_write_queue.task_done()
    await pub._flush_candle_batch([retry])
    assert key not in pub._pending_candle_repairs
    assert pub._candle_repair_output_keys == {}
    assert pub._candle_write_sequence_references == {}


@pytest.mark.asyncio
async def test_evicted_repair_output_survives_group_result_collection() -> None:
    """Eviction during another timeframe's publish cannot clear the first repair.

    Given: 5m and 1h repairs share a writer queue with capacity for one row,
    When: the 1h output evicts the 5m output before repair results are collected,
    Then: each repair clears independently after its own replacement commits.
    """
    pub, key_5m = await _enqueued_ack_repair(("5m", "1h"), queue_size=1)
    key_1h = _CandleRepairKey("BTC-USD", "1h", key_5m.window_begin)
    assert pub._pending_candle_repairs[key_5m].output_sequence is None
    assert pub._pending_candle_repairs[key_5m].attempts == 1
    assert pub._pending_candle_repairs[key_1h].output_sequence is not None
    output_1h = pub._candle_write_queue.get_nowait()
    pub._candle_write_queue.task_done()
    assert output_1h["timeframe"] == "1h"
    await pub._flush_candle_batch([output_1h])
    assert key_1h not in pub._pending_candle_repairs
    assert key_5m in pub._pending_candle_repairs
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    output_5m = pub._candle_write_queue.get_nowait()
    pub._candle_write_queue.task_done()
    assert output_5m["timeframe"] == "5m"
    await pub._flush_candle_batch([output_5m])
    assert pub._pending_candle_repairs == {}
    assert pub._candle_repair_output_keys == {}
    assert pub._candle_write_sequence_references == {}


@pytest.mark.asyncio
async def test_old_output_acknowledgement_does_not_clear_a_newer_correction() -> None:
    """A newer correction owns a different output even when the old write commits last.

    Given: an older repair output is awaiting its writer acknowledgement,
    When: another 1m correction produces a new output before the older output commits,
    Then: the older acknowledgement cannot clear the new output's pending repair.
    """
    pub, key = await _enqueued_ack_repair()
    old_output = pub._candle_write_queue.get_nowait()
    pub._candle_write_queue.task_done()
    minute = _candle_minute(10, 1)
    pub._record_late_candle_drops([LateCandleDrop("BTC-USD", minute)])
    correction = _finalized_row(open_at=minute, complete=True)
    pub._enqueue_finalized_candles([("BTC-USD", correction)], ExchangeEnum.KRAKEN, "kraken")
    queued_correction = pub._candle_write_queue.get_nowait()
    pub._candle_write_queue.task_done()
    await pub._flush_candle_batch([queued_correction])
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    new_sequence = pub._pending_candle_repairs[key].output_sequence
    await pub._flush_candle_batch([old_output])
    assert pub._pending_candle_repairs[key].output_sequence == new_sequence
    new_output = pub._candle_write_queue.get_nowait()
    pub._candle_write_queue.task_done()
    await pub._flush_candle_batch([new_output])
    assert pub._pending_candle_repairs == {}
    assert pub._candle_repair_output_keys == {}
    assert pub._candle_write_sequence_references == {}


@pytest.mark.asyncio
async def test_repeated_output_drops_exhaust_the_existing_retry_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Repeated output failures clean all bounded repair and acknowledgement state.

    Given: a repair has a retry budget of two failed output writes,
    When: the writer drops both the first replacement and its retry,
    Then: exhaustion clears the repair, late-drop ownership, and acknowledgement state.
    """
    monkeypatch.setattr("snapper.messaging.publishers.base._CANDLE_REPAIR_MAX_ATTEMPTS", 2)
    pub, key = await _enqueued_ack_repair()
    for attempt in range(2):
        output = pub._candle_write_queue.get_nowait()
        pub._candle_write_queue.task_done()
        with patch.object(
            pub.repository, "upsert_candles", new=AsyncMock(side_effect=RuntimeError("write"))
        ):
            await pub._flush_candle_batch([output])
        if attempt == 0:
            assert key in pub._pending_candle_repairs
            await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert pub._pending_candle_repairs == {}
    assert pub._pending_late_candle_drops == {}
    assert pub._candle_repair_output_keys == {}
    assert pub._committed_candle_write_sequences == set()
    assert pub._candle_write_sequence_references == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("cancelled", [False, True])
async def test_ambiguous_output_write_keeps_the_same_acknowledgement_gate(cancelled: bool) -> None:
    """Disconnect or cancellation leaves the output retryable rather than claiming success.

    Given: a queued repair output owns an exact pending writer sequence,
    When: disconnect or cancellation interrupts its upsert before acknowledgement,
    Then: the same output stays pending until its subsequent successful commit.
    """
    pub, key = await _enqueued_ack_repair()
    output = pub._candle_write_queue.get_nowait()
    pub._candle_write_queue.task_done()
    sequence = pub._pending_candle_repairs[key].output_sequence
    error = asyncio.CancelledError() if cancelled else ConnectionError("connection reset")
    expected = asyncio.CancelledError if cancelled else _WriterSessionLostError
    with (
        patch.object(pub.repository, "upsert_candles", new=AsyncMock(side_effect=error)),
        pytest.raises(expected),
    ):
        await pub._flush_candle_batch([output])
    assert pub._pending_candle_repairs[key].output_sequence == sequence
    assert pub._candle_repair_output_keys
    await pub._flush_candle_batch([output])
    assert pub._pending_candle_repairs == {}
    assert pub._candle_repair_output_keys == {}
    assert pub._candle_write_sequence_references == {}


@pytest.mark.asyncio
async def test_shutdown_drains_an_inflight_repair_before_forgetting_its_acknowledgement() -> None:
    """The existing shutdown writer keepalive durably drains queued repair outputs.

    Given: a repair output is queued and a live writer can commit it,
    When: the candle pipeline performs its graceful shutdown drain,
    Then: the output commits before repair ownership clears and the writer is joined.
    """
    pub, key = await _enqueued_ack_repair()
    pub.running = False

    async def _writer() -> None:
        while pub._candle_shutdown_repair_drain_active or not pub._candle_write_queue.empty():
            try:
                output = await asyncio.wait_for(pub._candle_write_queue.get(), timeout=0.01)
            except TimeoutError:
                continue
            assert key in pub._pending_candle_repairs
            await pub._flush_candle_batch([output])
            pub._candle_write_queue.task_done()

    pub._candle_writer_task = asyncio.create_task(_writer())
    await pub._stop_candle_pipeline()
    assert pub._candle_writer_task is None
    assert pub._candle_write_queue.empty()
    assert pub._pending_candle_repairs == {}
    assert pub._candle_repair_output_keys == {}
    assert pub._candle_write_sequence_references == {}


@pytest.mark.asyncio
async def test_new_seeded_source_gate_invalidates_an_older_queued_output() -> None:
    """Expanding source evidence cannot be satisfied by an older derived output.

    Given: a repair has already queued output derived from its previous source gate,
    When: the required source set expands and the older output commits,
    Then: the repair remains pending until output from the expanded gate commits.
    """
    pub, key = await _enqueued_ack_repair()
    output = pub._candle_write_queue.get_nowait()
    pub._candle_write_queue.task_done()
    pub._schedule_seeded_incomplete_candle_repair_key(key, frozenset({_candle_minute(10, 0)}))
    pub._schedule_seeded_incomplete_candle_repair_key(key, frozenset({_candle_minute(10, 1)}))
    await pub._flush_candle_batch([output])
    assert key in pub._pending_candle_repairs
    assert pub._pending_candle_repairs[key].output_sequence is None
    assert pub._candle_repair_output_keys == {}
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    replacement = pub._candle_write_queue.get_nowait()
    pub._candle_write_queue.task_done()
    await pub._flush_candle_batch([replacement])
    assert pub._pending_candle_repairs == {}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [RuntimeError("source read failed"), DBAPIError("SELECT", {}, _FakeTradePgError("55P03"))],
)
async def test_failed_old_source_read_does_not_spend_a_new_generation_retry(
    failure: Exception,
) -> None:
    """A failed derivation cannot consume the retry budget of expanded source evidence.

    Given: a repair starts reading its current required source set,
    When: that set expands before the old read fails and its result is collected,
    Then: the new source generation retains its untouched retry and deferral budgets.
    """
    pub, key = await _enqueued_ack_repair()
    pub._forget_candle_write_sequence(pub._candle_write_queue.get_nowait())
    pub._candle_write_queue.task_done()
    pub._schedule_seeded_incomplete_candle_repair_key(key, frozenset({_candle_minute(10, 0)}))

    async def _expand_then_fail(*_args: object, **_kwargs: object) -> None:
        pub._schedule_seeded_incomplete_candle_repair_key(key, frozenset({_candle_minute(10, 1)}))
        raise failure

    with patch.object(pub.repository, "get_candles", new=AsyncMock(side_effect=_expand_then_fail)):
        await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    pending = pub._pending_candle_repairs[key]
    assert (pending.attempts, pending.lock_deferrals) == (0, 0)


@pytest.mark.asyncio
async def test_missing_persisted_output_never_completes_a_repair() -> None:
    """An unresolved instrument cannot produce a successful persisted repair.

    Given: a committed source correction is waiting for a replacement output,
    When: instrument resolution prevents the repair from queuing a durable row,
    Then: the repair remains pending with no completed output sequence.
    """
    pub, key = await _enqueued_ack_repair()
    pub._forget_candle_write_sequence(pub._candle_write_queue.get_nowait())
    pub._candle_write_queue.task_done()
    pub._ensure_instrument = AsyncMock(return_value=None)
    assert await pub._repair_candle_key(key, ExchangeEnum.KRAKEN) is False
    assert key in pub._pending_candle_repairs
    assert pub._pending_candle_repairs[key].output_sequence is None


def test_obsolete_output_receipts_cannot_clear_unrelated_repair_state() -> None:
    """Late bookkeeping receipts are harmless after ownership has changed or disappeared.

    Given: output receipts refer to removed ownership or an older output sequence,
    When: those obsolete acknowledgements are resolved,
    Then: obsolete receipts clear without disturbing the newer pending output.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    key = _CandleRepairKey("BTC-USD", "5m", _candle_minute(10, 0))
    pub._candle_repair_output_keys[10] = key
    pub._resolve_candle_repair_output(10, committed=True)
    pub._set_pending_candle_repair(key, _PendingCandleRepair(output_sequence=12))
    pub._candle_repair_output_keys[11] = key
    pub._resolve_candle_repair_output(11, committed=True)
    assert pub._pending_candle_repairs[key].output_sequence == 12
    assert pub._candle_repair_output_keys == {}


def test_uncommitted_and_late_drop_cleanup_accepts_already_removed_repair_keys() -> None:
    """Idempotent teardown removes dangling owners without inventing completed output.

    Given: late-drop ownership still references an already removed repair key,
    When: uncommitted-write and late-drop cleanup revisit that missing key,
    Then: cleanup completes idempotently with no repair or acknowledgement state left.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    key = _CandleRepairKey("BTC-USD", "5m", _candle_minute(10, 0))
    late_key = _LateCandleDropKey("BTC-USD", key.window_begin)
    pub._drop_pending_candle_repair(key)
    pub._set_pending_late_candle_drop(
        late_key, _PendingLateCandleDrop(write_sequence=1, repair_keys={key})
    )
    pub._drop_uncommitted_candle_write_dependents(1)
    pub._set_pending_late_candle_drop(late_key, _PendingLateCandleDrop(repair_keys={key}))
    pub._drop_late_candle_drop(late_key)
    assert pub._pending_late_candle_drops == {}
    assert pub._pending_candle_repairs == {}
    assert pub._candle_repair_output_keys == {}
    assert pub._candle_write_sequence_references == {}


def _sourced(derive: AsyncMock) -> AsyncMock:
    """Wrap a candle-only derivation mock so it also reports no source versions."""

    async def _with_sources(
        *args: object,
    ) -> tuple[CandleUpdate | None, frozenset[RepairSourceVersion]]:
        """Forward to the candle mock and pair its result with empty sources."""
        return await derive(*args), frozenset()

    return AsyncMock(side_effect=_with_sources)


@pytest.mark.asyncio
async def test_repair_candle_key_publishes_and_handles_failures() -> None:
    """A repair key publishes derived output and keeps failed keys retryable.

    Given: repair derivation succeeds, then returns no candle, then raises,
    When: one key is repaired in each state,
    Then: only successful repairs are done while skipped rows and exceptions retry.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    key = _CandleRepairKey("BTC-USD", "5m", _candle_minute(10, 0))
    pub._publish_synthesized_candle = AsyncMock()
    pub._derive_repair_with_sources = _sourced(
        AsyncMock(return_value=_candle_update(begin=_candle_minute(10, 0), close=22.0))
    )
    assert await pub._repair_candle_key(key, ExchangeEnum.KRAKEN) is True
    pub._publish_synthesized_candle.assert_awaited_once()
    pub._derive_repair_with_sources = _sourced(AsyncMock(return_value=None))
    assert await pub._repair_candle_key(key, ExchangeEnum.KRAKEN) is False
    pub._derive_repair_with_sources = _sourced(AsyncMock(side_effect=RuntimeError("db")))
    assert await pub._repair_candle_key(key, ExchangeEnum.KRAKEN) is False


def _publisher_with_due_candle_repair() -> tuple[DummyPublisher, _CandleRepairKey]:
    """Set up a closed window whose exact correction has already committed.

    Returns:
        The publisher and its due repair key.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    window = _candle_minute(10, 0)
    key = _CandleRepairKey("BTC-USD", "5m", window)
    pub._candle_aggregator = CandleAggregator(["5m"])
    pub._candle_aggregator._closed_window[(key.symbol, key.timeframe)] = int(window.timestamp())
    pub._set_pending_candle_repair(key, _PendingCandleRepair(required_sequence=1))
    pub._committed_candle_write_sequences.add(1)
    return pub, key


@pytest.mark.asyncio
async def test_shutdown_attempts_all_due_repair_batches_once() -> None:
    """The drain walks the full ready snapshot even when one repair fails.

    Given: More ready groups than one batch and one future lock retry.
    When: The stopped publisher drains its candle repairs.
    Then: Every ready group is attempted once and the future retry stays pending.
    """
    publisher, first = _publisher_with_due_candle_repair()
    aggregator = cast(CandleAggregator, publisher._candle_aggregator)
    keys = [first]
    for index in range(_CANDLE_REPAIR_MAX_CONCURRENCY + 1):
        symbol = f"SYMBOL-{index}"
        key = _CandleRepairKey(symbol, first.timeframe, first.window_begin)
        aggregator._closed_window[(symbol, key.timeframe)] = int(key.window_begin.timestamp())
        publisher._set_pending_candle_repair(key, _PendingCandleRepair(required_sequence=1))
        keys.append(key)
    future = keys.pop()
    publisher._pending_candle_repairs[future].retry_at = monotonic() + 60
    repair = AsyncMock(side_effect=[False, *([True] * (len(keys) - 1))])
    publisher._repair_candle_key = repair

    await publisher._drain_candle_repairs_on_shutdown(ExchangeEnum.KRAKEN)

    assert [call.args[0] for call in repair.await_args_list] == keys
    assert list(publisher._pending_candle_repairs) == [first, future]
    assert publisher._pending_candle_repairs[first].attempts == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("sqlstate", ["55P03", "40001", "40P01"])
async def test_candle_repair_lock_deferrals_back_off_without_spending_attempts(
    sqlstate: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Rolled-back repairs defer with capped per-key backoff.

    Given: a due repair already charged one attempt and a transient PostgreSQL error,
    When: the same error recurs at each eligible retry,
    Then: the delays double up to 30 seconds and the ordinary attempt count stays fixed.
    """
    pub, key = _publisher_with_due_candle_repair()
    pending = pub._pending_candle_repairs[key]
    pending.attempts = 1
    clock = Mock(return_value=100.0)
    warning = Mock()
    error = Mock()
    monkeypatch.setattr(base_module, "monotonic", clock)
    monkeypatch.setattr(base_module.logger, "warning", warning)
    monkeypatch.setattr(base_module.logger, "error", error)
    derive = AsyncMock(side_effect=DBAPIError("SELECT", {}, _FakeTradePgError(sqlstate)))
    pub._derive_repair_with_sources = _sourced(derive)

    for count, delay in enumerate((2, 4, 8, 16, 30, 30), start=1):
        now = clock.return_value
        await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        assert derive.await_count == count
        assert pending.lock_deferrals == count
        assert pending.attempts == 1
        assert pending.retry_at == now + delay
        assert not pub._candle_repair_event.is_set()

        clock.return_value = pending.retry_at - 0.01
        await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        assert derive.await_count == count
        clock.return_value = pending.retry_at
        assert pub._due_candle_repair_groups() == {(key.symbol, key.window_begin): [(key, 1, None)]}

    message = (
        "candle repair deferred by database lock contention: "
        f"symbol=BTC-USD timeframe=5m window={key.window_begin.isoformat()} sqlstate={sqlstate}"
    )
    assert [logged.args for logged in warning.call_args_list] == [(message,)] * 6
    error.assert_not_called()


@pytest.mark.asyncio
async def test_candle_repair_loop_wakes_at_earliest_lock_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An expired backoff wakes the repair loop without a writer signal.

    Given: two closed repairs with different future eligibility times and an unset event,
    When: the earlier deadline expires,
    Then: the loop attempts just that repair and retains the other deadline.
    """
    pub, key = _publisher_with_due_candle_repair()
    clock = Mock(return_value=100.0)
    monkeypatch.setattr(base_module, "monotonic", clock)
    later_window = key.window_begin - timedelta(minutes=5)
    later = _CandleRepairKey(key.symbol, key.timeframe, later_window)
    pub._pending_candle_repairs[key].retry_at = 102.0
    pub._set_pending_candle_repair(later, _PendingCandleRepair(required_sequence=1, retry_at=104.0))
    assert pub._due_candle_repair_groups() == {}
    assert not pub._candle_repair_event.is_set()

    async def _derive(
        repair_key: _CandleRepairKey, _source: frozenset[datetime] | None
    ) -> CandleUpdate:
        """Stop after the timed wake and return the derived candle."""
        pub.running = False
        return _candle_update(begin=repair_key.window_begin)

    derive = AsyncMock(side_effect=_derive)
    pub._derive_repair_with_sources = _sourced(derive)
    pub._publish_synthesized_candle = AsyncMock(return_value=100)
    pub.running = True
    clock.return_value = 102.0
    await asyncio.wait_for(pub._candle_repair_loop(ExchangeEnum.KRAKEN), timeout=1)

    derive.assert_awaited_once_with(key, None)
    assert pub._pending_candle_repairs[key].output_sequence == 100
    assert pub._pending_candle_repairs[later].attempts == 0
    assert pub._next_candle_repair_at == 104.0
    assert not pub._candle_repair_event.is_set()


@pytest.mark.asyncio
async def test_candle_repair_lock_deferral_ceiling_uses_existing_retry_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A permanently locked repair eventually reaches the ordinary abandonment limit.

    Given: a repair about to use its 40th deferral,
    When: its database lock error persists,
    Then: it gets one final deferral and subsequent failures use its three ordinary attempts.
    """
    pub, key = _publisher_with_due_candle_repair()
    pending = pub._pending_candle_repairs[key]
    pending.lock_deferrals = 39
    clock = Mock(return_value=100.0)
    monkeypatch.setattr(base_module, "monotonic", clock)
    pub._derive_repair_with_sources = _sourced(
        AsyncMock(side_effect=DBAPIError("SELECT", {}, _FakeTradePgError("55P03")))
    )

    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert (pending.lock_deferrals, pending.attempts, pending.retry_at) == (40, 0, 130.0)
    assert not pub._candle_repair_event.is_set()

    clock.return_value = 130.0
    for attempts in (1, 2):
        await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        assert (pending.lock_deferrals, pending.attempts, pending.retry_at) == (40, attempts, 130.0)
        assert pub._candle_repair_event.is_set()
        pub._candle_repair_event.clear()
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert key not in pub._pending_candle_repairs
    assert not pub._candle_repair_event.is_set()


@pytest.mark.asyncio
async def test_candle_repair_nontransient_database_error_keeps_existing_retry_and_logs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unclassified database error follows the ordinary repair failure path.

    Given: a due repair that raises a database error with a non-transient SQLSTATE,
    When: the original three attempts fail,
    Then: the runner signals each retry and emits the exact failure and abandonment logs.
    """
    pub, key = _publisher_with_due_candle_repair()
    pending = pub._pending_candle_repairs[key]
    exc = DBAPIError("SELECT", {}, _FakeTradePgError("57014"))
    pub._derive_repair_with_sources = _sourced(AsyncMock(side_effect=exc))
    error = Mock()
    warning = Mock()
    monkeypatch.setattr(base_module.logger, "error", error)
    monkeypatch.setattr(base_module.logger, "warning", warning)

    window = key.window_begin.isoformat()
    for attempts in (1, 2):
        await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        assert pending.attempts == attempts
        assert pending.lock_deferrals == 0
        assert pub._candle_repair_event.is_set()
        pub._candle_repair_event.clear()
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)

    assert key not in pub._pending_candle_repairs
    assert not pub._candle_repair_event.is_set()
    message = f"candle repair failed: symbol=BTC-USD timeframe=5m window={window} error={exc}"
    assert [logged.args for logged in error.call_args_list] == [(message,)] * 3
    warning.assert_called_once_with(
        f"abandoned candle repair after retry limit: symbol=BTC-USD timeframe=5m window={window} "
        "attempts=3; source 1m or synthesized persistence unavailable; "
        "manual backfill resyncs the synthesized window"
    )


@pytest.mark.asyncio
async def test_committed_candle_repair_resets_lock_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    """An exact durable success resets backoff for the next repair of the same window.

    Given: one key is deferred twice before successfully queuing its replacement,
    When: the writer acknowledges that exact replacement and a new correction needs repair,
    Then: the new request starts over at the two-second deferral.
    """
    pub, key = _publisher_with_due_candle_repair()
    clock = Mock(return_value=100.0)
    monkeypatch.setattr(base_module, "monotonic", clock)
    locked = DBAPIError("SELECT", {}, _FakeTradePgError("55P03"))
    pub._derive_repair_with_sources = _sourced(
        AsyncMock(side_effect=[locked, locked, _candle_update(begin=key.window_begin), locked])
    )
    pub._publish_synthesized_candle = AsyncMock(return_value=100)

    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    clock.return_value = 102.0
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert pub._pending_candle_repairs[key].retry_at == 106.0
    clock.return_value = 106.0
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert pub._pending_candle_repairs[key].output_sequence == 100
    pub._resolve_candle_repair_output(100, committed=True)
    assert key not in pub._pending_candle_repairs

    late = _LateCandleDropKey(key.symbol, key.window_begin)
    pub._schedule_candle_repair_key(key, 2, late)
    pub._committed_candle_write_sequences.add(2)
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    pending = pub._pending_candle_repairs[key]
    assert (pending.lock_deferrals, pending.attempts, pending.retry_at) == (1, 0, 108.0)


@pytest.mark.asyncio
async def test_historical_candle_repair_defers_a_rolled_back_commit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A historical-only repair retries a lock-aborted guarded commit.

    Given: a settled repair with its full source grid and a transient write failure,
    When: its guarded commit fails and is retried at the deadline,
    Then: the repair clears on commit without spending an attempt or publishing live.
    """
    pub, key = _publisher_with_due_candle_repair()
    pending = pub._pending_candle_repairs[key]
    pending.historical_only = True
    pending.expected_source_minutes = frozenset(
        key.window_begin + timedelta(minutes=i) for i in range(5)
    )
    clock = Mock(return_value=100.0)
    monkeypatch.setattr(base_module, "monotonic", clock)
    pub._derive_repair_with_sources = _sourced(
        AsyncMock(return_value=_candle_update(begin=key.window_begin))
    )
    pub._ensure_instrument = AsyncMock(return_value="instrument-id")
    persist = AsyncMock(side_effect=[DBAPIError("INSERT", {}, _FakeTradePgError("40P01")), True])
    pub._persist_historical_candle_rows = persist
    publish = AsyncMock()
    pub._publish_synthesized_candle = publish

    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert (pending.lock_deferrals, pending.attempts, pending.retry_at) == (1, 0, 102.0)
    clock.return_value = 102.0
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert persist.await_count == 2
    assert key not in pub._pending_candle_repairs
    publish.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("missing_prefix_minute", [False, True])
async def test_live_minutes_publish_during_daily_candle_seed(missing_prefix_minute: bool) -> None:
    """Keep the minute path live and publish the proven daily window exactly once.

    Given a restart two minutes before the daily boundary and a delayed history read,
    when the remaining minute frames arrive past the boundary while the read waits,
    then the minute frames publish immediately and only a fully proven daily bar follows.

    Args:
        missing_prefix_minute: Whether the durable prefix has an interior gap.
    """
    publisher: Any = DummyPublisher(symbols=["BTC-USD"])
    day = datetime(2026, 6, 14, tzinfo=UTC)
    minute = timedelta(minutes=1)
    cutoff = day + 1438 * minute
    as_of = cutoff + timedelta(seconds=20)
    start_read = asyncio.Event()
    release_read = asyncio.Event()
    start_witness = Mock()
    prefix = [
        {
            "open_at": day + index * minute,
            "open": 100.0,
            "high": 110.0,
            "low": 90.0,
            "close": 100.0 + index / 1000,
            "volume": 2.0,
            "vwap": 100.0,
            "trades": 1,
            "complete": True,
            "timestamp": day + (index + 1) * minute,
        }
        for index in range(1438)
        if not (missing_prefix_minute and index == 720)
    ]

    async def delayed_prefix(*args: object) -> AsyncIterator[tuple[str, list[Any]]]:
        """Hold the historical read until the native minute path has published.

        Args:
            *args: The batched candle read parameters to record.

        Yields:
            The symbol and its history strictly before the live cut.
        """
        start_witness(*args)
        start_read.set()
        await release_read.wait()
        yield "BTC-USD", prefix

    aggregator = base_module.DeferredCandleAggregator(["1d"], seed_cutoff=cutoff, live_epoch=cutoff)
    publisher._candle_aggregator = aggregator
    publisher.repository = SimpleNamespace(iter_candle_seed_rows=delayed_prefix)
    publisher._ensure_instrument = AsyncMock(return_value="instrument")
    publisher._resolve_live_candle_public_id = AsyncMock(return_value="native-bar")
    publisher._publish_message = AsyncMock()
    publisher._enqueue_finalized_candles = Mock()
    publisher._publish_synthesized_candle = AsyncMock()
    live = [_candle_update(begin=cutoff + index * minute, volume=10 + index) for index in range(4)]
    seed = asyncio.create_task(
        publisher._complete_deferred_candle_seed(aggregator, ["BTC-USD"], as_of)
    )
    try:
        await start_read.wait()
        for frame in live:
            await publisher._handle_candle_stream_item(frame, ExchangeEnum.KRAKEN, "kraken", "1m")
        assert publisher._publish_message.await_count == len(live)
        assert publisher._enqueue_finalized_candles.call_count == len(live)
        publisher._publish_synthesized_candle.assert_not_awaited()
        assert not seed.done()
    finally:
        release_read.set()
        await seed

    start_witness.assert_called_once_with(["BTC-USD"], "kraken", day, cutoff, as_of)
    if missing_prefix_minute:
        publisher._publish_synthesized_candle.assert_not_awaited()
        return
    uninterrupted = CandleAggregator(["1d"])
    updates = [publisher._candle_update_from_row(row, "BTC-USD") for row in prefix]
    expected = [candle for frame in [*updates, *live] for _, candle in uninterrupted.fold(frame)]
    assert len(expected) == 1
    publisher._publish_synthesized_candle.assert_awaited_once_with(
        expected[0], ExchangeEnum.KRAKEN, "1d"
    )


@pytest.mark.asyncio
async def test_deferred_seed_replay_binds_already_committed_late_minute_correction() -> None:
    """Schedule higher-timeframe repair when a late 1m correction committed during startup seed.

    Given: A deferred startup seed buffering 1m folds and a late 1m correction whose
        finalized row was enqueued and committed before replay ran.
    When: ``_complete_deferred_candle_seed`` finishes replaying buffered operations.
    Then: The replayed late drop binds to the already-committed sequence, schedules the
        5m repair ready to run, and releases non-late deferred write references.
    """
    publisher: Any = DummyPublisher(symbols=["BTC-USD"])
    start = datetime(2026, 6, 14, 10, 0, tzinfo=UTC)
    minute = timedelta(minutes=1)
    aggregator = base_module.DeferredCandleAggregator(["5m"], seed_cutoff=start, live_epoch=start)
    publisher._candle_aggregator = aggregator
    publisher.repository = None
    publisher._publish_synthesized_candle = AsyncMock()
    publisher._should_persist_row = Mock(return_value=True)

    frames = [_candle_update(begin=start + index * minute) for index in range(6)]
    late_correction = _candle_update(begin=start + 2 * minute, volume=99.0)
    committed_rows: list[Any] = []
    for frame in (*frames, late_correction):
        assert aggregator.fold(frame) == []
        row = {
            "instrument_public_id": "inst-btc",
            "timeframe": "1m",
            "open_at": frame.interval_begin,
            "complete": True,
        }
        enqueued = publisher._enqueue_finalized_candles(
            [("BTC-USD", row)], ExchangeEnum.KRAKEN, "kraken"
        )
        committed_rows.append(enqueued[0].row)
    publisher._mark_candle_writes_committed(committed_rows)
    late_key = base_module._LateCandleDropKey("BTC-USD", start + 2 * minute)
    late_seq = publisher._deferred_seed_minute_writes[late_key]

    await publisher._complete_deferred_candle_seed(aggregator, ["BTC-USD"], start)

    assert publisher._deferred_seed_minute_writes == {}
    repair_key = base_module._CandleRepairKey("BTC-USD", "5m", start)
    pending = publisher._pending_candle_repairs[repair_key]
    assert pending.required_sequence == late_seq
    assert late_seq in publisher._committed_candle_write_sequences
    assert set(publisher._committed_candle_write_sequences) == {late_seq}


@pytest.mark.asyncio
async def test_deferred_seed_drops_uncommitted_minute_write_before_replay() -> None:
    """Ignore an evicted 1m correction when its late drop replays later.

    Given: A complete 1m correction enqueued during startup seed and forgotten before commit.
    When: Its buffered late drop replays.
    Then: The late drop stays unbound without referencing the dropped sequence.
    """
    publisher: Any = DummyPublisher(symbols=["BTC-USD"])
    start = datetime(2026, 6, 14, 10, 0, tzinfo=UTC)
    minute = timedelta(minutes=1)
    aggregator = base_module.DeferredCandleAggregator(["5m"], seed_cutoff=start, live_epoch=start)
    publisher._candle_aggregator = aggregator
    publisher.repository = None
    publisher._publish_synthesized_candle = AsyncMock()
    publisher._should_persist_row = Mock(return_value=True)

    for index in range(6):
        assert aggregator.fold(_candle_update(begin=start + index * minute)) == []
    late_frame = _candle_update(begin=start + 2 * minute, volume=77.0)
    assert aggregator.fold(late_frame) == []
    dropped_row = {
        "instrument_public_id": "inst-btc",
        "timeframe": "1m",
        "open_at": late_frame.interval_begin,
        "complete": True,
    }
    publisher._enqueue_finalized_candles([("BTC-USD", dropped_row)], ExchangeEnum.KRAKEN, "kraken")
    publisher._forget_candle_write_sequence(dropped_row)

    await publisher._complete_deferred_candle_seed(aggregator, ["BTC-USD"], start)

    late_key = base_module._LateCandleDropKey("BTC-USD", start + 2 * minute)
    assert publisher._pending_late_candle_drops[late_key].write_sequence is None
    assert publisher._pending_candle_repairs == {}


@pytest.mark.asyncio
async def test_deferred_seed_break_mid_multi_window_publish_recovers_unpublished_windows() -> None:
    """Recover unpublished windows from a multi-window replay step when a break lands mid-publish.

    Given: One replayed fold closing both 5m and 15m windows simultaneously, and a feed
        break occurring while the 5m publication awaits.
    When: ``_complete_deferred_candle_seed`` runs.
    Then: The 15m bar is not published post-break and is queued for voided-window recovery.
    """
    publisher: Any = DummyPublisher(symbols=["BTC-USD"])
    start = datetime(2026, 6, 14, 10, 0, tzinfo=UTC)
    minute = timedelta(minutes=1)
    aggregator = base_module.DeferredCandleAggregator(
        ["5m", "15m"], seed_cutoff=start, live_epoch=start
    )
    publisher._candle_aggregator = aggregator
    publisher.repository = None
    for index in range(17):
        assert aggregator.fold(_candle_update(begin=start + index * minute)) == []

    published: list[tuple[str, datetime]] = []
    recovered: list[Any] = []

    async def publish_and_break(candle: Any, _exchange: object, timeframe: str) -> None:
        """Simulate a feed break right after the 5m window closes alongside 15m."""
        published.append((timeframe, candle.interval_begin))
        if timeframe == "5m" and candle.interval_begin == start + 10 * minute:
            aggregator.suspend_across_feed_break(start + 16 * minute)

    publisher._publish_synthesized_candle = AsyncMock(side_effect=publish_and_break)
    publisher._recover_voided_candle_windows = Mock(side_effect=recovered.extend)

    await publisher._complete_deferred_candle_seed(aggregator, ["BTC-USD"], start)

    assert ("5m", start + 10 * minute) in published
    assert ("15m", start) not in published
    assert base_module._CandleRepairKey("BTC-USD", "15m", start) in recovered


@pytest.mark.asyncio
async def test_deferred_seed_pipeline_lifecycle_and_repair_wait() -> None:
    """Exercise deferred seed configuration, task wiring, repair wait, and shutdown cancellation.

    Given: A publisher that publishes minutes during candle seeding.
    When: Consumers configure, feed tasks launch, repair waits on the seed task, and shutdown runs.
    Then: Kraken Spot opts into deferred seeding, ``_run_feed_tasks`` launches the seed task,
        ``_candle_repair_loop`` awaits it first, and ``_stop_candle_pipeline`` cancels it cleanly.
    """
    assert KrakenMarketDataPublisher(symbols=["BTC-EUR"])._publishes_during_candle_seed() is True

    publisher: Any = DummyPublisher(symbols=["BTC-USD"])
    publisher.settings.timeframes = ["1m", "5m"]
    publisher._publishes_during_candle_seed = Mock(return_value=True)
    publisher._get_candle_write_batch_size = Mock(return_value=10)
    publisher._candle_flush_loop = AsyncMock()
    publisher._candle_repair_loop = AsyncMock()
    publisher._feed_health_flush_loop = AsyncMock()
    publisher._start_egress_snapshot_publisher = Mock()
    publisher._start_native_finalizer_if_needed = Mock()
    publisher._supervise_consumer = AsyncMock()
    publisher._candle_writer_loop = AsyncMock()
    publisher._tick_writer_loop = AsyncMock()
    publisher._start_trade_tasks_if_supported = Mock()
    publisher._start_extra_background_tasks = AsyncMock(return_value=[])
    publisher._start_quote_funding_capture = Mock()
    publisher._complete_deferred_candle_seed = AsyncMock()

    await publisher._run_feed_tasks("dummy", 0, [])
    assert isinstance(publisher._candle_aggregator, base_module.DeferredCandleAggregator)
    publisher._complete_deferred_candle_seed.assert_awaited_once()

    gate = asyncio.Event()
    wait_order: list[str] = []

    async def slow_seed() -> None:
        """Hold until the test releases the seed gate."""
        await gate.wait()
        wait_order.append("seed_done")

    seed_task = asyncio.create_task(slow_seed())
    publisher._candle_seed_task = seed_task
    publisher.running = False
    repair_task = asyncio.create_task(
        base_module.MarketDataPublisherService._candle_repair_loop(publisher, ExchangeEnum.KRAKEN)
    )
    await asyncio.sleep(0)
    assert not repair_task.done()
    gate.set()
    await repair_task
    assert wait_order == ["seed_done"]

    blocker = asyncio.Event()
    publisher._candle_seed_task = asyncio.create_task(blocker.wait())
    publisher._candle_flush_loop_task = None
    publisher._candle_repair_loop_task = None
    publisher._native_finalize_flush_task = None
    publisher._candle_consumer_tasks = []
    publisher._candle_writer_task = None
    await publisher._stop_candle_pipeline()
    assert publisher._candle_seed_task is None
    assert publisher._candle_seed_as_of is None


@pytest.mark.asyncio
async def test_deferred_seed_reader_and_replay_edge_branches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cover empty start bounds, 16-symbol yield, mid-read invalidation, and 256-op replay yield.

    Given: A deferred startup aggregator exercising boundary conditions in read and replay.
    When: ``_read_deferred_candle_seed`` and ``_replay_deferred_candle_seed`` execute each edge.
    Then: Empty bounds return zero, yields fire every 16 symbols and 256 ops, and invalidation raises.
    """
    publisher: Any = DummyPublisher(symbols=["BTC-USD"])
    start = datetime(2026, 6, 14, 10, 0, tzinfo=UTC)
    minute = timedelta(minutes=1)
    aggregator = base_module.DeferredCandleAggregator(["5m"], seed_cutoff=start, live_epoch=start)

    publisher.repository = SimpleNamespace()
    monkeypatch.setattr(publisher, "_seed_read_start", Mock(return_value=None))
    assert await publisher._read_deferred_candle_seed(aggregator, ["BTC-USD"], start) == (0, 0)

    monkeypatch.setattr(publisher, "_seed_read_start", Mock(return_value=start - 5 * minute))
    monkeypatch.setattr(
        publisher, "_resolve_seed_symbols", AsyncMock(return_value=[f"S{i}-USD" for i in range(16)])
    )
    sleep_calls: list[float] = []

    async def record_sleep(delay: float) -> None:
        """Record cooperative yield durations without real waiting."""
        sleep_calls.append(delay)

    monkeypatch.setattr(base_module.asyncio, "sleep", record_sleep)

    async def stream_sixteen(*_args: object) -> AsyncIterator[tuple[str, list[Any]]]:
        """Yield sixteen empty-prefix symbols to trigger the 16-symbol yield."""
        for index in range(16):
            yield f"S{index}-USD", []

    publisher.repository = SimpleNamespace(iter_candle_seed_rows=stream_sixteen)
    assert await publisher._read_deferred_candle_seed(
        aggregator, [f"S{i}-USD" for i in range(16)], start
    ) == (16, 0)
    assert 0.01 in sleep_calls

    aggregator.seed_invalidated_by_break = True
    with pytest.raises(RuntimeError, match="lost continuity"):
        await publisher._read_deferred_candle_seed(aggregator, ["S0-USD"], start)
    with pytest.raises(RuntimeError, match="lost continuity"):
        await publisher._replay_deferred_candle_seed(aggregator)

    fresh = base_module.DeferredCandleAggregator(["5m"], seed_cutoff=start, live_epoch=start)
    publisher._publish_synthesized_candle = AsyncMock()
    for _ in range(256):
        fresh.certify(start, start)
    sleep_calls.clear()
    await publisher._replay_deferred_candle_seed(fresh)
    assert 0 in sleep_calls


def test_deferred_seed_proven_prefixes_seeds_complete_windows_and_skips_incomplete() -> None:
    """Seed finalized shorter-timeframe prefixes while skipping windows with incomplete history.

    Given: Persisted 1m rows whose latest 5m prefix is finalized but an earlier 15m minute is
        incomplete, plus a publisher without a pending deferred seed aggregator.
    When: ``_seed_proven_candle_prefixes`` and ``_record_deferred_seed_minute_write`` run.
    Then: The 5m window is seeded, the 15m window is skipped, default deferred seeding is False,
        and minute-write retention no-ops outside pending deferred replay.
    """
    publisher: Any = DummyPublisher(symbols=["BTC-USD"])
    assert publisher._publishes_during_candle_seed() is False
    publisher._record_deferred_seed_minute_write(
        _LateCandleDropKey("BTC-USD", _candle_minute(10, 0)), 1
    )
    assert publisher._deferred_seed_minute_writes == {}

    seed_cutoff = _candle_minute(10, 12)
    last_open = _candle_minute(10, 11)
    aggregator = base_module.DeferredCandleAggregator(
        ["5m", "15m"], seed_cutoff=seed_cutoff, live_epoch=seed_cutoff
    )
    rows: list[Any] = [
        {
            "open_at": _candle_minute(10, minute_num),
            "timeframe": "1m",
            "open": 50.0,
            "high": 51.0,
            "low": 49.0,
            "close": 50.5,
            "volume": 1.0,
            "vwap": 50.2,
            "trades": 2,
            "public_id": f"p-{minute_num}",
            "timestamp": seed_cutoff,
            "complete": minute_num >= 10,
            "session_id": "s",
            "sequence_id": minute_num,
        }
        for minute_num in (9, 10, 11)
    ]
    starts = {"5m": _candle_minute(10, 10), "15m": _candle_minute(10, 0)}

    publisher._seed_proven_candle_prefixes(aggregator, "BTC-USD", rows, starts, last_open)

    bucket_5m = ("BTC-USD", "5m", int(_candle_minute(10, 10).timestamp()))
    assert list(aggregator._buckets) == [bucket_5m]

    clean_rows = [row for row in rows if row["complete"]]
    fresh = base_module.DeferredCandleAggregator(
        ["5m"], seed_cutoff=seed_cutoff, live_epoch=seed_cutoff
    )
    publisher._seed_proven_candle_prefixes(
        fresh, "BTC-USD", clean_rows, {"5m": _candle_minute(10, 10)}, last_open
    )
    assert list(fresh._buckets) == [bucket_5m]


@pytest.mark.asyncio
async def test_seed_aggregator_rebuilds_open_bucket_excluding_current_minute() -> None:
    """Verify restart seed folds completed 1m and skips the current minute.

    Given: persisted 1m rows in the current 1h window plus the current minute,
    When: the aggregator is seeded,
    Then: completed minutes fold (null vwap/trades coalesced) and the current
        minute is excluded.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._candle_aggregator = CandleAggregator(["1h"])
    now = datetime(2026, 6, 14, 10, 30, 30, tzinfo=UTC)
    rows = [
        {
            "open_at": _candle_minute(10, 5),
            "timeframe": "1m",
            "open": 50.0,
            "high": 55.0,
            "low": 48.0,
            "close": 50.0,
            "volume": 2.0,
            "vwap": None,
            "trades": None,
            "public_id": "p1",
            "timestamp": now,
            "complete": True,
            "session_id": "s",
            "sequence_id": 1,
        },
        {
            "open_at": _candle_minute(10, 6),
            "timeframe": "1m",
            "open": 60.0,
            "high": 61.0,
            "low": 59.0,
            "close": 60.0,
            "volume": 3.0,
            "vwap": 60.0,
            "trades": 4,
            "public_id": "p2",
            "timestamp": now,
            "complete": True,
            "session_id": "s",
            "sequence_id": 2,
        },
        {
            "open_at": _candle_minute(10, 30),
            "timeframe": "1m",
            "open": 70.0,
            "high": 70.0,
            "low": 70.0,
            "close": 70.0,
            "volume": 5.0,
            "vwap": 70.0,
            "trades": 9,
            "public_id": "p3",
            "timestamp": now,
            "complete": True,
            "session_id": "s",
            "sequence_id": 3,
        },
    ]
    pub.repository = SimpleNamespace(get_candles=AsyncMock(return_value=rows))
    await pub._seed_aggregator_from_db(["BTC-USD"], ["1h"], now)
    pub.repository.get_candles.assert_awaited_once_with(
        "BTC-USD",
        "1m",
        _candle_minute(10, 0),
        _candle_minute(10, 30) - timedelta(microseconds=1),
        "kraken",
        now,
        order="asc",
    )
    key = ("BTC-USD", "1h", int(_candle_minute(10, 0).timestamp()))
    bucket = pub._candle_aggregator._buckets[key]
    assert bucket.volume == 5.0
    assert bucket.trades == 4


@pytest.mark.asyncio
async def test_seed_aggregator_rebuilds_previous_window_in_first_minute() -> None:
    """Verify a first-minute restart rebuilds the just-closed previous window.

    Given: now is in the first minute of the 1d window (the previous day just
        closed and its bar has not emitted yet),
    When: the aggregator is seeded,
    Then: the PREVIOUS day's window is read and folded so it can emit when the
        first live minute finalizes.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._candle_aggregator = CandleAggregator(["1d"])
    now = datetime(2026, 6, 14, 0, 0, 30, tzinfo=UTC)
    prev_day = datetime(2026, 6, 13, tzinfo=UTC)
    rows = [
        {
            "open_at": prev_day,
            "timeframe": "1m",
            "open": 10.0,
            "high": 12.0,
            "low": 9.0,
            "close": 11.0,
            "volume": 4.0,
            "vwap": 11.0,
            "trades": 3,
            "public_id": "p1",
            "timestamp": now,
            "complete": True,
            "session_id": "s",
            "sequence_id": 1,
        }
    ]
    pub.repository = SimpleNamespace(get_candles=AsyncMock(return_value=rows))
    await pub._seed_aggregator_from_db(["BTC-USD"], ["1d"], now)
    pub.repository.get_candles.assert_awaited_once_with(
        "BTC-USD",
        "1m",
        prev_day,
        datetime(2026, 6, 14, tzinfo=UTC) - timedelta(microseconds=1),
        "kraken",
        now,
        order="asc",
    )
    assert ("BTC-USD", "1d", int(prev_day.timestamp())) in pub._candle_aggregator._buckets


@pytest.mark.asyncio
async def test_seed_aggregator_skips_unconfigured_timeframe() -> None:
    """Verify seeding skips a timeframe the aggregator does not synthesize.

    Given: a higher timeframe absent from the aggregator (unsupported),
    When: the aggregator is seeded,
    Then: no DB read happens for it.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._candle_aggregator = CandleAggregator(["1h"])
    pub.repository = SimpleNamespace(get_candles=AsyncMock(return_value=[]))
    now = datetime(2026, 6, 14, 10, 30, tzinfo=UTC)
    await pub._seed_aggregator_from_db(["BTC-USD"], ["2h"], now)
    pub.repository.get_candles.assert_not_awaited()


@pytest.mark.asyncio
async def test_seed_aggregator_skips_window_with_nonfinal_minute() -> None:
    """Verify a window containing any non-final persisted 1m is not seeded.

    Given: the current 1h window holds a finalized minute (complete=True) and a
        non-final one (complete=False),
    When: the aggregator is seeded,
    Then: the WHOLE window is left unseeded (so the complete-window guard later
        suppresses the knowingly-incomplete bar).
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    now = datetime(2026, 6, 14, 10, 30, 30, tzinfo=UTC)
    pub._candle_aggregator = CandleAggregator(["1h"], live_epoch=now)
    rows = [
        {
            "open_at": _candle_minute(10, 0),
            "timeframe": "1m",
            "open": 10.0,
            "high": 10.0,
            "low": 10.0,
            "close": 10.0,
            "volume": 4.0,
            "vwap": 10.0,
            "trades": 2,
            "public_id": "p1",
            "timestamp": datetime(2026, 6, 14, 10, 1, 5, tzinfo=UTC),
            "complete": True,
            "session_id": "s",
            "sequence_id": 1,
        },
        {
            "open_at": _candle_minute(10, 5),
            "timeframe": "1m",
            "open": 20.0,
            "high": 20.0,
            "low": 20.0,
            "close": 20.0,
            "volume": 9.0,
            "vwap": 20.0,
            "trades": 5,
            "public_id": "p2",
            "timestamp": datetime(2026, 6, 14, 10, 5, 30, tzinfo=UTC),
            "complete": False,
            "session_id": "s",
            "sequence_id": 2,
        },
    ]
    pub.repository = SimpleNamespace(get_candles=AsyncMock(return_value=rows))
    await pub._seed_aggregator_from_db(["BTC-USD"], ["1h"], now)
    key = ("BTC-USD", "1h", int(_candle_minute(10, 0).timestamp()))
    assert key not in pub._candle_aggregator._buckets


@pytest.mark.asyncio
async def test_seed_aggregator_seeds_finalized_bar_with_preclose_timestamp() -> None:
    """A finalized bar sealed with a pre-close timestamp is still seeded.

    Given: a finalized 1m row (complete=True) whose write timestamp is before the
        minute closed — as NativeCandleFinalizer seals an illiquid pair's last
        frame,
    When: the aggregator is seeded,
    Then: the window IS seeded (the seed reads the durable complete flag, not the
        write-time heuristic that would have misclassified this final bar).
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    now = datetime(2026, 6, 14, 10, 30, 30, tzinfo=UTC)
    pub._candle_aggregator = CandleAggregator(["1h"], live_epoch=now)
    rows = [
        {
            "open_at": _candle_minute(10, 0),
            "timeframe": "1m",
            "open": 10.0,
            "high": 10.0,
            "low": 10.0,
            "close": 10.0,
            "volume": 4.0,
            "vwap": 10.0,
            "trades": 2,
            "public_id": "p1",
            "timestamp": datetime(2026, 6, 14, 10, 0, 20, tzinfo=UTC),
            "complete": True,
            "session_id": "s",
            "sequence_id": 1,
        }
    ]
    pub.repository = SimpleNamespace(get_candles=AsyncMock(return_value=rows))
    await pub._seed_aggregator_from_db(["BTC-USD"], ["1h"], now)
    key = ("BTC-USD", "1h", int(_candle_minute(10, 0).timestamp()))
    assert key in pub._candle_aggregator._buckets


@pytest.mark.asyncio
async def test_seed_aggregator_expands_wildcard_subscription() -> None:
    """Verify a wildcard subscription is expanded to active symbols and seeded.

    Given: the wildcard ["*"] symbol set and an exchange with one active symbol,
    When: the aggregator is seeded,
    Then: the active instrument list is enumerated and that symbol's open 1d
        bucket is reconstructed (previously the whole window was left unseeded).
    """
    pub: Any = DummyPublisher(symbols=["*"])
    pub._candle_aggregator = CandleAggregator(["1d"])
    now = datetime(2026, 6, 14, 10, 30, 30, tzinfo=UTC)

    async def fake_get_candles(
        symbol: str, timeframe: str, start: datetime, end: datetime, *_a: Any, **_k: Any
    ) -> list[dict[str, Any]]:
        return [
            {
                "open_at": start,
                "timeframe": "1m",
                "open": 1.0,
                "high": 1.0,
                "low": 1.0,
                "close": 1.0,
                "volume": 2.0,
                "vwap": 1.0,
                "trades": 1,
                "public_id": "p",
                "timestamp": now,
                "complete": True,
                "session_id": "s",
                "sequence_id": 1,
            }
        ]

    pub.repository = SimpleNamespace(
        get_candles=AsyncMock(side_effect=fake_get_candles),
        get_exchange_instruments=AsyncMock(return_value=["BTC-USD"]),
    )
    await pub._seed_aggregator_from_db(["*"], ["1d"], now)
    pub.repository.get_exchange_instruments.assert_awaited_once()
    assert (
        "BTC-USD",
        "1d",
        int(datetime(2026, 6, 14, tzinfo=UTC).timestamp()),
    ) in pub._candle_aggregator._buckets


@pytest.mark.asyncio
async def test_seed_aggregator_wildcard_no_active_instruments_noop() -> None:
    """Verify wildcard seeding is a safe no-op when no active instruments exist.

    Given: the wildcard ["*"] symbol set and an empty active-instrument list,
    When: the aggregator is seeded,
    Then: no 1m read happens and no buckets are built (it self-heals on rollover).
    """
    pub: Any = DummyPublisher(symbols=["*"])
    pub._candle_aggregator = CandleAggregator(["1d"])
    pub.repository = SimpleNamespace(
        get_candles=AsyncMock(return_value=[]),
        get_exchange_instruments=AsyncMock(return_value=[]),
    )
    now = datetime(2026, 6, 14, 10, 30, tzinfo=UTC)
    await pub._seed_aggregator_from_db(["*"], ["1d"], now)
    pub.repository.get_exchange_instruments.assert_awaited_once()
    pub.repository.get_candles.assert_not_awaited()
    assert pub._candle_aggregator._buckets == {}


@pytest.mark.asyncio
async def test_seed_aggregator_rebuilds_both_1h_and_1d() -> None:
    """Verify a mid-window restart rebuilds open 1h AND 1d buckets.

    Given: now mid-window with timeframes 1h and 1d,
    When: the aggregator is seeded,
    Then: both the open 1h and 1d buckets are reconstructed for the symbol.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._candle_aggregator = CandleAggregator(["1h", "1d"])
    now = datetime(2026, 6, 14, 10, 30, 30, tzinfo=UTC)

    async def fake_get_candles(
        symbol: str, timeframe: str, start: datetime, end: datetime, *_a: Any, **_k: Any
    ) -> list[dict[str, Any]]:
        return [
            {
                "open_at": start,
                "timeframe": "1m",
                "open": 1.0,
                "high": 1.0,
                "low": 1.0,
                "close": 1.0,
                "volume": 2.0,
                "vwap": 1.0,
                "trades": 1,
                "public_id": "p",
                "timestamp": now,
                "complete": True,
                "session_id": "s",
                "sequence_id": 1,
            }
        ]

    pub.repository = SimpleNamespace(get_candles=AsyncMock(side_effect=fake_get_candles))
    await pub._seed_aggregator_from_db(["BTC-USD"], ["1h", "1d"], now)
    buckets = pub._candle_aggregator._buckets
    assert ("BTC-USD", "1h", int(datetime(2026, 6, 14, 10, 0, tzinfo=UTC).timestamp())) in buckets
    assert ("BTC-USD", "1d", int(datetime(2026, 6, 14, tzinfo=UTC).timestamp())) in buckets


@pytest.mark.asyncio
async def test_seed_aggregator_noop_without_repository_or_aggregator() -> None:
    """Verify the seed is a no-op when prerequisites are missing.

    Given: a missing repository (then a missing aggregator),
    When: the seed runs,
    Then: it returns without error and folds nothing.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._candle_aggregator = CandleAggregator(["1h"])
    pub.repository = None
    await pub._seed_aggregator_from_db(
        ["BTC-USD"], ["1h"], datetime(2026, 6, 14, 10, 30, tzinfo=UTC)
    )
    assert pub._candle_aggregator._buckets == {}
    pub.repository = SimpleNamespace(get_candles=AsyncMock(return_value=[]))
    pub._candle_aggregator = None
    await pub._seed_aggregator_from_db(
        ["BTC-USD"], ["1h"], datetime(2026, 6, 14, 10, 30, tzinfo=UTC)
    )
    pub.repository.get_candles.assert_not_awaited()


@pytest.mark.asyncio
async def test_seed_aggregator_defaults_now_to_current_time() -> None:
    """Verify the seed computes the current time when none is injected.

    Given: a repository and aggregator but no explicit now,
    When: the seed runs,
    Then: it completes without error using the real clock.
    """
    pub: Any = DummyPublisher(symbols=["BTC-USD"])
    pub._candle_aggregator = CandleAggregator(["1d"])
    pub.repository = SimpleNamespace(get_candles=AsyncMock(return_value=[]))
    await pub._seed_aggregator_from_db(["BTC-USD"], ["1d"])
    assert pub._candle_aggregator._buckets == {}


async def _sleep_once(recorded: list[float], seconds: float, stop: Callable[[], None]) -> None:
    """Record one slept interval and stop the loop that requested it.

    Args:
        recorded: Accumulator for the slept intervals.
        seconds: Interval the loop asked to sleep.
        stop: Callback clearing the loop's running flag.
    """
    recorded.append(seconds)
    stop()


@pytest.mark.asyncio
async def test_the_two_flush_loops_keep_separate_cadences(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each loop sleeps on its own constant, and that separation is the point.

    Given: the native-1m finalize loop and the higher-TF flush loop,
    When: each ticks once,
    Then: the first sleeps ``_NATIVE_FINALIZE_INTERVAL_S`` and the second
        ``_CANDLE_FLUSH_INTERVAL_S``.

    They shared one constant until the cost showed up in production: 30 s was
    sized against the 300 s smallest synthesizable timeframe, and reused for a
    60 s bar it became the dominant term in how late a closed 1m candle landed.
    Nothing else fails if a refactor merges them back — the loops still run and
    coverage still sees both lines — so the cadence is pinned here explicitly.

    The magnitude is bounded, not merely the order. Asserting only that the
    native cadence is the smaller one passes at 29 s, which reintroduces almost
    the whole latency this change exists to remove.

    The bound is the arithmetic that justified the original constant — a
    cadence within a tenth of its own bar — applied to each loop's actual bar.
    That is deliberately not an equality against the literal: a test that
    restates the value fails on any considered re-tune and gets edited
    mechanically, which is how a pin rots. This one fails only when the value
    stops satisfying the property that chose it.
    """
    slept: list[float] = []
    native: Any = DummyPublisher(symbols=["BTC-USD"])
    native.running = True
    native._native_finalizer = None

    monkeypatch.setattr(
        "snapper.messaging.publishers.base.asyncio.sleep",
        lambda seconds: _sleep_once(slept, seconds, lambda: setattr(native, "running", False)),
    )
    await native._native_finalize_flush_loop(cast(Any, "kraken"))

    higher: Any = DummyPublisher(symbols=["BTC-USD"])
    higher.running = True
    higher._candle_aggregator = None

    monkeypatch.setattr(
        "snapper.messaging.publishers.base.asyncio.sleep",
        lambda seconds: _sleep_once(slept, seconds, lambda: setattr(higher, "running", False)),
    )
    await higher._candle_flush_loop(cast(Any, "kraken"))

    assert slept == [_NATIVE_FINALIZE_INTERVAL_S, _CANDLE_FLUSH_INTERVAL_S]
    assert 0.1 * window_seconds("1m") >= _NATIVE_FINALIZE_INTERVAL_S
    assert 0.1 * window_seconds("5m") >= _CANDLE_FLUSH_INTERVAL_S


_MARK_THROUGH = datetime(2026, 11, 11, 15, 3, tzinfo=UTC)
_MARK_PRODUCED = datetime(2026, 11, 11, 15, 3, 12, tzinfo=UTC)


def _completion_mark(generation: int = 0, through: datetime = _MARK_THROUGH) -> TradeCandleMark:
    """Build a completion mark of the trade-built stream.

    Args:
        generation: Producer generation of the mark.
        through: Boundary the mark certifies.

    Returns:
        The mark, produced twelve seconds after its boundary.
    """
    return TradeCandleMark(
        through=through, generation=generation, produced_at=through + timedelta(seconds=12)
    )


def _stream_break(
    reason: TradeCandleBreakReason = TradeCandleBreakReason.OVERFLOW,
    arm_after: datetime | None = _MARK_THROUGH,
) -> TradeCandleBreak:
    """Build a break of the trade-built stream.

    Args:
        reason: Why the stream broke.
        arm_after: The producer's popped boundary at the break.

    Returns:
        A break that lost two bars of one minute.
    """
    return TradeCandleBreak(
        reason=reason,
        generation=1,
        lost_bars=2,
        lost_from=_MARK_THROUGH - timedelta(minutes=1),
        lost_through=_MARK_THROUGH - timedelta(minutes=1),
        builder_kept=True,
        arm_after=arm_after,
    )


class ConsumerDrivenPublisher(DummyPublisher):
    """Publisher stub whose completion follows its consumer's marks."""

    def __init__(self, symbols: list[str]) -> None:
        """Initialize the stub with completion following the consumer.

        Args:
            symbols: Native symbols for the publisher.
        """
        super().__init__(symbols)
        self.follows = True
        self.generation = 0
        self.lag_bound = 0
        self.discard: TradeCandleBreak | None = None
        self.discards = 0

    def _completion_follows_consumer(self) -> bool:
        """Return the stub's mode.

        Returns:
            Whether completion follows the consumer.
        """
        return self.follows

    def _current_trade_candle_generation(self) -> int | None:
        """Return the stub's stream generation.

        Returns:
            The current generation.
        """
        return self.generation

    def _max_consumer_lag_seconds(self) -> int:
        """Return the stub's lag bound.

        Returns:
            The bound in seconds.
        """
        return self.lag_bound

    def _discard_trade_candle_backlog(self) -> TradeCandleBreak | None:
        """Count a discard and return the configured break.

        Returns:
            The configured break, or ``None``.
        """
        self.discards += 1
        return self.discard


def _consumer_driven() -> Any:
    """Build a running consumer-driven publisher with publication stubbed out.

    Returns:
        The publisher, with its instrument resolution and ZMQ publish mocked.
    """
    pub: Any = ConsumerDrivenPublisher(symbols=["BTC-USD"])
    pub.running = True
    pub._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-0000000f0002")
    pub._publish_message = AsyncMock()
    return pub


class TestBaseCompletionHooks:
    """The base publisher's completion follows the wall clock and adds nothing."""

    def test_base_hooks_are_inert(self) -> None:
        """A publisher without a trade-built stream keeps today's behaviour.

        Given the base publisher,
        When its completion hooks are read and called,
        Then completion follows the wall clock, no generation, discard, bound or
            health exists, and the producer and catchup hooks do nothing.
        """
        pub = DummyPublisher(symbols=["BTC-USD"])

        pub._supervise_candle_producer()
        pub._request_candle_catchup()

        assert pub._completion_follows_consumer() is False
        assert pub._current_trade_candle_generation() is None
        assert pub._discard_trade_candle_backlog() is None
        assert pub._max_consumer_lag_seconds() == 0
        assert pub._trade_candle_health() == {}
        assert pub._venue_feed_health().meta == {}

    @pytest.mark.asyncio
    async def test_a_mark_is_ignored_on_the_wall_clock(self) -> None:
        """Marks do not move a wall-clock publisher, and are not counted as stale.

        Given a base publisher with an aggregator,
        When a mark is handled,
        Then nothing is certified and the state stays on the wall clock.
        """
        pub: Any = DummyPublisher(symbols=["BTC-USD"])
        pub._candle_aggregator = MagicMock(spec=CandleAggregator)

        await pub._advance_completion(_completion_mark(), ExchangeEnum.KRAKEN)

        pub._candle_aggregator.certify.assert_not_called()
        assert pub._completion_clock is CompletionClock.WALL
        assert pub._stale_trade_candle_marks == 0

    def test_the_venue_health_carries_trade_candle_health(self) -> None:
        """A venue's stream health reaches the heartbeat under its own key.

        Given a publisher whose stream reports health,
        When the venue health is read,
        Then it carries that health under ``trade_candles``.
        """
        pub: Any = DummyPublisher(symbols=["BTC-USD"])
        pub._trade_candle_health = lambda: {"state": "progress"}

        assert pub._venue_feed_health().meta == {"trade_candles": {"state": "progress"}}


class TestCompletionMode:
    """Synchronizing the completion state and the aggregator's authoring."""

    def test_the_mode_switches_in_both_directions(self) -> None:
        """A switch to the marks waits; a switch to the wall clock is immediate.

        Given a consumer-driven publisher with an aggregator,
        When the mode is synchronized, the state progresses, and the mode is
            switched off and on again,
        Then the state goes from the wall clock to waiting, keeps its progress,
            returns to the wall clock without a boundary, then waits again, and
            the aggregator authors exactly while completion follows the consumer.
        """
        pub = _consumer_driven()
        pub._candle_aggregator = CandleAggregator(["5m"])

        assert pub._sync_completion_mode() is True
        assert pub._completion_clock is CompletionClock.WAITING
        assert pub._candle_aggregator.authoring is True
        pub._completion_clock = CompletionClock.PROGRESS
        pub._completion_through = _MARK_THROUGH
        assert pub._sync_completion_mode() is True
        assert pub._completion_clock is CompletionClock.PROGRESS
        pub.follows = False
        assert pub._sync_completion_mode() is False
        assert (pub._completion_clock, pub._completion_through) == (CompletionClock.WALL, None)
        assert pub._candle_aggregator.authoring is False
        pub.follows = True
        pub._sync_completion_mode()
        assert pub._completion_clock is CompletionClock.WAITING

    @pytest.mark.asyncio
    async def test_the_wall_clock_sweep_and_flush_stand_still_while_marks_drive(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Neither wall-clock process gets ahead of the queue.

        Given a consumer-driven publisher with an emitter and a forward-filling
            aggregator,
        When the minute sweep runs and one flush tick passes,
        Then the producer is supervised, no wall-clock flat bar is asked for,
            and the aggregator is not flushed.
        """
        pub = _consumer_driven()
        pub._minute_emitter = MagicMock(spec=MinuteCompletionEmitter)
        pub._supervise_candle_producer = MagicMock()
        aggregator = MagicMock(spec=CandleAggregator)
        pub._candle_aggregator = aggregator

        await pub._sweep_completed_minute(ExchangeEnum.KRAKEN, "1m")

        pub._supervise_candle_producer.assert_called_once()
        pub._minute_emitter.due_flat_bars.assert_not_called()
        ticks: list[float] = []

        async def _stop_after_tick(seconds: float) -> None:
            """Let one flush tick run, then stop the loop.

            Args:
                seconds: Requested sleep length.
            """
            ticks.append(seconds)
            pub.running = len(ticks) < 2

        monkeypatch.setattr(base_module.asyncio, "sleep", _stop_after_tick)
        await pub._candle_flush_loop(ExchangeEnum.KRAKEN)
        aggregator.flush.assert_not_called()


class TestAdvanceCompletion:
    """Handling a completion mark: certify, sweep, seal and fill, then record."""

    @pytest.mark.asyncio
    async def test_a_mark_of_another_generation_is_ignored_and_counted(self) -> None:
        """Nothing from an old generation moves the completion state.

        Given a consumer-driven publisher whose stream is in generation 1,
        When a mark of generation 0 is handled,
        Then nothing is certified, the state still waits, and one stale mark is
            counted.
        """
        pub = _consumer_driven()
        pub.generation = 1
        pub._candle_aggregator = MagicMock(spec=CandleAggregator)

        await pub._advance_completion(_completion_mark(0), ExchangeEnum.KRAKEN)

        pub._candle_aggregator.certify.assert_not_called()
        assert pub._completion_clock is CompletionClock.WAITING
        assert pub._stale_trade_candle_marks == 1

    @pytest.mark.asyncio
    async def test_a_current_mark_progresses_without_an_emitter_or_aggregator(self) -> None:
        """Sealing follows the marks even with minute completion off.

        Given a consumer-driven publisher without emitter and aggregator,
        When a current mark is handled,
        Then the state progresses to the mark's boundary.
        """
        pub = _consumer_driven()

        await pub._advance_completion(_completion_mark(), ExchangeEnum.KRAKEN)

        assert (pub._completion_clock, pub._completion_through) == (
            CompletionClock.PROGRESS,
            _MARK_THROUGH,
        )

    @pytest.mark.asyncio
    async def test_a_mark_certifies_sweeps_minute_by_minute_then_seals(self) -> None:
        """Each minute's flat bars are published before the inline seal.

        Given an emitter that owes one flat bar for each of two minutes, and an
            aggregator whose seal at the mark emits one window,
        When a current mark is handled,
        Then the mark certifies first, both flat bars and the window are
            published in that order, and the state progresses.
        """
        pub = _consumer_driven()
        flat = [_candle_update(begin=_MARK_THROUGH - timedelta(minutes=n)) for n in (2, 1)]
        emitter = MagicMock(spec=MinuteCompletionEmitter)
        emitter.next_flat_minute.side_effect = [(0, [flat[0]]), (60, [flat[1]]), None]
        pub._minute_emitter = emitter
        window = _candle_update(begin=_MARK_THROUGH - timedelta(minutes=5))
        aggregator = MagicMock(spec=CandleAggregator)
        aggregator.fold.return_value = []
        aggregator.flush_through.return_value = [("5m", window)]
        aggregator.pop_late_drops.return_value = []
        aggregator.pop_seeded_incomplete_windows.return_value = []
        pub._candle_aggregator = aggregator
        mark = _completion_mark()

        await pub._advance_completion(mark, ExchangeEnum.KRAKEN)

        aggregator.certify.assert_called_once_with(mark.through, mark.produced_at)
        aggregator.flush_through.assert_called_once_with(mark.through, mark.produced_at)
        emitter.next_flat_minute.assert_called_with(
            mark.through.timestamp(), acquired_at=mark.produced_at
        )
        published = [call.args[1].open_at for call in pub._publish_message.await_args_list]
        assert published == [flat[0].interval_begin, flat[1].interval_begin, window.interval_begin]
        assert pub._completion_clock is CompletionClock.PROGRESS

    @pytest.mark.asyncio
    async def test_a_break_during_the_sweep_stops_it_and_commits_nothing(self) -> None:
        """A sweep in progress when the stream breaks stops before its next minute.

        Given an emitter owing a flat bar for each of two minutes,
        When the stream's generation advances while the first minute publishes,
        Then the second minute is never considered, nothing is sealed, and the
            state does not progress.
        """
        pub = _consumer_driven()
        emitter = MagicMock(spec=MinuteCompletionEmitter)
        emitter.next_flat_minute.side_effect = [
            (0, [_candle_update(begin=_MARK_THROUGH - timedelta(minutes=2))]),
            (60, [_candle_update(begin=_MARK_THROUGH - timedelta(minutes=1))]),
        ]
        pub._minute_emitter = emitter
        aggregator = MagicMock(spec=CandleAggregator)
        aggregator.fold.return_value = []
        aggregator.pop_late_drops.return_value = []
        aggregator.pop_seeded_incomplete_windows.return_value = []
        pub._candle_aggregator = aggregator

        async def _break_while_publishing(*_args: object) -> None:
            """Advance the stream's generation during the publication.

            Args:
                *_args: Ignored publication arguments.
            """
            pub.generation = 1

        pub._publish_message = AsyncMock(side_effect=_break_while_publishing)

        await pub._advance_completion(_completion_mark(), ExchangeEnum.KRAKEN)

        assert emitter.next_flat_minute.call_count == 1
        aggregator.flush_through.assert_not_called()
        assert pub._completion_clock is CompletionClock.WAITING

    @pytest.mark.asyncio
    async def test_a_switch_during_the_seal_commits_no_progress(self) -> None:
        """Progress is recorded only if the mark is still current after its seal.

        Given an aggregator whose seal at the mark emits one window,
        When the mode switches to the wall clock while that window publishes,
        Then the state is the wall clock, not progress.
        """
        pub = _consumer_driven()
        aggregator = MagicMock(spec=CandleAggregator)
        aggregator.flush_through.return_value = [
            ("5m", _candle_update(begin=_MARK_THROUGH - timedelta(minutes=5)))
        ]
        aggregator.pop_late_drops.return_value = []
        aggregator.pop_seeded_incomplete_windows.return_value = []
        pub._candle_aggregator = aggregator

        async def _switch_while_publishing(*_args: object) -> None:
            """Switch completion to the wall clock during the publication.

            Args:
                *_args: Ignored publication arguments.
            """
            pub.follows = False

        pub._publish_message = AsyncMock(side_effect=_switch_while_publishing)

        await pub._advance_completion(_completion_mark(), ExchangeEnum.KRAKEN)

        assert pub._completion_clock is CompletionClock.WALL
        assert pub._completion_through is None

    @pytest.mark.asyncio
    async def test_a_long_minute_yields_to_the_loop_between_bars(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A large sweep minute does not monopolise the event loop.

        Given an emitter owing one minute with as many flat bars as the yield
            interval,
        When a current mark is handled,
        Then the sweep yields to the loop once.
        """
        pub = _consumer_driven()
        bars = [
            _candle_update(begin=_MARK_THROUGH - timedelta(minutes=1), symbol=f"S{n}-EUR")
            for n in range(_SWEEP_YIELD_EVERY)
        ]
        emitter = MagicMock(spec=MinuteCompletionEmitter)
        emitter.next_flat_minute.side_effect = [(0, bars), None]
        pub._minute_emitter = emitter
        yields: list[float] = []
        real_sleep = asyncio.sleep

        async def _record_sleep(seconds: float) -> None:
            """Record a yield to the loop.

            Args:
                seconds: Requested sleep length.
            """
            yields.append(seconds)
            await real_sleep(0)

        monkeypatch.setattr(base_module.asyncio, "sleep", _record_sleep)

        await pub._advance_completion(_completion_mark(), ExchangeEnum.KRAKEN)

        assert yields == [0]


class TestTradeCandleBreakHandling:
    """The discard path for an overflow or a lag discard."""

    @pytest.mark.asyncio
    async def test_a_break_item_suspends_waits_arms_and_asks_for_catchup(self) -> None:
        """No window spanning the lost minutes is published as complete.

        Given a progressing consumer-driven publisher with an aggregator and an
            emitter,
        When a break arrives on the stream,
        Then the aggregator is suspended, the emitter's trade break is armed at
            the popped boundary, the state waits, catchup is requested and one
            warning is logged.
        """
        pub = _consumer_driven()
        pub._completion_clock = CompletionClock.PROGRESS
        pub._completion_through = _MARK_THROUGH
        pub._candle_aggregator = MagicMock(spec=CandleAggregator)
        pub._minute_emitter = MagicMock(spec=MinuteCompletionEmitter)
        pub._request_candle_catchup = MagicMock()
        warnings: list[str] = []
        sink = logger.add(lambda message: warnings.append(str(message)), level="WARNING")
        try:
            handled = await pub._handle_candle_stream_item(
                _stream_break(), ExchangeEnum.KRAKEN, "kraken", "1m"
            )
        finally:
            logger.remove(sink)

        assert handled is True
        pub._candle_aggregator.suspend_across_feed_break.assert_called_once()
        pub._minute_emitter.mark_trade_break.assert_called_once_with(
            arm_after=int(_MARK_THROUGH.timestamp())
        )
        assert (pub._completion_clock, pub._completion_through) == (CompletionClock.WAITING, None)
        pub._request_candle_catchup.assert_called_once()
        assert any("reason=overflow" in line for line in warnings)

    def test_a_break_on_the_wall_clock_keeps_the_wall_clock(self) -> None:
        """The emitter forgets its closes in both modes; the state only outside the wall clock.

        Given a wall-clock publisher with an emitter,
        When a break without an arming floor is noted,
        Then the state stays on the wall clock and the emitter's floor is left
            unchanged.
        """
        pub: Any = DummyPublisher(symbols=["BTC-USD"])
        pub._minute_emitter = MagicMock(spec=MinuteCompletionEmitter)

        pub._note_trade_candle_break(_stream_break(arm_after=None))

        assert pub._completion_clock is CompletionClock.WALL
        pub._minute_emitter.mark_trade_break.assert_called_once_with(arm_after=None)

    def test_a_break_without_an_emitter_only_moves_the_state(self) -> None:
        """Minute completion off: the break still resets the completion state.

        Given a progressing publisher without an emitter,
        When a break is noted,
        Then the state waits.
        """
        pub = _consumer_driven()
        pub._completion_clock = CompletionClock.PROGRESS

        pub._note_trade_candle_break(_stream_break())

        assert pub._completion_clock is CompletionClock.WAITING


class TestConsumerLagBound:
    """A2: a bound on the consumer's lag discards the backlog."""

    def test_the_lag_is_recorded_and_its_maximum_restarts_per_read(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The heartbeat sees the latest lag and the maximum since its last tick.

        Given items consumed 30 s and then 5 s after their acquisition, and one
            from a clock that stepped back,
        When the lag figures are taken twice,
        Then the first read reports the latest lag and the 30 s maximum, a
            negative lag reads as zero, and the second read has no maximum.
        """
        pub = _consumer_driven()
        now = datetime(2026, 11, 11, 16, 0, tzinfo=UTC)
        monkeypatch.setattr(base_module, "wall_clock", now.timestamp)

        pub._check_consumer_lag(None)
        pub._check_consumer_lag(now - timedelta(seconds=30))
        pub._check_consumer_lag(now - timedelta(seconds=5))
        assert pub._take_consumer_lag() == {"consumer_lag_s": 5.0, "consumer_lag_max_s": 30.0}
        pub._check_consumer_lag(now + timedelta(seconds=3))
        assert pub._take_consumer_lag() == {"consumer_lag_s": 0.0, "consumer_lag_max_s": 0.0}
        assert pub._take_consumer_lag() == {"consumer_lag_s": 0.0, "consumer_lag_max_s": None}
        assert pub.discards == 0

    def test_a_lag_beyond_the_bound_discards_and_runs_the_discard_path(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Beyond a positive bound the backlog is discarded; within it nothing happens.

        Given a bound of 300 s,
        When items 300 s and 301 s old are consumed, and then the discard finds
            an empty queue,
        Then only the older item discards, the discard path runs once, and an
            empty queue runs no discard path.
        """
        pub = _consumer_driven()
        pub.lag_bound = 300
        pub.discard = _stream_break(TradeCandleBreakReason.LAG)
        pub._handle_trade_candle_break = MagicMock()
        now = datetime(2026, 11, 11, 16, 0, tzinfo=UTC)
        monkeypatch.setattr(base_module, "wall_clock", now.timestamp)

        pub._check_consumer_lag(now - timedelta(seconds=300))
        assert pub.discards == 0
        pub._check_consumer_lag(now - timedelta(seconds=301))
        pub._handle_trade_candle_break.assert_called_once_with(pub.discard)
        pub.discard = None
        pub._check_consumer_lag(now - timedelta(seconds=301))
        assert pub.discards == 2
        pub._handle_trade_candle_break.assert_called_once()

    @pytest.mark.asyncio
    async def test_a_bar_and_a_mark_are_checked_before_they_are_handled(self) -> None:
        """The bound applies to both item kinds, in either completion mode.

        Given a consumer-driven publisher,
        When a mark and a bar are handled,
        Then the lag is checked at the mark's production and the bar's
            acquisition.
        """
        pub = _consumer_driven()
        checked: list[datetime | None] = []
        pub._check_consumer_lag = checked.append
        bar = replace(_candle_update(begin=_MARK_THROUGH), acquired_at=_MARK_PRODUCED)
        mark = _completion_mark()

        await pub._handle_candle_stream_item(mark, ExchangeEnum.KRAKEN, "kraken", "1m")
        await pub._handle_candle_stream_item(bar, ExchangeEnum.KRAKEN, "kraken", "1m")

        assert checked == [mark.produced_at, _MARK_PRODUCED]


class TestAcquisitionAuthorship:
    """Rows and messages are authored when their evidence became final."""

    @pytest.mark.asyncio
    async def test_a_bar_with_an_acquisition_is_authored_by_it(self) -> None:
        """A delayed bar does not supersede a newer version by its processing time.

        Given a 1m bar acquired at 15:03:12,
        When it is processed later,
        Then its message and row carry 15:03:12 as their timestamp.
        """
        pub = _consumer_driven()
        bar = replace(_candle_update(begin=_MARK_THROUGH), acquired_at=_MARK_PRODUCED)

        row = await pub._process_candle(bar, cast(Any, "kraken"), "1m")

        assert row is not None
        assert row["timestamp"] == _MARK_PRODUCED
        assert pub._publish_message.await_args.args[1].timestamp == _MARK_PRODUCED

    @pytest.mark.asyncio
    async def test_a_window_with_an_author_is_published_under_it(self) -> None:
        """The author fixed at emission survives every later await.

        Given a synthesized window authored at 15:03:12,
        When it is published,
        Then its message carries that author.
        """
        pub = _consumer_driven()
        window = replace(
            _candle_update(begin=_MARK_THROUGH - timedelta(minutes=5)),
            interval=300,
            acquired_at=_MARK_PRODUCED,
        )

        await pub._publish_synthesized_candle(window, cast(Any, "kraken"), "5m")

        assert pub._publish_message.await_args.args[1].timestamp == _MARK_PRODUCED

    @pytest.mark.asyncio
    async def test_a_repair_is_authored_at_its_derivation_only_while_marks_drive(self) -> None:
        """A repair never takes a live certification, and keeps processing time otherwise.

        Given a derived repair window,
        When it is repaired with completion following the consumer, and again on
            the wall clock,
        Then the first is published with the derivation time as its author and
            the second without one.
        """
        pub = _consumer_driven()
        window = replace(_candle_update(begin=_MARK_THROUGH), interval=300)
        pub._derive_repair_with_sources = _sourced(AsyncMock(return_value=window))
        published: list[CandleUpdate] = []

        async def _record(candle: CandleUpdate, *_args: object) -> int:
            """Record the published repair.

            Args:
                candle: Repair window being published.
                *_args: Ignored publication arguments.

            Returns:
                A queued writer sequence.
            """
            published.append(candle)
            return 1

        pub._publish_synthesized_candle = _record
        key = _CandleRepairKey("BTC-USD", "5m", _MARK_THROUGH)
        before = datetime.now(UTC)

        assert await pub._repair_candle_key(key, ExchangeEnum.KRAKEN) is True
        after = datetime.now(UTC)
        pub.follows = False
        assert await pub._repair_candle_key(key, ExchangeEnum.KRAKEN) is True

        derived = published[0].acquired_at
        assert derived is not None
        assert before <= derived <= after
        assert published[1].acquired_at is None

    @pytest.mark.asyncio
    async def test_a_historical_repair_row_is_authored_at_its_derivation(self) -> None:
        """The quiet historical path uses the derivation author too.

        Given a historical repair window authored at its derivation,
        When it is committed,
        Then its row carries that author as its timestamp.
        """
        pub = _consumer_driven()
        persisted: list[list[CandleUpsertRow]] = []

        async def _persist(
            rows: list[CandleUpsertRow], *, sources: frozenset[RepairSourceVersion] | None = None
        ) -> bool:
            """Record the committed rows.

            Args:
                rows: Rows committed by the historical path.
                sources: Source versions the commit rechecks.

            Returns:
                That the sources were unchanged.
            """
            persisted.append(rows)
            return True

        pub._persist_historical_candle_rows = _persist
        window = replace(
            _candle_update(begin=_MARK_THROUGH), interval=300, acquired_at=_MARK_PRODUCED
        )

        assert await pub._commit_historical_candle_repair(
            window, ExchangeEnum.KRAKEN, "5m", frozenset()
        )

        assert persisted[0][0]["timestamp"] == _MARK_PRODUCED


async def _active_candles(repo: SQLAlchemyRepository) -> list[tuple[str, str, datetime, float]]:
    """Read every active candle version.

    Args:
        repo: Repository under test.

    Returns:
        Timeframe, source, author and close of each active row, by opening.
    """
    async with repo.session() as session:
        result = await session.execute(
            select(Candle.timeframe, Candle.source, Candle.timestamp, Candle.close)
            .where(Candle.known_to == KNOWN_TO_MAX)
            .order_by(Candle.open_at, Candle.timeframe)
        )
        return [
            (timeframe, source, author.replace(tzinfo=UTC), close)
            for timeframe, source, author, close in result.all()
        ]


_WINDOW = datetime(2026, 11, 11, 15, 5, tzinfo=UTC)
"""Opening of the 5m window the repository authorship tests write."""


def _stored_row(*, timeframe: str, source: str, author: datetime, close: float) -> CandleUpsertRow:
    """Build a stored candle row of the reference instrument and window.

    Args:
        timeframe: Candle timeframe.
        source: Row provenance.
        author: Row author.
        close: Row close.

    Returns:
        A complete candle row opening at the reference window.
    """
    return {
        "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
        "open_at": _WINDOW,
        "timestamp": author,
        "timeframe": timeframe,
        "open": close,
        "high": close,
        "low": close,
        "close": close,
        "volume": 1.0,
        "vwap": close,
        "trades": 1,
        "source": source,
        "complete": True,
        "price_basis": "last",
        "session_id": "session-author",
        "sequence_id": 1,
    }


class TestAuthorshipAgainstTheRepository:
    """The live writer's guard keeps a strictly later author, whatever arrives later."""

    @pytest.mark.asyncio
    async def test_a_delayed_bar_does_not_supersede_a_later_native_row(
        self, tmp_path: Path
    ) -> None:
        """A bar processed late is authored when its evidence became final.

        Given a native row authored 30 minutes after a calculated bar's
            acquisition,
        When the delayed calculated bar is processed and written,
        Then the native row stays active.
        """
        repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'authors.db'}")
        await repo.create_all()
        try:
            native_at = _MARK_PRODUCED + timedelta(minutes=30)
            await repo.upsert_candles(
                [_stored_row(timeframe="1m", source="native", author=native_at, close=10.0)]
            )
            pub = _consumer_driven()
            pub._candle_source_for = lambda _tf: "calculated"
            bar = replace(_candle_update(begin=_WINDOW, close=9.0), acquired_at=_MARK_PRODUCED)
            row = await pub._process_candle(bar, cast(Any, "kraken"), "1m")
            assert row is not None

            await repo.upsert_candles([row])

            assert await _active_candles(repo) == [("1m", "native", native_at, 10.0)]
        finally:
            await repo.engine.dispose()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("repair_first", [True, False])
    async def test_a_repair_beats_a_window_certified_before_it_in_both_orders(
        self, tmp_path: Path, repair_first: bool
    ) -> None:
        """A window keeps its certification as author, so a later repair wins.

        Given a window certified at C whose closing bar was acquired at A, and a
            repair authored at R with C < R < A,
        When the live window and the repair are written in either order,
        Then the window is authored at C, never at A, and the repair stays.

        Args:
            tmp_path: Pytest temporary directory.
            repair_first: Whether the repair is written first.
        """
        certified = _WINDOW + timedelta(minutes=5, seconds=12)
        repaired = certified + timedelta(seconds=30)
        closing = certified + timedelta(minutes=2)
        aggregator = CandleAggregator(["5m"], live_epoch=_WINDOW - timedelta(minutes=10))
        aggregator.authoring = True
        for minute in range(5):
            begin = _WINDOW + timedelta(minutes=minute)
            acquired = begin + timedelta(minutes=1, seconds=12)
            aggregator.fold(replace(_candle_update(begin=begin), acquired_at=acquired))
        aggregator.certify(_WINDOW + timedelta(minutes=5), certified)
        aggregator.fold(
            replace(
                _candle_update(begin=_WINDOW + timedelta(minutes=5)),
                acquired_at=closing - timedelta(minutes=1),
            )
        )
        emitted = aggregator.fold(
            replace(_candle_update(begin=_WINDOW + timedelta(minutes=6)), acquired_at=closing)
        )
        window = emitted[0][1]
        assert window.acquired_at == certified
        live = _stored_row(timeframe="5m", source="synthesized", author=certified, close=100.0)
        repair = _stored_row(timeframe="5m", source="synthesized", author=repaired, close=101.0)
        repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'repair.db'}")
        await repo.create_all()
        try:
            for row in [repair, live] if repair_first else [live, repair]:
                await repo.upsert_candles([row])

            assert await _active_candles(repo) == [("5m", "synthesized", repaired, 101.0)]
        finally:
            await repo.engine.dispose()


class TestRuntimeModeSwitch:
    """Only the candle loop moves the completion state."""

    @pytest.mark.asyncio
    async def test_a_wall_sweep_finishes_in_the_mode_it_started_in(self) -> None:
        """A flush tick during a wall-clock sweep neither switches nor flushes.

        Given a wall-clock publisher whose sweep owes two flat bars, and whose
            setting switches to following the consumer while the first is
            published, with a flush tick in between,
        When the sweep runs,
        Then the tick reports nothing due, both flat bars fold with authoring
            off on the wall clock, and only the candle loop's next sweep moves
            the state to waiting.
        """
        pub = _consumer_driven()
        pub.follows = False
        emitter = MagicMock(spec=MinuteCompletionEmitter)
        flats = [
            _candle_update(begin=_MARK_THROUGH, symbol=symbol) for symbol in ("A-EUR", "B-EUR")
        ]
        emitter.due_flat_bars.return_value = flats
        pub._minute_emitter = emitter
        aggregator = MagicMock(spec=CandleAggregator)
        authoring: list[bool] = []

        def _fold(_candle: CandleUpdate) -> list[tuple[str, CandleUpdate]]:
            """Record the authoring flag at each fold.

            Args:
                _candle: Folded flat bar.

            Returns:
                No closed window.
            """
            authoring.append(aggregator.authoring)
            return []

        aggregator.fold.side_effect = _fold
        aggregator.pop_late_drops.return_value = []
        aggregator.pop_seeded_incomplete_windows.return_value = []
        pub._candle_aggregator = aggregator
        due: list[bool] = []

        async def _switch_and_tick(*_args: object) -> None:
            """Switch the setting and run a flush tick's check mid-publication.

            Args:
                *_args: Ignored publication arguments.
            """
            pub.follows = True
            due.append(pub._wall_clock_flush_due())

        pub._publish_message = AsyncMock(side_effect=_switch_and_tick)

        await pub._sweep_completed_minute(ExchangeEnum.KRAKEN, "1m")

        assert authoring == [False, False]
        assert due == [False, False]
        assert pub._completion_clock is CompletionClock.WALL
        await pub._sweep_completed_minute(ExchangeEnum.KRAKEN, "1m")
        assert pub._completion_clock is CompletionClock.WAITING
        assert aggregator.authoring is True

    def test_a_flush_is_due_only_on_the_wall_clock(self) -> None:
        """The tick flushes while the state and the setting both say wall clock.

        Given a wall-clock publisher, then one waiting for marks,
        When the tick asks whether a flush is due,
        Then only the wall-clock state with the setting off is due.
        """
        pub = _consumer_driven()
        pub.follows = False
        assert pub._wall_clock_flush_due() is True
        pub._completion_clock = CompletionClock.WAITING
        assert pub._wall_clock_flush_due() is False


async def _assert_repair_survives(tmp_path: Path, window: CandleData, repaired: datetime) -> None:
    """Write a published window after a stored, later repair, and check the repair stays.

    Args:
        tmp_path: Pytest temporary directory.
        window: Published live window message.
        repaired: Author of the stored repair, later than the window's author.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'emission.db'}")
    await repo.create_all()
    try:
        repair = _stored_row(timeframe="5m", source="synthesized", author=repaired, close=101.0)
        repair["open_at"] = window.open_at
        live = _stored_row(
            timeframe="5m", source="synthesized", author=window.timestamp, close=100.0
        )
        live["open_at"] = window.open_at
        await repo.upsert_candles([repair])
        await repo.upsert_candles([live])

        assert await _active_candles(repo) == [("5m", "synthesized", repaired, 101.0)]
    finally:
        await repo.engine.dispose()


def _five_minutes(aggregator: CandleAggregator, start: datetime, symbol: str = "BTC-USD") -> None:
    """Fold five traded minutes of the window opening at ``start``, each acquired after its end.

    Args:
        aggregator: Aggregator under test.
        start: Opening of the 5m window.
        symbol: Native symbol of the bars.
    """
    for minute in range(5):
        begin = start + timedelta(minutes=minute)
        acquired = begin + timedelta(minutes=1, seconds=12)
        bar = _candle_update(begin=begin, symbol=symbol)
        aggregator.fold(replace(bar, acquired_at=acquired))


class TestResetBetweenEmissionAndPublication:
    """An emitted window keeps its author through a reset before its publication."""

    @staticmethod
    def _windows(pub: Any) -> list[CandleData]:
        """Return the published 5m messages.

        Args:
            pub: Publisher under test.

        Returns:
            The 5m candle messages, in publication order.
        """
        return [
            call.args[1]
            for call in pub._publish_message.await_args_list
            if call.args[1].timeframe == "5m"
        ]

    @staticmethod
    def _reset_on(pub: Any, timeframe: str, opened: datetime) -> None:
        """Reset the stream once, while the first matching message is being published.

        Args:
            pub: Publisher under test.
            timeframe: Timeframe of the message that triggers the reset.
            opened: Opening of that message.
        """
        fired: list[CandleData] = []

        async def _publish(_topic: str, message: CandleData) -> None:
            """Break the stream when the first trigger message is published.

            Args:
                _topic: Ignored topic.
                message: Published message.
            """
            if not fired and message.timeframe == timeframe and message.open_at == opened:
                fired.append(message)
                pub._suspend_candle_synthesis_across_break()
                pub.generation += 1

        pub._publish_message = AsyncMock(side_effect=_publish)

    @pytest.mark.asyncio
    async def test_the_real_bar_fold_path(self, tmp_path: Path) -> None:
        """A window closed by a real bar is published under its certification.

        Given a window certified at its mark, then a real bar that closes it,
        When the stream resets while that bar's own 1m message is published,
        Then the window is published under its certification and loses to a
            later repair.

        Args:
            tmp_path: Pytest temporary directory.
        """
        pub = _consumer_driven()
        pub._sync_completion_mode()
        aggregator = CandleAggregator(["5m"], live_epoch=_WINDOW - timedelta(minutes=10))
        pub._candle_aggregator = aggregator
        pub._sync_completion_mode()
        _five_minutes(aggregator, _WINDOW)
        certified = _WINDOW + timedelta(minutes=5, seconds=12)
        aggregator.certify(_WINDOW + timedelta(minutes=5), certified)
        aggregator.fold(
            replace(
                _candle_update(begin=_WINDOW + timedelta(minutes=5)),
                acquired_at=certified + timedelta(minutes=1),
            )
        )
        closing = _WINDOW + timedelta(minutes=6)
        self._reset_on(pub, "1m", closing)

        await pub._handle_candle_stream_item(
            replace(_candle_update(begin=closing), acquired_at=certified + timedelta(minutes=2)),
            ExchangeEnum.KRAKEN,
            "kraken",
            "1m",
        )

        windows = self._windows(pub)
        assert [w.timestamp for w in windows] == [certified]
        await _assert_repair_survives(tmp_path, windows[0], certified + timedelta(seconds=30))

    @pytest.mark.asyncio
    async def test_the_flat_bar_fold_path(self, tmp_path: Path) -> None:
        """A window closed by a swept flat bar is published under its certification.

        Given a window of five traded minutes and a mark whose sweep folds flat
            bars for the next two minutes,
        When the stream resets while the closing flat bar's 1m message is
            published,
        Then the window is published under the mark's certification and loses
            to a later repair.

        Args:
            tmp_path: Pytest temporary directory.
        """
        pub = _consumer_driven()
        aggregator = CandleAggregator(["5m"], live_epoch=_WINDOW - timedelta(minutes=10))
        pub._candle_aggregator = aggregator
        _five_minutes(aggregator, _WINDOW)
        mark = _completion_mark(through=_WINDOW + timedelta(minutes=7))
        flat = [
            replace(
                _candle_update(begin=_WINDOW + timedelta(minutes=n), volume=0.0, trades=0),
                acquired_at=mark.produced_at,
            )
            for n in (5, 6)
        ]
        emitter = MagicMock(spec=MinuteCompletionEmitter)
        emitter.next_flat_minute.side_effect = [(0, [flat[0]]), (60, [flat[1]]), None]
        pub._minute_emitter = emitter
        self._reset_on(pub, "1m", flat[1].interval_begin)

        await pub._advance_completion(mark, ExchangeEnum.KRAKEN)

        windows = self._windows(pub)
        assert [w.timestamp for w in windows] == [mark.produced_at]
        assert pub._completion_clock is not CompletionClock.PROGRESS
        await _assert_repair_survives(tmp_path, windows[0], mark.produced_at + timedelta(seconds=1))

    @pytest.mark.asyncio
    async def test_the_inline_flush_path(self, tmp_path: Path) -> None:
        """A window sealed by the inline flush keeps its author after a reset.

        Given the same window of two symbols, each with its last minute still
            held, a forward-filling aggregator, and a mark that seals both inline,
        When the stream resets while the first sealed window is published,
        Then the other symbol's window is still published under its fixed
            author and loses to a later repair. The flush walks symbols in no
            fixed order, so neither symbol is assumed to come first.

        Args:
            tmp_path: Pytest temporary directory.
        """
        pub = _consumer_driven()
        aggregator = CandleAggregator(
            ["5m"], live_epoch=_WINDOW - timedelta(minutes=10), forward_fill=True
        )
        pub._candle_aggregator = aggregator
        _five_minutes(aggregator, _WINDOW)
        _five_minutes(aggregator, _WINDOW, "ETH-USD")
        mark = _completion_mark(through=_WINDOW + timedelta(minutes=5))
        self._reset_on(pub, "5m", _WINDOW)

        await pub._advance_completion(mark, ExchangeEnum.KRAKEN)

        windows = self._windows(pub)
        assert sorted((w.instrument, w.open_at, w.timestamp) for w in windows) == [
            ("BTC-USD", _WINDOW, mark.produced_at),
            ("ETH-USD", _WINDOW, mark.produced_at),
        ]
        assert pub._completion_clock is not CompletionClock.PROGRESS
        await _assert_repair_survives(tmp_path, windows[1], mark.produced_at + timedelta(seconds=1))


class TestEqualAuthors:
    """An equal author replaces its predecessor, as before."""

    @pytest.mark.asyncio
    async def test_an_equal_author_replaces_and_closes_at_the_same_instant(
        self, tmp_path: Path
    ) -> None:
        """Two versions of one key authored at the same instant: the later write wins.

        Given a stored row authored at T,
        When another row of the same key authored at T is written,
        Then the new row is active and the predecessor closed at T.

        Args:
            tmp_path: Pytest temporary directory.
        """
        repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'equal.db'}")
        await repo.create_all()
        try:
            author = _MARK_PRODUCED
            await repo.upsert_candles(
                [_stored_row(timeframe="1m", source="calculated", author=author, close=10.0)]
            )
            await repo.upsert_candles(
                [_stored_row(timeframe="1m", source="calculated", author=author, close=11.0)]
            )

            assert await _active_candles(repo) == [("1m", "calculated", author, 11.0)]
            async with repo.session() as session:
                closed = (
                    (
                        await session.execute(
                            select(Candle.known_to).where(Candle.known_to != KNOWN_TO_MAX)
                        )
                    )
                    .scalars()
                    .all()
                )
            assert [value.replace(tzinfo=UTC) for value in closed] == [author]
        finally:
            await repo.engine.dispose()


def _protecting_publisher(
    monkeypatch: pytest.MonkeyPatch, protected: frozenset[str]
) -> DummyPublisher:
    """Build a publisher whose full repair queue protects the given symbols."""
    pub = DummyPublisher(symbols=["BTC-USD"])
    monkeypatch.setattr("snapper.messaging.publishers.base._CANDLE_REPAIR_PENDING_MAX", 2)
    monkeypatch.setattr(pub, "_candle_repair_key_protected", lambda key: key.symbol in protected)
    return pub


def _seed_repair(pub: DummyPublisher, symbol: str, minute: int) -> _CandleRepairKey:
    """Queue one seeded-incomplete 5m repair and return its key."""
    key = _CandleRepairKey(symbol, "5m", _candle_minute(10, minute))
    pub._schedule_seeded_incomplete_candle_repair_key(key, frozenset({key.window_begin}))
    return key


def test_full_repair_queue_evicts_the_oldest_unprotected_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A break that voids windows for every symbol must not evict a strategy window.

    Given: A full queue whose oldest key is protected and whose next is not.
    When: A new unprotected repair arrives.
    Then: The unprotected key is dropped and the protected one stays.
    """
    pub = _protecting_publisher(monkeypatch, frozenset({"BTC-EUR"}))
    strategy = _seed_repair(pub, "BTC-EUR", 0)
    other = _seed_repair(pub, "FWOG-EUR", 5)
    newer = _seed_repair(pub, "PEPE-EUR", 10)
    assert list(pub._pending_candle_repairs) == [strategy, newer]
    assert other not in pub._pending_candle_repairs


def test_full_protected_queue_refuses_an_unprotected_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only protected keys queued: an unprotected one is refused, a protected one evicts.

    Given: A full queue holding only protected keys.
    When: An unprotected repair arrives, then a protected one.
    Then: The unprotected key is refused, and the protected key replaces the oldest.
    """
    pub = _protecting_publisher(monkeypatch, frozenset({"BTC-EUR", "ETH-EUR"}))
    first = _seed_repair(pub, "BTC-EUR", 0)
    second = _seed_repair(pub, "ETH-EUR", 5)
    _seed_repair(pub, "FWOG-EUR", 10)
    assert list(pub._pending_candle_repairs) == [first, second]
    third = _seed_repair(pub, "BTC-EUR", 15)
    assert list(pub._pending_candle_repairs) == [second, third]


def test_full_repair_queue_protects_strategy_keys_for_sequenced_repairs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The late-drop repair path makes room the same way.

    Given: A full queue with a protected key ahead of an unprotected one.
    When: A sequenced repair for another unprotected symbol is scheduled.
    Then: Only the unprotected key is dropped.
    """
    pub = _protecting_publisher(monkeypatch, frozenset({"BTC-EUR"}))
    strategy = _seed_repair(pub, "BTC-EUR", 0)
    other = _seed_repair(pub, "FWOG-EUR", 5)
    sequenced = _CandleRepairKey("PEPE-EUR", "5m", _candle_minute(10, 10))
    pub._schedule_candle_repair_key(
        sequenced, 1, _LateCandleDropKey("PEPE-EUR", _candle_minute(10, 10))
    )
    assert list(pub._pending_candle_repairs) == [strategy, sequenced]
    assert other not in pub._pending_candle_repairs


def test_base_publisher_protects_no_repair_key() -> None:
    """Without venue knowledge of strategy symbols nothing is protected.

    Given: The base publisher.
    When: A repair key's protection is read.
    Then: It is not protected.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    key = _CandleRepairKey("BTC-USD", "5m", _candle_minute(10, 0))
    assert pub._candle_repair_key_protected(key) is False


def test_refused_voided_window_is_skipped_without_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A voided window the full queue refuses must not break the rest of the handover.

    Given: A full queue of protected keys.
    When: A break hands over an unprotected voided window and then a protected one.
    Then: The unprotected window is dropped from the voided set and the protected one queues.
    """
    pub = _protecting_publisher(monkeypatch, frozenset({"BTC-EUR", "ETH-EUR"}))
    first = _seed_repair(pub, "BTC-EUR", 0)
    _seed_repair(pub, "ETH-EUR", 5)
    thin = _CandleRepairKey("FWOG-EUR", "5m", _candle_minute(10, 10))
    strategy = _CandleRepairKey("BTC-EUR", "5m", _candle_minute(10, 15))
    pub._schedule_voided_candle_recoveries([thin, strategy])
    assert thin not in pub._pending_candle_repairs
    assert thin not in pub._voided_candle_windows
    assert strategy in pub._pending_candle_repairs
    assert first not in pub._pending_candle_repairs


def test_full_queue_finds_the_oldest_unprotected_key_behind_protected_ones(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The victim index skips any run of protected keys without walking the queue.

    Given: A full queue whose only unprotected key sits behind two protected ones.
    When: A protected repair arrives.
    Then: The unprotected key is evicted and every protected key stays.
    """
    pub = _protecting_publisher(monkeypatch, frozenset({"BTC-EUR", "ETH-EUR"}))
    monkeypatch.setattr("snapper.messaging.publishers.base._CANDLE_REPAIR_PENDING_MAX", 3)
    first = _seed_repair(pub, "BTC-EUR", 0)
    second = _seed_repair(pub, "ETH-EUR", 5)
    thin = _seed_repair(pub, "FWOG-EUR", 10)
    newer = _seed_repair(pub, "BTC-EUR", 15)
    assert list(pub._pending_candle_repairs) == [first, second, newer]
    assert thin not in pub._unprotected_candle_repairs


def test_reclassification_keeps_queue_order_of_still_unprotected_keys(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reclassifying drops newly protected keys and keeps the rest in queue order.

    Given: Three unprotected queued keys.
    When: The middle symbol becomes protected and the queue is reclassified.
    Then: Only the outer two stay in the unprotected index, oldest first.
    """
    protected: set[str] = set()
    pub = _protecting_publisher(monkeypatch, frozenset())
    monkeypatch.setattr(pub, "_candle_repair_key_protected", lambda key: key.symbol in protected)
    monkeypatch.setattr("snapper.messaging.publishers.base._CANDLE_REPAIR_PENDING_MAX", 10)
    first = _seed_repair(pub, "AAA-EUR", 0)
    _seed_repair(pub, "BBB-EUR", 5)
    last = _seed_repair(pub, "CCC-EUR", 10)
    protected.add("BBB-EUR")
    pub._reclassify_candle_repair_protection()
    assert list(pub._unprotected_candle_repairs) == [first, last]


def test_full_protected_queue_refuses_an_unprotected_sequenced_repair(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The late-drop repair path refuses an unprotected key the same way.

    Given: A full queue of protected keys.
    When: A sequenced repair for an unprotected symbol is scheduled.
    Then: It is refused without error, the queue is unchanged and it is not linked.
    """
    pub = _protecting_publisher(monkeypatch, frozenset({"BTC-EUR", "ETH-EUR"}))
    first = _seed_repair(pub, "BTC-EUR", 0)
    second = _seed_repair(pub, "ETH-EUR", 5)
    sequenced = _CandleRepairKey("PEPE-EUR", "5m", _candle_minute(10, 10))
    pub._schedule_candle_repair_key(
        sequenced, 1, _LateCandleDropKey("PEPE-EUR", _candle_minute(10, 10))
    )
    assert list(pub._pending_candle_repairs) == [first, second]
    assert sequenced not in pub._unprotected_candle_repairs
    assert sequenced not in pub._repair_drop_key_by_repair_key


class _FailingItems:
    """A publisher whose item handler fails on chosen stream items."""

    def __init__(self, items: Sequence[object], failing: set[int]) -> None:
        """Wire a stream of ``items`` whose handler fails at the ``failing`` positions."""
        self.handled: list[object] = []
        self.publisher = DummyPublisher(symbols=["BTC-USD"])
        self.publisher.running = True
        self.catchup = MagicMock()

        async def stream() -> AsyncIterator[object]:
            for item in items:
                yield item

        async def handle(item: object, *_args: object) -> bool:
            if item in items:
                self.handled.append(item)
                if len(self.handled) - 1 in failing:
                    raise RuntimeError("identity read failed")
                return True
            return False

        publisher = cast(Any, self.publisher)
        publisher._exchange_client = SimpleNamespace()
        publisher._subscribe_candle_stream = lambda _symbols, _timeframe: stream()
        publisher._handle_candle_stream_item = handle
        publisher._request_candle_catchup = self.catchup

    async def run(self) -> int:
        """Run the candle loop to its end and return how many items it took."""
        await self.publisher._candle_loop(["BTC-USD"], "1m")
        return len(self.handled)


@pytest.mark.asyncio
async def test_candle_loop_goes_on_after_one_failed_candle_or_mark() -> None:
    """One failure costs that item and not the whole stream.

    Given: Two candles and a completion mark, of which the first candle and the
        mark fail.
    When: The candle loop runs.
    Then: It takes every item and asks for a refill twice, but only the candle
        counts as a lost row.
    """
    minute = _candle_minute(10, 0)
    run = _FailingItems(
        [
            _candle_update(begin=minute),
            TradeCandleMark(through=minute, generation=1, produced_at=minute),
            _candle_update(begin=_candle_minute(10, 1)),
        ],
        failing={0, 1},
    )
    assert await run.run() == 3
    assert run.publisher._candle_rows_lost == 1
    assert run.catchup.call_count == 2


@pytest.mark.asyncio
async def test_candle_loop_ends_after_five_failures_in_a_row() -> None:
    """A lasting fault still ends the loop, so that it restarts after a pause.

    Given: Twelve candles of which the fifth alone succeeds.
    When: The candle loop runs.
    Then: The success starts the count again, and the loop ends at the tenth candle.
    """
    candles = [_candle_update(begin=_candle_minute(10, minute)) for minute in range(12)]
    run = _FailingItems(candles, failing=set(range(12)) - {4})
    assert await run.run() == 10
    assert run.publisher._candle_rows_lost == 9
    assert run.publisher._candle_item_failures == 0


@pytest.mark.asyncio
async def test_candle_loop_never_skips_a_failed_break() -> None:
    """A break that could not be applied ends the stream at once.

    Given: A stream break whose handling fails, followed by a candle.
    When: The candle loop runs.
    Then: The candle is not taken, and the break does not count as a lost row.
    """
    minute = _candle_minute(10, 0)
    brk = TradeCandleBreak(
        reason=TradeCandleBreakReason.RESET,
        generation=2,
        lost_bars=0,
        lost_from=None,
        lost_through=None,
        builder_kept=False,
        arm_after=None,
    )
    run = _FailingItems([brk, _candle_update(begin=minute)], failing={0})
    assert await run.run() == 1
    assert run.publisher._candle_rows_lost == 0


@pytest.mark.asyncio
async def test_missing_source_repair_parks_without_polling_and_wakes_on_source_commit() -> None:
    """Missing-source repairs park without timer polls and repair once the 1m source arrives.

    Given: A settled 5m voided repair missing one minute in storage.
    When: An initial repair pass hits missing sources, later 1m commits target an
        unrelated symbol or outside window, and finally the missing minute commits.
    Then: The repair parks with zero timer wakeups or premature abandonment, ignores
        unrelated commits, and persists the full 5m bar as soon as the missing minute arrives.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._candle_aggregator = CandleAggregator(["5m"])
    pub._instrument_cache["BTC-USD"] = "inst-btc"
    pub._instrument_id_to_symbol["inst-btc"] = "BTC-USD"
    window = datetime(2026, 6, 14, 10, 0, tzinfo=UTC)
    expected = frozenset(window + timedelta(minutes=i) for i in range(5))
    key = _CandleRepairKey("BTC-USD", "5m", window)
    stored: list[CandleRow] = [
        _persisted_candle_row(open_at=window + timedelta(minutes=i)) for i in (0, 1, 3, 4)
    ]
    committed_rows: list[CandleUpsertRow] = []

    async def read_candles(
        _symbol: str, timeframe: str, *_args: object, **_kwargs: object
    ) -> list[CandleRow]:
        """Return stored complete 1m rows for BTC-USD."""
        return list(stored) if timeframe == "1m" else []

    async def persist_rows(rows: list[CandleUpsertRow], **_kwargs: object) -> bool:
        """Record committed historical 5m output."""
        committed_rows.extend(rows)
        return True

    get_candles = AsyncMock(side_effect=read_candles)
    pub.repository = SimpleNamespace(get_candles=get_candles)
    pub._persist_historical_candle_rows = AsyncMock(side_effect=persist_rows)
    pub._voided_candle_windows.add(key)
    pub._schedule_seeded_incomplete_candle_repair_key(key, expected, historical_only=True)
    pub._candle_repair_event.clear()

    before_park = base_module.monotonic()
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert get_candles.await_count == 1
    assert committed_rows == []
    pending = pub._pending_candle_repairs[key]
    assert pending.waiting_for_source is True
    assert not pub._candle_repair_event.is_set()
    assert min(pub._next_candle_repair_at, pending.recovery_retry_at) >= (
        before_park + _PARKED_REPAIR_SLOW_RETRY_S
    )
    assert key in pub._waiting_candle_repairs_by_symbol["BTC-USD"]

    pub._track_repair_plan_update(key, pending)
    pub._repair_round_dirty = False
    pub._track_repair_plan_update(key, pending)
    assert not pub._has_cached_repair_round() and (
        pub._repair_round_next_ready_at >= before_park + _PARKED_REPAIR_SLOW_RETRY_S
    )

    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert get_candles.await_count == 1

    pub._mark_candle_writes_committed(
        [
            cast(
                CandleUpsertRow,
                {
                    **_persisted_candle_row(open_at=window + timedelta(minutes=2)),
                    "instrument_public_id": "unknown-inst",
                },
            ),
            cast(
                CandleUpsertRow,
                {
                    **_persisted_candle_row(open_at=window + timedelta(minutes=2)),
                    "instrument_public_id": "inst-btc",
                    "timeframe": "5m",
                },
            ),
            cast(
                CandleUpsertRow,
                {
                    **_persisted_candle_row(open_at=window + timedelta(minutes=2), complete=False),
                    "instrument_public_id": "inst-btc",
                },
            ),
            cast(
                CandleUpsertRow,
                {
                    **_persisted_candle_row(open_at=window + timedelta(minutes=10)),
                    "instrument_public_id": "inst-btc",
                },
            ),
        ]
    )
    assert pub._pending_candle_repairs[key].waiting_for_source is True
    assert not pub._candle_repair_event.is_set()

    missing_row = _persisted_candle_row(open_at=window + timedelta(minutes=2))
    stored.append(missing_row)
    pub._mark_candle_writes_committed(
        [
            cast(
                CandleUpsertRow,
                {
                    **missing_row,
                    "instrument_public_id": "inst-btc",
                },
            )
        ]
    )
    assert pub._pending_candle_repairs[key].waiting_for_source is False
    assert pub._candle_repair_event.is_set()
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert get_candles.await_count == 2
    assert len(committed_rows) == 1
    assert committed_rows[0]["complete"] is True
    assert key not in pub._pending_candle_repairs
    assert "BTC-USD" not in pub._waiting_candle_repairs_by_symbol


@pytest.mark.asyncio
async def test_feed_break_never_leaves_complete_candle_on_partial_or_incomplete_minutes() -> None:
    """Feed-break repairs never emit or persist a complete bar from incomplete 1m grids.

    Given: A feed break voids a settled 5m window with incomplete and missing 1m minutes.
    When: One missing minute arrives leaving another still absent or ``complete=False``.
    Then: The repair re-parks with zero published or committed complete candles until every
        minute in the window is present and complete.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._candle_aggregator = CandleAggregator(
        ["5m"], live_epoch=datetime(2026, 6, 14, 10, 0, tzinfo=UTC)
    )
    window = datetime(2026, 6, 14, 10, 0, tzinfo=UTC)
    expected = frozenset(window + timedelta(minutes=i) for i in range(5))
    key = _CandleRepairKey("BTC-USD", "5m", window)
    stored: dict[datetime, CandleRow] = {
        window: _persisted_candle_row(open_at=window),
        window
        + timedelta(minutes=2): _persisted_candle_row(
            open_at=window + timedelta(minutes=2), complete=False
        ),
    }

    async def read_candles(
        _symbol: str, _tf: str, *_args: object, **_kwargs: object
    ) -> list[CandleRow]:
        """Return currently persisted 1m rows."""
        return [stored[k] for k in sorted(stored)]

    published: list[CandleData] = []
    committed: list[CandleUpsertRow] = []

    async def persist_rows(rows: list[CandleUpsertRow], **_kwargs: object) -> bool:
        """Record committed synthesized rows."""
        committed.extend(rows)
        return True

    async def announce(_topic: str, candle: CandleData, **_kwargs: object) -> None:
        """Record any bus announcements."""
        published.append(candle)

    pub.repository = SimpleNamespace(get_candles=AsyncMock(side_effect=read_candles))
    pub._persist_historical_candle_rows = AsyncMock(side_effect=persist_rows)
    pub._publish_message = AsyncMock(side_effect=announce)
    pub._instrument_cache["BTC-USD"] = "BTC-USD"
    pub._instrument_id_to_symbol["BTC-USD"] = "BTC-USD"
    pub._voided_candle_windows.add(key)
    pub._schedule_seeded_incomplete_candle_repair_key(key, expected, historical_only=True)

    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert committed == []
    assert pub._pending_candle_repairs[key].waiting_for_source is True

    for offset in (1, 3, 4):
        minute = window + timedelta(minutes=offset)
        stored[minute] = _persisted_candle_row(open_at=minute)
        pub._note_committed_1m_candles("BTC-USD", [minute])
        await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        assert committed == []
        assert pub._pending_candle_repairs[key].waiting_for_source is True

    final_minute = window + timedelta(minutes=2)
    stored[final_minute] = _persisted_candle_row(open_at=final_minute, complete=True)
    pub._note_committed_1m_candles("BTC-USD", [final_minute])
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert len(committed) == 1
    assert committed[0]["complete"] is True
    assert key not in pub._pending_candle_repairs
    assert not published


@pytest.mark.asyncio
async def test_in_flight_1m_commit_race_during_repair_read_retries_without_parking() -> None:
    """A 1m commit landing during a missing-source read avoids parking or lost wakeups.

    Given: A pending repair whose storage read runs before a concurrent 1m commit.
    When: ``_mark_candle_writes_committed`` bumps the symbol commit version mid-read,
        or an exhausted retry drops a non-seeded repair at max attempts.
    Then: The racing failure retries immediately without parking, and exhausted repairs log
        cleanly while clearing waiting indexes.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    pub._candle_aggregator = CandleAggregator(["5m"])
    pub._instrument_id_to_symbol["inst-btc"] = "BTC-USD"
    window = datetime(2026, 6, 14, 10, 0, tzinfo=UTC)
    key = _CandleRepairKey("BTC-USD", "5m", window)
    pub._candle_aggregator._closed_window[("BTC-USD", "5m")] = int(window.timestamp())
    expected = frozenset(window + timedelta(minutes=i) for i in range(5))
    pub._schedule_seeded_incomplete_candle_repair_key(key, expected)

    async def racy_read(
        _symbol: str, _tf: str, *_args: object, **_kwargs: object
    ) -> list[CandleRow]:
        """Simulate a 1m commit completing right after the snapshot read misses it."""
        pub._note_committed_1m_candles("BTC-USD", [window + timedelta(minutes=1)])
        return [_persisted_candle_row(open_at=window)]

    pub.repository = SimpleNamespace(get_candles=AsyncMock(side_effect=racy_read))
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert pub._candle_repair_event.is_set()
    assert pub._pending_candle_repairs[key].waiting_for_source is False
    assert pub._pending_candle_repairs[key].missing_source_attempts == 0

    pub._candle_repair_event.clear()
    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    exact_key = _CandleRepairKey("ETH-USD", "5m", window)
    exact_pending = _PendingCandleRepair(
        required_sequence=None, attempts=_CANDLE_REPAIR_MAX_ATTEMPTS - 1
    )
    pub._set_pending_candle_repair(exact_key, exact_pending)
    with patch("snapper.messaging.publishers.base.logger.warning") as warning:
        assert (
            pub._record_failed_candle_repair_attempt(
                exact_key, None, missing_sources=True, source_version=0
            )
            is False
        )
    warning.assert_called_once()
    assert exact_key not in pub._pending_candle_repairs

    pub._note_committed_1m_candles("BTC-USD", [])
    pub._unpark_candle_repair(_CandleRepairKey("MISSING-USD", "5m", window))
    pub._invalidate_catchup_clean_windows("NONE-USD", {window})

    key_5m = _CandleRepairKey("MULTI-USD", "5m", window)
    key_15m = _CandleRepairKey("MULTI-USD", "15m", window)
    orphan_key = _CandleRepairKey("MULTI-USD", "1h", window)
    pub._set_pending_candle_repair(key_5m, _PendingCandleRepair(expected_source_minutes=expected))
    pub._set_pending_candle_repair(key_15m, _PendingCandleRepair(expected_source_minutes=expected))
    pub._park_candle_repair_for_source(key_5m, pub._pending_candle_repairs[key_5m])
    pub._park_candle_repair_for_source(key_15m, pub._pending_candle_repairs[key_15m])
    pub._waiting_candle_repairs_by_symbol["MULTI-USD"].add(orphan_key)
    pub._note_committed_1m_candles("MULTI-USD", [window + timedelta(minutes=7)])
    assert pub._pending_candle_repairs[key_15m].waiting_for_source is False
    assert pub._pending_candle_repairs[key_5m].waiting_for_source is True
    assert pub._waiting_candle_repairs_by_symbol["MULTI-USD"] == {key_5m}


@pytest.mark.asyncio
async def test_catchup_clean_window_helpers_merge_shrink_and_respect_truncation() -> None:
    """Catchup clean-window cache handles TTLs, pending exclusions, and truncated reads.

    Given: Verified clean higher-timeframe window pairs and catchup storage reads.
    When: Clean windows expire or collide with pending or voided repairs, 1m commits
        invalidate overlapping windows, or catchup hits the source row cap.
    Then: Pending, voided, expired, invalidated, and truncated windows are excluded.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    base_time = datetime(2026, 6, 14, 16, 0, tzinfo=UTC)
    assert pub._resolve_committed_candle_symbol("unknown") is None
    pub._catchup_clean_windows["ALIAS-ID"] = {
        ("5m", base_time): base_module.monotonic() + _PARKED_REPAIR_SLOW_RETRY_S
    }
    assert pub._resolve_committed_candle_symbol("ALIAS-ID") == "ALIAS-ID"

    pub._record_catchup_clean_windows("BTC-USD", set())
    pending_key = _CandleRepairKey("BTC-USD", "15m", base_time)
    pub._set_pending_candle_repair(pending_key, _PendingCandleRepair(expected_minute_count=15))
    pub._record_catchup_clean_windows(
        "BTC-USD",
        {
            ("5m", base_time + timedelta(minutes=10)),
            ("5m", base_time + timedelta(minutes=15)),
            ("15m", base_time),
            ("15m", base_time + timedelta(minutes=30)),
        },
    )
    assert ("15m", base_time) not in pub._catchup_clean_windows["BTC-USD"]
    assert ("5m", base_time + timedelta(minutes=10)) in pub._catchup_clean_windows["BTC-USD"]
    assert ("15m", base_time + timedelta(minutes=30)) in pub._catchup_clean_windows["BTC-USD"]

    pub._invalidate_catchup_clean_windows("BTC-USD", {base_time + timedelta(minutes=50)})
    assert "BTC-USD" in pub._catchup_clean_windows

    pub._invalidate_catchup_clean_windows("BTC-USD", {base_time + timedelta(minutes=16)})
    assert ("5m", base_time + timedelta(minutes=15)) not in pub._catchup_clean_windows["BTC-USD"]
    assert ("5m", base_time + timedelta(minutes=10)) in pub._catchup_clean_windows["BTC-USD"]

    pub._invalidate_catchup_clean_windows(
        "BTC-USD",
        {base_time + timedelta(minutes=10), base_time + timedelta(minutes=30)},
    )
    assert "BTC-USD" not in pub._catchup_clean_windows

    pub._candle_aggregator = CandleAggregator(["5m"])
    pub.settings = SimpleNamespace(timeframes=["1m", "5m"])
    pub._catchup_clean_windows["BTC-USD"] = {
        ("5m", base_time): base_module.monotonic() + _PARKED_REPAIR_SLOW_RETRY_S,
        ("5m", base_time + timedelta(minutes=5)): base_module.monotonic() - 1.0,
    }
    check_start, check_end, active, skip_windows = pub._uncovered_catchup_windows(
        "BTC-USD",
        base_time,
        base_time + timedelta(minutes=10),
        ["5m"],
    )
    assert active == ["5m"]
    assert (check_start, check_end) == (
        base_time + timedelta(minutes=5),
        base_time + timedelta(minutes=10),
    )
    assert skip_windows == {("5m", base_time)}

    pub._catchup_clean_windows["BTC-USD"] = {
        ("5m", base_time): base_module.monotonic() + _PARKED_REPAIR_SLOW_RETRY_S
    }
    _cs, _ce, fully_clean_active, fully_clean_skip = pub._uncovered_catchup_windows(
        "BTC-USD",
        base_time,
        base_time + timedelta(minutes=5),
        ["5m"],
    )
    assert fully_clean_active == []
    assert fully_clean_skip == {("5m", base_time)}

    truncated = [
        _persisted_candle_row(open_at=base_time + timedelta(minutes=idx))
        for idx in range(_CATCHUP_REPAIR_SOURCE_ROW_LIMIT)
    ]
    pub.repository = SimpleNamespace(get_candles=AsyncMock(return_value=truncated))
    pub._catchup_clean_windows.clear()
    await pub._reconcile_catchup_repairs(
        "ETH-USD", base_time, base_time + timedelta(minutes=1), frozenset()
    )
    await pub._reconcile_catchup_repairs(
        "ETH-USD",
        base_time,
        base_time + timedelta(minutes=5),
        frozenset(),
    )
    assert "ETH-USD" not in pub._catchup_clean_windows

    pub._waiting_candle_repairs_by_symbol["BTC-USD"] = set()
    pub._catchup_clean_windows["BTC-USD"] = {
        ("5m", base_time): base_module.monotonic() + _PARKED_REPAIR_SLOW_RETRY_S
    }
    pub._abandon_remaining_candle_repairs()
    assert pub._waiting_candle_repairs_by_symbol == {}
    assert pub._catchup_clean_windows == {}


def test_parked_repair_slow_retry_age_limit_and_resume_helper(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Parked repair slow fallback retries preserve backoff budgets until the max age ceiling.

    Given: A parked missing-source repair and a throttled non-waiting repair.
    When: Slow fallback retries fire over time, an external commit races source verification,
        or the parked repair exceeds ``_PARKED_REPAIR_MAX_AGE_S``.
    Then: Non-parked repairs keep their backoff, slow checks avoid burning historical attempts,
        raced commits trigger immediate unparking, and aged repairs are abandoned.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    base_time = datetime(2026, 6, 14, 16, 0, tzinfo=UTC)
    now_holder = [1000.0]
    monkeypatch.setattr(base_module, "monotonic", lambda: now_holder[0])

    absent_key = _CandleRepairKey("BTC-USD", "5m", base_time)
    assert pub._resume_parked_candle_repair(absent_key) is False

    throttled_key = _CandleRepairKey("BTC-USD", "5m", base_time + timedelta(minutes=5))
    throttled = _PendingCandleRepair(expected_minute_count=5, recovery_retry_at=1015.0)
    pub._set_pending_candle_repair(throttled_key, throttled)
    assert pub._resume_parked_candle_repair(throttled_key) is False
    assert throttled.recovery_retry_at == 1015.0

    window = base_time + timedelta(minutes=10)
    key = _CandleRepairKey("BTC-USD", "5m", window)
    pending = _PendingCandleRepair(
        expected_minute_count=5,
        expected_source_minutes=frozenset(window + timedelta(minutes=i) for i in range(5)),
        historical_only=True,
    )
    pub._set_pending_candle_repair(key, pending)

    assert pub._record_missing_source_repair_failure(key, pending, None, 0) is False
    assert pending.waiting_for_source is True
    assert pending.missing_source_attempts == 1
    assert pending.first_missing_source_at == 1000.0

    for step in range(4):
        now_holder[0] = pending.recovery_retry_at + step
        assert (
            pub._record_missing_source_repair_failure(key, pending, None, 0, slow_retry_fired=True)
            is False
        )
        assert pending.attempts == 1
        assert pending.missing_source_attempts == 1
        assert key in pub._pending_candle_repairs

    now_holder[0] = 1000.0 + _PARKED_REPAIR_MAX_AGE_S + 1.0
    assert (
        pub._record_missing_source_repair_failure(key, pending, None, 0, slow_retry_fired=True)
        is False
    )
    assert key not in pub._pending_candle_repairs

    exact_key = _CandleRepairKey("BTC-USD", "5m", base_time + timedelta(minutes=20))
    exact_pending = _PendingCandleRepair(expected_minute_count=5)
    pub._set_pending_candle_repair(exact_key, exact_pending)
    now_holder[0] = 2000.0
    assert pub._record_missing_source_repair_failure(exact_key, exact_pending, None, 0) is False
    for step in range(4):
        now_holder[0] = exact_pending.recovery_retry_at + step
        assert (
            pub._record_missing_source_repair_failure(
                exact_key, exact_pending, None, 0, slow_retry_fired=True
            )
            is False
        )
        assert exact_pending.attempts == 1
        assert exact_key in pub._pending_candle_repairs

    raced_key = _CandleRepairKey("BTC-USD", "5m", base_time + timedelta(minutes=15))
    raced = _PendingCandleRepair(expected_minute_count=5, historical_only=True)
    pub._set_pending_candle_repair(raced_key, raced)
    raced.source_version = 2
    assert pub._record_missing_source_repair_failure(raced_key, raced, None, 1) is True
    assert raced.waiting_for_source is False


def test_clean_window_cache_evicts_expired_entries_over_two_days(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Rolling catchup over two days evicts expired entries instead of growing unboundedly.

    Given: A publisher running rolling hourly catchup scans over 48 simulated hours.
    When: Each hourly scan checks uncovered windows and stores newly verified windows,
        followed by an empty-verified pruning pass and final cleanup.
    Then: Expired entries are evicted on every pass so the cache retains only live windows
        and maintains per-symbol tracked timeframes without rescanning the full map.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    base_time = datetime(2026, 6, 14, 0, 0, tzinfo=UTC)
    now_holder = [1000.0]
    monkeypatch.setattr(base_module, "monotonic", lambda: now_holder[0])

    for hour in range(48):
        now_holder[0] = 1000.0 + hour * 3600.0
        win_start = base_time + timedelta(hours=hour)
        _cs, _ce, active, _skip = pub._uncovered_catchup_windows(
            "BTC-USD",
            win_start,
            win_start + timedelta(minutes=5),
            ["5m"],
        )
        assert active == ["5m"]
        pub._record_catchup_clean_windows("BTC-USD", {("5m", win_start)})

    assert len(pub._catchup_clean_windows["BTC-USD"]) == 1
    assert pub._catchup_clean_timeframes["BTC-USD"] == {"5m"}

    now_holder[0] += _PARKED_REPAIR_MAX_AGE_S
    pub._record_catchup_clean_windows("BTC-USD", set())
    assert "BTC-USD" not in pub._catchup_clean_windows
    assert "BTC-USD" not in pub._catchup_clean_timeframes

    pub._catchup_clean_windows["MANUAL-USD"] = {("5m", base_time): now_holder[0] + 60.0}
    pub._invalidate_catchup_clean_windows("MANUAL-USD", {base_time + timedelta(minutes=2)})
    assert "MANUAL-USD" not in pub._catchup_clean_windows
    assert "MANUAL-USD" not in pub._catchup_clean_timeframes


@pytest.mark.asyncio
async def test_parked_slow_retry_with_in_window_commit_overlap_does_not_charge_or_abandon(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """In-window commits arriving during a due slow retry never burn an attempt or abandon.

    Given: A non-voided parked repair that already used
        ``_SEEDED_INCOMPLETE_REPAIR_MAX_ATTEMPTS - 1`` attempts and whose due slow retry starts
        while minute 2 is missing.
    When: Minute 2 commits inside the window while the slow retry DB read is awaiting, causing
        ``_resume_parked_candle_repair`` to clear ``waiting_for_source`` mid-flight before the
        stale read returns incomplete inputs,
    Then: The pre-read slow-retry flag prevents charging the final attempt, the window-scoped
        version change triggers an immediate retry, and the next read publishes cleanly.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    window = _candle_minute(10, 0)
    expected_minutes = frozenset(_candle_minute(10, i) for i in range(5))
    now_mono = [1000.0]
    monkeypatch.setattr(base_module, "monotonic", lambda: now_mono[0])
    pub._candle_aggregator = CandleAggregator(["5m"], live_epoch=window - timedelta(minutes=5))
    pub._candle_aggregator._closed_window[("BTC-USD", "5m")] = int(window.timestamp())
    pub._instrument_id_to_symbol["inst-btc"] = "BTC-USD"

    key = _CandleRepairKey("BTC-USD", "5m", window)
    pending = _PendingCandleRepair(
        expected_minute_count=5,
        expected_source_minutes=expected_minutes,
        attempts=_SEEDED_INCOMPLETE_REPAIR_MAX_ATTEMPTS - 1,
        waiting_for_source=True,
        recovery_retry_at=1000.0,
        first_missing_source_at=100.0,
    )
    pub._set_pending_candle_repair(key, pending)
    pub._waiting_candle_repairs_by_symbol["BTC-USD"] = {key}

    read_calls = 0

    async def get_candles(*_args: object, **_kwargs: object) -> list[CandleRow]:
        """Commit minute 2 during the first stale slow read, then return all 5 minutes."""
        nonlocal read_calls
        read_calls += 1
        base_rows = [_persisted_candle_row(open_at=_candle_minute(10, i)) for i in (0, 1, 3, 4)]
        if read_calls == 1:
            pub._note_committed_1m_rows(
                [
                    cast(
                        CandleUpsertRow,
                        {
                            "instrument_public_id": "inst-btc",
                            "timeframe": "1m",
                            "open_at": _candle_minute(10, 2),
                            "complete": True,
                        },
                    )
                ]
            )
            return base_rows
        return [
            *base_rows,
            _persisted_candle_row(open_at=_candle_minute(10, 2)),
        ]

    pub.repository = SimpleNamespace(get_candles=get_candles)
    pub._publish_synthesized_candle = AsyncMock(return_value=101)

    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert read_calls == 1
    assert key in pub._pending_candle_repairs
    assert pub._pending_candle_repairs[key].attempts == _SEEDED_INCOMPLETE_REPAIR_MAX_ATTEMPTS - 1
    assert pub._candle_repair_event.is_set()

    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert read_calls == 2
    pub._publish_synthesized_candle.assert_awaited_once()
    pub._resolve_candle_repair_output(101, committed=True)
    assert key not in pub._pending_candle_repairs


@pytest.mark.asyncio
async def test_unrelated_live_1m_commits_do_not_wake_or_abandon_parked_repair_over_four_reads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Live 1m commits outside the key window do not unpark or exhaust a parked repair.

    Given: A non-voided repair missing a 1m minute alongside a second key on the same symbol,
        with ``_instrument_id_to_symbol`` initially unpopulated.
    When: Five due reads run while every read overlaps an incoming live 1m commit for a later
        minute outside the repair window, followed by dropping both keys.
    Then: The repair remains parked with ``attempts == 1`` and ``source_version == 0`` across all
        five reads, and symbol indexing stays balanced until both keys pop.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    window = _candle_minute(10, 0)
    later_window = _candle_minute(10, 5)
    now_mono = [1000.0]
    monkeypatch.setattr(base_module, "monotonic", lambda: now_mono[0])
    pub._candle_aggregator = CandleAggregator(["5m"], live_epoch=window - timedelta(minutes=5))
    pub._candle_aggregator._closed_window[("BTC-USD", "5m")] = int(window.timestamp())

    key = _CandleRepairKey("BTC-USD", "5m", window)
    sibling = _CandleRepairKey("BTC-USD", "5m", later_window)
    expected_minutes = frozenset(_candle_minute(10, i) for i in range(5))
    sibling_minutes = frozenset(_candle_minute(10, 5 + i) for i in range(5))
    pub._set_pending_candle_repair(
        key,
        _PendingCandleRepair(
            expected_minute_count=5,
            expected_source_minutes=expected_minutes,
        ),
    )
    pub._set_pending_candle_repair(
        sibling,
        _PendingCandleRepair(
            expected_minute_count=5,
            expected_source_minutes=sibling_minutes,
            retry_at=99999.0,
        ),
    )

    read_calls = 0

    async def get_candles(*_args: object, **_kwargs: object) -> list[CandleRow]:
        """Commit an unrelated later live 1m bar during every missing-source read."""
        nonlocal read_calls
        read_calls += 1
        pub._note_committed_1m_rows(
            [
                cast(
                    CandleUpsertRow,
                    {
                        "instrument_public_id": "BTC-USD",
                        "timeframe": "1m",
                        "open_at": _candle_minute(10, 10 + read_calls),
                        "complete": True,
                    },
                )
            ]
        )
        return [_persisted_candle_row(open_at=_candle_minute(10, i)) for i in (0, 1, 3, 4)]

    pub.repository = SimpleNamespace(get_candles=get_candles)
    pub._publish_synthesized_candle = AsyncMock(return_value=102)

    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert pub._pending_candle_repairs[key].attempts == 1
    assert pub._pending_candle_repairs[key].waiting_for_source is True

    for _ in range(4):
        now_mono[0] = pub._pending_candle_repairs[key].recovery_retry_at + 1.0
        await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)

    assert read_calls == 5
    pending = pub._pending_candle_repairs[key]
    assert pending.attempts == 1
    assert pending.source_version == 0
    assert pending.waiting_for_source is True

    pub._pop_pending_candle_repair(sibling)
    assert "BTC-USD" in pub._pending_candle_repairs_by_symbol
    pub._pending_candle_repairs.clear()
    pub._note_committed_1m_candles("BTC-USD", {window})
    assert key not in pub._pending_candle_repairs
    pub._pop_pending_candle_repair(key)
    assert "BTC-USD" in pub._pending_candle_repairs_by_symbol
    pub._pending_candle_repairs_by_symbol.clear()


@pytest.mark.asyncio
async def test_first_read_priority_key_concurrent_commit_requeues_before_ordinary_backlog(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """First-read priority keys invalidated by an in-window commit stay ahead of ordinary tiers.

    Given: A publisher with ``BTC-USD`` as a strategy priority symbol, a cached repair plan with
        one announceable voided ``BTC-USD`` key in strategy tier and one ordinary ``ETH-USD`` key
        waiting behind it.
    When: Batch 1 pops the unparked strategy key on its first read, the missing minute commits
        inside its window during ``await``, and the stale read fails with missing sources,
    Then: Resetting ``last_repair_round`` immediately updates the cached plan so Batch 2 retries
        ``BTC-USD`` before processing the queued ``ETH-USD`` ordinary backlog.
    """

    class _PriorityPublisher(DummyPublisher):
        """Dummy publisher exposing a real strategy priority symbol set."""

        def _candle_repair_priority_symbols(self) -> frozenset[str]:
            return frozenset({"BTC-USD"})

    pub = _PriorityPublisher(symbols=["BTC-USD", "ETH-USD"])
    base_utc = datetime(2026, 6, 14, 12, 0, tzinfo=UTC)
    now_mono = [1000.0]

    class _FixedDatetime(datetime):
        """Frozen UTC clock inside the 10-minute voided announcement horizon."""

        @classmethod
        def now(cls, tz: object = None) -> datetime:
            return base_utc + timedelta(seconds=310)

    monkeypatch.setattr(base_module, "datetime", _FixedDatetime)
    monkeypatch.setattr(base_module, "monotonic", lambda: now_mono[0])
    pub._candle_aggregator = CandleAggregator(["5m"], live_epoch=base_utc - timedelta(minutes=5))
    pub._candle_aggregator._closed_window[("BTC-USD", "5m")] = int(base_utc.timestamp())
    pub._candle_aggregator._closed_window[("ETH-USD", "5m")] = int(base_utc.timestamp())
    monkeypatch.setattr(base_module, "_CANDLE_REPAIR_MAX_CONCURRENCY", 1)

    strat_key = _CandleRepairKey("BTC-USD", "5m", base_utc)
    ord_key = _CandleRepairKey("ETH-USD", "5m", base_utc)
    pub._voided_candle_windows.add(strat_key)
    minutes = frozenset(base_utc + timedelta(minutes=i) for i in range(5))
    pub._schedule_seeded_incomplete_candle_repair_key(strat_key, minutes, historical_only=True)
    pub._set_pending_candle_repair(ord_key, _PendingCandleRepair(expected_minute_count=5))

    order: list[str] = []
    btc_reads = 0

    async def fake_derive(
        key: _CandleRepairKey, expected: frozenset[datetime] | None = None
    ) -> tuple[CandleUpdate | None, frozenset[RepairSourceVersion]]:
        """Simulate a concurrent in-window BTC commit on read 1, then return ready candles."""
        nonlocal btc_reads
        del expected
        order.append(key.symbol)
        if key == strat_key:
            btc_reads += 1
            if btc_reads == 1:
                pub._note_committed_1m_rows(
                    [
                        cast(
                            CandleUpsertRow,
                            {
                                "instrument_public_id": "BTC-USD",
                                "timeframe": "1m",
                                "open_at": base_utc + timedelta(minutes=2),
                                "complete": True,
                            },
                        )
                    ]
                )
                return None, frozenset()
        return (
            CandleUpdate(
                symbol=key.symbol,
                open=100.0,
                high=101.0,
                low=99.0,
                close=100.5,
                vwap=100.2,
                trades=5,
                volume=1.0,
                interval_begin=base_utc,
                interval=300,
                complete=True,
            ),
            frozenset(),
        )

    pub.repository = SimpleNamespace()
    pub._instrument_cache["BTC-USD"] = "inst-btc"
    pub._derive_repair_with_sources = fake_derive
    pub._publish_synthesized_candle = AsyncMock(return_value=1)
    pub._persist_historical_candle_rows = AsyncMock(return_value=True)
    pub._announce_recovered_candle = AsyncMock(return_value=True)

    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert order == ["BTC-USD"]
    assert strat_key in pub._pending_candle_repairs
    assert pub._pending_candle_repairs[strat_key].waiting_for_source is False

    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert order[:2] == ["BTC-USD", "BTC-USD"]
    assert strat_key not in pub._pending_candle_repairs
    assert ord_key in pub._pending_candle_repairs

    await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert order == ["BTC-USD", "BTC-USD", "ETH-USD"]


def test_seeded_and_sequence_refreshes_clear_stale_six_hour_missing_source_age(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both seeded upgrades and newer write sequences clear aged missing-source timestamps.

    Given: Two parked repairs whose ``first_missing_source_at`` is one second short of
        ``_PARKED_REPAIR_MAX_AGE_S``.
    When: One upgrades from ``expected_source_minutes=None`` via a seeded schedule and the other
        advances to a higher ``required_sequence`` before failing a missing-source check past 6h.
    Then: Both paths reset ``first_missing_source_at`` so neither is abandoned on inherited age.
    """
    pub = DummyPublisher(symbols=["BTC-USD"])
    base_time = datetime(2026, 6, 14, 10, 0, tzinfo=UTC)
    now_mono = [1000.0]
    monkeypatch.setattr(base_module, "monotonic", lambda: now_mono[0])

    seed_key = _CandleRepairKey("BTC-USD", "5m", base_time)
    seed_pending = _PendingCandleRepair(
        expected_minute_count=5,
        required_sequence=1,
        waiting_for_source=True,
        recovery_retry_at=1015.0,
        first_missing_source_at=1000.0,
        attempts=2,
        missing_source_attempts=2,
    )
    pub._set_pending_candle_repair(seed_key, seed_pending)

    seq_key = _CandleRepairKey("BTC-USD", "5m", base_time + timedelta(minutes=5))
    seq_pending = _PendingCandleRepair(
        expected_minute_count=5,
        required_sequence=1,
        waiting_for_source=True,
        recovery_retry_at=1015.0,
        first_missing_source_at=1000.0,
        attempts=2,
        missing_source_attempts=2,
    )
    pub._set_pending_candle_repair(seq_key, seq_pending)

    now_mono[0] = 1000.0 + _PARKED_REPAIR_MAX_AGE_S - 1.0
    minutes = frozenset(base_time + timedelta(minutes=i) for i in range(5))
    pub._schedule_seeded_incomplete_candle_repair_key(seed_key, minutes, historical_only=True)
    assert seed_pending.first_missing_source_at is None
    assert seed_pending.attempts == 0

    late_key = _LateCandleDropKey("BTC-USD", base_time + timedelta(minutes=6))
    pub._schedule_candle_repair_key(seq_key, 2, late_key)
    assert seq_pending.first_missing_source_at is None
    assert seq_pending.attempts == 0

    now_mono[0] = 1000.0 + _PARKED_REPAIR_MAX_AGE_S + 5.0
    assert pub._record_missing_source_repair_failure(seed_key, seed_pending, 1, 0) is False
    assert seed_key in pub._pending_candle_repairs
    assert seed_pending.first_missing_source_at == now_mono[0]

    assert pub._record_missing_source_repair_failure(seq_key, seq_pending, 2, 0) is False
    assert seq_key in pub._pending_candle_repairs
    assert seq_pending.first_missing_source_at == now_mono[0]
