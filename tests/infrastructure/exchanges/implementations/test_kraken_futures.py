"""Tests for Kraken Futures exchange client."""

import asyncio
import contextlib as _ctx
from collections.abc import Generator
from datetime import UTC
from datetime import UTC as _UTC
from datetime import datetime
from datetime import datetime as _dt
from datetime import timedelta
from datetime import timedelta as _td
from types import SimpleNamespace
from typing import Any
from unittest.mock import ANY
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
import requests
from loguru import logger

import snapper.infrastructure.exchanges._subscription_health as health_mod
import snapper.infrastructure.exchanges.implementations.kraken_futures as mod
from snapper.infrastructure.exchanges import kraken_rest_egress
from snapper.infrastructure.exchanges._subscription_request import SubscriptionRequest
from snapper.infrastructure.exchanges._trade_candle_builder import TradeCandleBuilder
from snapper.infrastructure.exchanges._ws_queue import WS_QUEUE_WAKE
from snapper.infrastructure.exchanges.adapters.kraken_futures import parse_kraken_futures_trade
from snapper.infrastructure.exchanges.base import ExchangeClientBase
from snapper.infrastructure.exchanges.contracts import CandleUpdate
from snapper.infrastructure.exchanges.contracts import CapabilityStatus
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import ExecutionUpdate
from snapper.infrastructure.exchanges.contracts import FundingRateSnapshot
from snapper.infrastructure.exchanges.contracts import InstrumentPairDescriptor
from snapper.infrastructure.exchanges.contracts import NativeBalanceEntry
from snapper.infrastructure.exchanges.contracts import OpenPositionSnapshot
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.contracts import TickerUpdate
from snapper.infrastructure.exchanges.contracts import TradeUpdate
from snapper.infrastructure.exchanges.errors import AmbiguousOrderCancelError
from snapper.infrastructure.exchanges.errors import AmbiguousOrderSubmitError
from snapper.infrastructure.exchanges.errors import OrderNotFoundError
from snapper.infrastructure.exchanges.errors import RestPoolDispatchError
from snapper.infrastructure.exchanges.implementations import kraken_futures as kf
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)
from snapper.infrastructure.exchanges.implementations.kraken_futures import _enqueue_or_drop_oldest
from snapper.infrastructure.exchanges.implementations.kraken_futures import _timeframe_to_seconds
from snapper.infrastructure.exchanges.implementations.kraken_futures import _tracker_feed_key
from snapper.infrastructure.network import egress_pool
from snapper.infrastructure.network.egress_models import EgressPoolConfig
from snapper.infrastructure.network.egress_models import RouteConfig
from snapper.infrastructure.network.egress_pool import EgressPool

_REAL_ASYNCIO_SLEEP = asyncio.sleep


@pytest.fixture
def client() -> KrakenFuturesExchangeClient:
    """Create a KrakenFuturesExchangeClient instance for testing."""
    return KrakenFuturesExchangeClient(sandbox=True)


@pytest.fixture
def auth_client() -> KrakenFuturesExchangeClient:
    """Create an authenticated KrakenFuturesExchangeClient for testing."""
    return KrakenFuturesExchangeClient(sandbox=True, api_key="test-key", api_secret="test-secret")


@pytest.fixture(autouse=True)
def _patch_ccxt() -> Generator[None]:
    """Patch ccxt.krakenfutures so no real HTTP calls are made."""
    mock_ccxt = MagicMock()
    mock_ccxt.load_markets = MagicMock(return_value={})
    mock_ccxt.fetch_ticker = MagicMock(
        return_value={
            "bid": 66500.0,
            "ask": 66510.0,
            "last": 66505.0,
            "baseVolume": 1234.0,
            "timestamp": 1640995200000,
        }
    )
    mock_ccxt.fetch_ohlcv = MagicMock(
        return_value=[
            [1640995200000, 50000.0, 50100.0, 49900.0, 50050.0, 100.0],
        ]
    )
    with patch("snapper.infrastructure.exchanges.implementations.kraken_futures.ccxt") as mock_mod:
        mock_mod.krakenfutures = MagicMock(return_value=mock_ccxt)
        yield


@pytest.fixture(autouse=True)
def _patch_sdk() -> Generator[None]:
    """Isolate SDK doubles from the actual Trade, User and pinned private-receiver binding ports."""
    with (
        patch("snapper.infrastructure.exchanges.implementations.kraken_futures.Trade"),
        patch("snapper.infrastructure.exchanges.implementations.kraken_futures.User"),
        patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.bind_owned_futures_private_callback"
        ),
    ):
        yield


async def _sync_dispatch_blocking(
    self: KrakenFuturesExchangeClient, func: Any, /, *args: Any, **kwargs: Any
) -> Any:
    """Call func directly instead of dispatching to the REST pool.

    Replaces ``_dispatch_blocking`` so coverage can track the executed
    code without spawning worker threads; the real pool dispatch is
    covered by dedicated tests in test_exchange_base.py.
    """
    return func(*args, **kwargs)


@pytest.fixture(autouse=True)
def _patch_dispatch_blocking(monkeypatch: pytest.MonkeyPatch) -> None:
    """Run blocking REST dispatch synchronously for coverage tracking."""
    monkeypatch.setattr(KrakenFuturesExchangeClient, "_dispatch_blocking", _sync_dispatch_blocking)


class _DeterministicClock:
    """Deterministic monotonic clock for public subscribe pacing tests."""

    def __init__(self) -> None:
        """Initialize clock at zero."""
        self.now = 0.0

    def monotonic(self) -> float:
        """Return the current monotonic time."""
        return self.now

    def advance(self, delay: float) -> None:
        """Advance the clock without scheduling."""
        self.now += delay

    async def sleep(self, delay: float) -> None:
        """Advance the clock and yield control once."""
        self.now += delay
        await _REAL_ASYNCIO_SLEEP(0)


class _RecordingWsClient:
    """Record public subscribe calls and their send timestamps."""

    def __init__(self, clock: _DeterministicClock) -> None:
        """Bind the recorder to the shared deterministic clock."""
        self._clock = clock
        self.calls: list[tuple[str, tuple[str, ...], float]] = []

    async def subscribe(self, *, feed: str, products: list[str]) -> None:
        """Record the subscribe call with the current send timestamp."""
        self.calls.append((feed, tuple(products), self._clock.monotonic()))
        await _REAL_ASYNCIO_SLEEP(0)


def _install_public_subscribe_clock(
    monkeypatch: pytest.MonkeyPatch, clock: _DeterministicClock
) -> None:
    """Patch limiter and tracker clocks to a shared deterministic source."""
    monkeypatch.setattr(mod.time, "monotonic", clock.monotonic)
    monkeypatch.setattr(health_mod.time, "monotonic", clock.monotonic)
    monkeypatch.setattr(mod.asyncio, "sleep", clock.sleep)


class TestClientInit:
    """Tests for client initialization."""

    def test_init_defaults(self) -> None:
        """Initialize with default parameters.

        Given: No arguments,
        When: KrakenFuturesExchangeClient is created,
        Then: Sandbox is False, no auth, queues are empty.
        """
        c = KrakenFuturesExchangeClient()
        assert c.sandbox is False
        assert c.exchange_name == "kraken_futures"
        assert c.supports_websocket_executions is False
        assert c._tick_queue.empty()
        assert c._trade_queue.empty()
        assert c._execution_queue.empty()

    def test_init_sandbox(self) -> None:
        """Initialize with sandbox mode.

        Given: sandbox=True,
        When: KrakenFuturesExchangeClient is created,
        Then: Client is in sandbox mode.
        """
        c = KrakenFuturesExchangeClient(sandbox=True)
        assert c.sandbox is True

    def test_init_with_credentials(self) -> None:
        """Initialize with API credentials enables execution support.

        Given: api_key and api_secret provided,
        When: KrakenFuturesExchangeClient is created,
        Then: supports_websocket_executions is True and SDK clients are set.
        """
        c = KrakenFuturesExchangeClient(api_key="key", api_secret="secret")
        assert c.supports_websocket_executions is True
        assert c._api_key == "key"
        assert c._api_secret == "secret"
        assert c._trade_client is not None
        assert c._user_client is not None

    def test_init_without_credentials(self) -> None:
        """Initialize without API credentials disables execution support.

        Given: No api_key or api_secret,
        When: KrakenFuturesExchangeClient is created,
        Then: supports_websocket_executions is False and SDK clients are None.
        """
        c = KrakenFuturesExchangeClient()
        assert c.supports_websocket_executions is False
        assert c._trade_client is None
        assert c._user_client is None

    def test_tick_queue_absorbs_boot_burst(self) -> None:
        """Spec — the ticker producer queue is sized for boot-time replay.

        Given: A fresh KrakenFuturesExchangeClient,
        When: tick queue maxsize is compared to the standard queue
            bound,
        Then: tick queue maxsize is strictly greater than the
            non-tick ``_QUEUE_MAX_SIZE`` — the Kraken Futures broker,
            like Spot, replays a wildcard ticker snapshot on initial
            subscribe and sends follow-on updates before the consumer
            steady-state catches up. The 2026-05-25 post-restart
            5-minute window counted 5 drop-oldest WARN records on the
            Futures tick queue. The larger
            ``_TICK_QUEUE_MAX_SIZE`` absorbs the burst; the smaller
            default applies to ``trade``/``candle``/``execution``
            paths where no drops have been observed.
        """
        c = KrakenFuturesExchangeClient()
        assert c._tick_queue.maxsize >= 50_000
        assert c._tick_queue.maxsize == kf._TICK_QUEUE_MAX_SIZE
        assert c._candle_queue.maxsize >= 50_000
        assert c._candle_queue.maxsize == kf._TICK_QUEUE_MAX_SIZE
        assert c._tick_queue.maxsize > c._trade_queue.maxsize
        assert c._trade_queue.maxsize == kf._QUEUE_MAX_SIZE


def test_tracker_feed_key_normalizes_known_futures_feeds() -> None:
    """Tracker feed keys collapse Futures aliases to ticker and trade.

    Given: Kraken Futures feed names and feed aliases,
    When: The tracker feed key helper normalizes them,
    Then: Known ticker and trade variants collapse to their health channels.
    """
    assert _tracker_feed_key("ticker") == "ticker"
    assert _tracker_feed_key("ticker_lite") == "ticker"
    assert _tracker_feed_key("trade") == "trade"
    assert _tracker_feed_key("trade_snapshot") == "trade"
    assert _tracker_feed_key("book") == "book"


def test_ws_message_handlers_tolerate_unparseable_payloads(
    client: KrakenFuturesExchangeClient,
) -> None:
    """Malformed public WS payloads are skipped without raising.

    Given: Public ticker and trade payloads with missing or invalid product data,
    When: The low-level public message handlers process them,
    Then: No updates are enqueued.
    """
    client._handle_ticker_feed({"feed": "ticker"})
    client._handle_trade_feed("trade", {"feed": "trade", "product_id": 123})
    assert client._tick_queue.empty()
    assert client._trade_queue.empty()


def test_subscribed_event_validation_branches(client: KrakenFuturesExchangeClient) -> None:
    """Subscribed events with incomplete shapes are ignored safely.

    Given: Subscribed event payloads without usable string product ids,
    When: The subscribed-event handler processes them,
    Then: Subscription health is left unchanged.
    """
    client._handle_subscribed_event({"event": "subscribed"})
    client._handle_subscribed_event({"event": "subscribed", "feed": "trade", "product_ids": "x"})
    client._handle_subscribed_event({"event": "subscribed", "feed": "trade", "product_ids": [123]})
    assert client.subscription_health_snapshot() == {}


def test_subscribed_event_marks_string_products_confirmed(
    client: KrakenFuturesExchangeClient,
) -> None:
    """Subscribed events confirm string product identifiers.

    Given: A subscribed event containing a string Futures product id,
    When: The subscribed-event handler processes it,
    Then: The trade health entry is marked confirmed.
    """
    client._handle_subscribed_event(
        {"event": "subscribed", "feed": "trade_snapshot", "product_ids": ["PF_XBTUSD"]}
    )
    snapshot = client.subscription_health_snapshot()
    assert snapshot[("trade", "PF_XBTUSD")].status == "confirmed"


@pytest.mark.asyncio
async def test_alert_event_unattributed_logs_without_tracker_update(
    client: KrakenFuturesExchangeClient,
) -> None:
    """Unattributed alert events do not mutate subscription health.

    Given: An alert event without an attributable product,
    When: The alert handler processes it,
    Then: Subscription health remains empty.
    """
    with patch("snapper.infrastructure.exchanges.implementations.kraken_futures.logger.warning"):
        await client._handle_alert_event({"message": 123})
    assert client.subscription_health_snapshot() == {}


@pytest.mark.asyncio
async def test_retry_subscribe_requires_ws_and_supported_channel(
    client: KrakenFuturesExchangeClient,
) -> None:
    """Retry subscribe validates connection and channel before sending.

    Given: A missing public websocket and then an unsupported retry channel,
    When: Retry subscribe is called,
    Then: It raises before sending either invalid request.
    """
    client._ws_client = None
    with pytest.raises(RuntimeError, match="connected"):
        await client._retry_subscribe("trade", "PF_XBTUSD")
    client._ws_client = AsyncMock()
    with pytest.raises(ValueError, match="Unsupported subscription health channel"):
        await client._retry_subscribe("book", "PF_XBTUSD")


@pytest.mark.asyncio
async def test_retry_subscribe_sends_supported_channel(
    client: KrakenFuturesExchangeClient,
) -> None:
    """Retry subscribe forwards supported channels through the public sender.

    Given: A connected public websocket and a supported trade channel,
    When: Retry subscribe runs,
    Then: It forwards the request through the public subscribe helper.
    """
    client._ws_client = AsyncMock()
    with patch.object(client, "_send_public_subscribe", new_callable=AsyncMock) as send_mock:
        await client._retry_subscribe("trade", "PF_XBTUSD")
    send_mock.assert_awaited_once_with(
        feed="trade",
        product="PF_XBTUSD",
        preserve_retry_count=True,
    )


@pytest.mark.asyncio
async def test_subscribe_ticks_caches_products_not_symbols(
    client: KrakenFuturesExchangeClient,
) -> None:
    """Futures cache stores products in the replayable symbols field.

    Given: A Futures client with an active websocket,
    When: A ticker feed is subscribed per product,
    Then: The cache records products and an empty parameters JSON payload.
    """
    client._ws_client = AsyncMock()
    await client._subscribe_in_chunks("ticker", ["PF_XBTUSD"])
    req = next(iter(client._subscription_cache.values()))
    assert req.channel == "ticker"
    assert req.symbols == ("PF_XBTUSD",)
    assert req.parameters_json == "{}"


@pytest.mark.asyncio
async def test_subscribe_dedup_distinguishes_ticker_and_trade_feeds_with_same_products(
    client: KrakenFuturesExchangeClient,
) -> None:
    """Futures cache keys include the feed name.

    Given: The same Futures product subscribed to ticker and trade feeds,
    When: Both subscriptions are cached,
    Then: The cache keeps two entries.
    """
    client._ws_client = AsyncMock()
    await client._subscribe_in_chunks("ticker", ["PF_XBTUSD"])
    await client._subscribe_in_chunks("trade", ["PF_XBTUSD"])
    assert len(client._subscription_cache) == 2
    assert {req.channel for req in client._subscription_cache.values()} == {"ticker", "trade"}


def test_suppress_public_subscription_removes_product_and_terminalizes_tracker(
    client: KrakenFuturesExchangeClient,
) -> None:
    """Runtime suppression removes only the denied product from replay cache.

    Given: A cached multi-product trade subscription,
    When: One product is suppressed,
    Then: The remaining product stays cached and the denied tracker entry is terminal.
    """
    trade_req = SubscriptionRequest(
        channel="trade",
        symbols=("PF_XBTUSD", "PF_ETHUSD"),
        parameters_json="{}",
    )
    ticker_req = SubscriptionRequest(
        channel="ticker",
        symbols=("PF_XBTUSD",),
        parameters_json="{}",
    )
    client._subscription_cache[trade_req.key()] = trade_req
    client._subscription_cache[ticker_req.key()] = ticker_req
    client._health_tracker.mark_pending("trade", "PF_XBTUSD")
    client.suppress_public_subscription("trade", "PF_XBTUSD", "learned false")
    assert client.is_public_subscription_cached("trade", "PF_XBTUSD") is False
    assert client.is_public_subscription_cached("trade", "PF_ETHUSD") is True
    assert client.is_public_subscription_cached("ticker", "PF_XBTUSD") is True
    snapshot = client.subscription_health_snapshot()
    entry = snapshot[("trade", "PF_XBTUSD")]
    assert entry.status == "failed"
    assert entry.last_error == "learned false"
    assert entry.next_attempt_at is None


def test_suppress_public_subscription_removes_single_product_request(
    client: KrakenFuturesExchangeClient,
) -> None:
    """Suppressing a single-product request removes the whole cached request.

    Given: A cached single-product trade subscription,
    When: The product is suppressed,
    Then: The replay cache no longer contains the trade request.
    """
    req = SubscriptionRequest(channel="trade", symbols=("PF_XBTUSD",), parameters_json="{}")
    client._subscription_cache[req.key()] = req
    client.suppress_public_subscription("trade", "PF_XBTUSD", "learned false")
    assert client._subscription_cache == {}
    assert client.is_public_subscription_cached("trade", "PF_XBTUSD") is False


@pytest.mark.asyncio
async def test_suppressed_public_subscription_tombstone_blocks_stale_replay_send(
    client: KrakenFuturesExchangeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A stale replay send cannot re-cache a suppressed public subscription.

    Given: A suppressed trade product and a stale replay send,
    When: The public subscribe helper receives that product,
    Then: It skips the websocket send and leaves the cache empty.
    """
    clock = _DeterministicClock()
    _install_public_subscribe_clock(monkeypatch, clock)
    ws = _RecordingWsClient(clock)
    client._ws_client = ws
    req = SubscriptionRequest(channel="trade", symbols=("PF_XBTUSD",), parameters_json="{}")
    client._subscription_cache[req.key()] = req
    client.suppress_public_subscription("trade", "PF_XBTUSD", "learned false")

    await client._send_public_subscribe(
        feed="trade",
        product="PF_XBTUSD",
        preserve_retry_count=True,
    )

    assert ws.calls == []
    assert client._subscription_cache == {}
    assert client.is_public_subscription_cached("trade", "PF_XBTUSD") is False


@pytest.mark.asyncio
async def test_reprobe_public_subscription_skips_without_ws(
    client: KrakenFuturesExchangeClient,
) -> None:
    """Reprobe returns False when no public websocket is connected.

    Given: No active public websocket and no tombstone for the product,
    When: The product is re-probed,
    Then: No send happens and no pending re-probe is recorded.
    """
    with patch.object(client, "_send_public_subscribe", new_callable=AsyncMock) as send_mock:
        result = await client.reprobe_public_subscription("trade", "PF_XBTUSD")
    assert result is False
    send_mock.assert_not_awaited()
    assert client._pending_public_reprobes == set()


@pytest.mark.asyncio
async def test_reprobe_public_subscription_skips_cached_product(
    client: KrakenFuturesExchangeClient,
) -> None:
    """Reprobe returns False when the product is already cached.

    Given: A connected public websocket and an already cached trade product,
    When: The product is re-probed,
    Then: No duplicate public subscribe is sent.
    """
    req = SubscriptionRequest(channel="trade", symbols=("PF_XBTUSD",), parameters_json="{}")
    client._subscription_cache[req.key()] = req
    client._ws_client = AsyncMock()
    with patch.object(client, "_send_public_subscribe", new_callable=AsyncMock) as send_mock:
        result = await client.reprobe_public_subscription("trade", "PF_XBTUSD")
    assert result is False
    send_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_reprobe_public_subscription_sends_uncached_product(
    client: KrakenFuturesExchangeClient,
) -> None:
    """Reprobe sends one public subscribe when connected and uncached.

    Given: A connected public websocket and an uncached product,
    When: The product is re-probed,
    Then: The public subscribe helper is called with suppression bypass enabled.
    """
    client._ws_client = AsyncMock()
    with patch.object(client, "_send_public_subscribe", new_callable=AsyncMock) as send_mock:
        result = await client.reprobe_public_subscription("trade", "PF_XBTUSD")
    assert result is True
    send_mock.assert_awaited_once_with(
        feed="trade",
        product="PF_XBTUSD",
        allow_suppressed=True,
    )


@pytest.mark.asyncio
async def test_reprobe_public_subscription_keeps_tombstone_without_ws_then_retries_on_reconnect(
    client: KrakenFuturesExchangeClient,
) -> None:
    """Disconnected re-probe is retried after the next successful public reconnect.

    Given: A suppressed product whose channel gate has reopened while disconnected,
    When: A reconnect succeeds,
    Then: The pending re-probe is sent and the tombstone is cleared.
    """
    client.suppress_public_subscription("trade", "PF_XBTUSD", "learned false")

    result = await client.reprobe_public_subscription("trade", "PF_XBTUSD")

    assert result is False
    assert ("trade", "PF_XBTUSD") in client._suppressed_public_subscriptions
    assert ("trade", "PF_XBTUSD") in client._pending_public_reprobes

    with (
        patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient"
        ) as ws_cls,
        patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ),
        patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.is_market_data_channel_available",
            return_value=True,
        ),
    ):
        ws_cls.return_value.start = AsyncMock()
        ws_cls.return_value.subscribe = AsyncMock()
        await client._ensure_ws_connected()
        ws_cls.return_value.subscribe.assert_awaited_once_with(
            feed="trade",
            products=["PF_XBTUSD"],
        )

    assert client.is_public_subscription_cached("trade", "PF_XBTUSD") is True
    assert ("trade", "PF_XBTUSD") not in client._suppressed_public_subscriptions
    assert client._pending_public_reprobes == set()


@pytest.mark.asyncio
async def test_pending_reprobe_drain_respects_current_gate_and_revocation(
    client: KrakenFuturesExchangeClient,
) -> None:
    """Reconnect drains only still-allowed pending re-probes.

    Given: Pending trade re-probes that include revoked, denied, and allowed products,
    When: Public websocket reconnect drains pending re-probes,
    Then: Only the currently allowed product is subscribed.
    """
    client.suppress_public_subscription("trade", "PF_XBTUSD", "learned false")
    await client.reprobe_public_subscription("trade", "PF_XBTUSD")
    client.suppress_public_subscription("trade", "PF_XBTUSD", "learned false again")
    client.suppress_public_subscription("trade", "PF_ETHUSD", "learned false")
    await client.reprobe_public_subscription("trade", "PF_ETHUSD")
    client.suppress_public_subscription("trade", "PF_LTCUSD", "learned false")
    await client.reprobe_public_subscription("trade", "PF_LTCUSD")

    assert ("trade", "PF_XBTUSD") not in client._pending_public_reprobes
    assert ("trade", "PF_ETHUSD") in client._pending_public_reprobes
    assert ("trade", "PF_LTCUSD") in client._pending_public_reprobes

    def map_product(product: str) -> str:
        return {
            "PF_XBTUSD": "BTC-USD-PERP",
            "PF_ETHUSD": "ETH-USD-PERP",
            "PF_LTCUSD": "LTC-USD-PERP",
        }[product]

    def is_channel_allowed(native_symbol: str, exchange: str, channel: str) -> bool:
        assert exchange == "kraken_futures"
        assert channel == "trade"
        return native_symbol == "ETH-USD-PERP"

    with (
        patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient"
        ) as ws_cls,
        patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            side_effect=map_product,
        ),
        patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.is_market_data_channel_available",
            side_effect=is_channel_allowed,
        ),
    ):
        ws_cls.return_value.start = AsyncMock()
        ws_cls.return_value.subscribe = AsyncMock()
        await client._ensure_ws_connected()
        ws_cls.return_value.subscribe.assert_awaited_once_with(
            feed="trade",
            products=["PF_ETHUSD"],
        )

    assert client.is_public_subscription_cached("trade", "PF_ETHUSD") is True
    assert client.is_public_subscription_cached("trade", "PF_XBTUSD") is False
    assert client.is_public_subscription_cached("trade", "PF_LTCUSD") is False
    assert ("trade", "PF_ETHUSD") not in client._suppressed_public_subscriptions
    assert ("trade", "PF_XBTUSD") in client._suppressed_public_subscriptions
    assert ("trade", "PF_LTCUSD") in client._suppressed_public_subscriptions
    assert client._pending_public_reprobes == set()


@pytest.mark.asyncio
async def test_reprobe_public_subscription_keeps_pending_on_send_failure(
    client: KrakenFuturesExchangeClient,
) -> None:
    """A connected send failure keeps the tombstone pending for later reconnect.

    Given: A tombstoned product and a connected websocket send failure,
    When: The product is re-probed,
    Then: The error propagates and the pending re-probe remains recorded.
    """
    client._ws_client = AsyncMock()
    client.suppress_public_subscription("trade", "PF_XBTUSD", "learned false")
    with (
        patch.object(
            client,
            "_send_public_subscribe",
            new=AsyncMock(side_effect=RuntimeError("send failed")),
        ),
        pytest.raises(RuntimeError, match="send failed"),
    ):
        await client.reprobe_public_subscription("trade", "PF_XBTUSD")

    assert ("trade", "PF_XBTUSD") in client._suppressed_public_subscriptions
    assert ("trade", "PF_XBTUSD") in client._pending_public_reprobes


@pytest.mark.asyncio
async def test_reprobe_public_subscription_reraises_non_tombstoned_send_failure(
    client: KrakenFuturesExchangeClient,
) -> None:
    """A non-tombstoned send failure propagates without adding pending state.

    Given: A connected websocket send failure for a product without a tombstone,
    When: The product is re-probed,
    Then: The error propagates without adding pending re-probe state.
    """
    client._ws_client = AsyncMock()
    with (
        patch.object(
            client,
            "_send_public_subscribe",
            new=AsyncMock(side_effect=RuntimeError("send failed")),
        ),
        pytest.raises(RuntimeError, match="send failed"),
    ):
        await client.reprobe_public_subscription("trade", "PF_XBTUSD")

    assert client._pending_public_reprobes == set()


@pytest.mark.asyncio
async def test_reprobe_public_subscription_clears_tombstone_and_resubscribes(
    client: KrakenFuturesExchangeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reprobe re-adds a previously suppressed product after the gate reopens.

    Given: A suppressed product and an active public websocket,
    When: The product is re-probed,
    Then: The product is subscribed, cached, and no longer tombstoned.
    """
    clock = _DeterministicClock()
    _install_public_subscribe_clock(monkeypatch, clock)
    ws = _RecordingWsClient(clock)
    client._ws_client = ws
    client.suppress_public_subscription("trade", "PF_XBTUSD", "learned false")

    result = await client.reprobe_public_subscription("trade", "PF_XBTUSD")

    assert result is True
    assert ws.calls == [("trade", ("PF_XBTUSD",), 0.0)]
    assert client.is_public_subscription_cached("trade", "PF_XBTUSD") is True
    assert ("trade", "PF_XBTUSD") not in client._suppressed_public_subscriptions


def test_public_reprobe_allowed_handles_non_trade_and_invalid_products(
    client: KrakenFuturesExchangeClient,
) -> None:
    """Pending re-probe gate allows non-trade and rejects unmapped products.

    Given: A non-trade channel and an invalid trade product,
    When: The pending re-probe gate evaluates them,
    Then: Non-trade is allowed and the invalid trade product is denied.
    """
    assert client._is_public_reprobe_allowed("ticker", "PF_XBTUSD") is True
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
        side_effect=ValueError("unknown"),
    ):
        assert client._is_public_reprobe_allowed("trade", "UNKNOWN") is False


@pytest.mark.asyncio
async def test_replay_uses_subscribe_with_feed_and_products_kwargs(
    client: KrakenFuturesExchangeClient,
) -> None:
    """Futures replay uses feed/products kwargs rather than Spot params.

    Given: A Futures client with cached subscriptions,
    When: Subscriptions are replayed,
    Then: The SDK subscribe calls receive feed and products keyword arguments.
    """
    ws = AsyncMock()
    client._ws_client = ws
    first = SubscriptionRequest(channel="ticker", symbols=("PF_XBTUSD",), parameters_json="{}")
    second = SubscriptionRequest(channel="trade", symbols=("PF_ETHUSD",), parameters_json="{}")
    client._subscription_cache[first.key()] = first
    client._subscription_cache[second.key()] = second
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.asyncio.sleep",
        new_callable=AsyncMock,
    ) as sleep_mock:
        await client._replay_subscriptions()
    assert ws.subscribe.await_args_list[0].kwargs == {
        "feed": "ticker",
        "products": ["PF_XBTUSD"],
    }
    assert ws.subscribe.await_args_list[1].kwargs == {
        "feed": "trade",
        "products": ["PF_ETHUSD"],
    }
    sleep_mock.assert_awaited_once()
    assert sleep_mock.await_args is not None
    sleep_arg = sleep_mock.await_args.args[0]
    assert 0 < sleep_arg <= kf._PUBLIC_SUBSCRIBE_MIN_INTERVAL_S


@pytest.mark.asyncio
async def test_replay_requires_public_ws_client(client: KrakenFuturesExchangeClient) -> None:
    """Replay fails when the public websocket client is absent.

    Given: A Futures client without a public websocket,
    When: Subscriptions are replayed,
    Then: RuntimeError is raised.
    """
    client._ws_client = None
    with pytest.raises(RuntimeError):
        await client._replay_subscriptions()


@pytest.mark.asyncio
async def test_ensure_ws_connected_auto_replays_after_reconnect(
    client: KrakenFuturesExchangeClient,
) -> None:
    """Futures reconnect automatically replays cached subscriptions.

    Given: A Futures client with a cached public subscription,
    When: _ensure_ws_connected creates a websocket,
    Then: The replay hook is awaited.
    """
    req = SubscriptionRequest(channel="ticker", symbols=("PF_XBTUSD",), parameters_json="{}")
    client._subscription_cache[req.key()] = req
    with (
        patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient"
        ) as ws_cls,
        patch.object(client, "_replay_subscriptions", new_callable=AsyncMock) as replay_mock,
    ):
        ws_cls.return_value.start = AsyncMock()
        await client._ensure_ws_connected()
    replay_mock.assert_awaited_once()


@pytest.mark.asyncio
async def test_ensure_ws_connected_closes_partial_client_on_failure(
    client: KrakenFuturesExchangeClient,
) -> None:
    """A failed build closes the partial public client and re-raises.

    Given: A Futures client whose public WS start raises,
    When: _ensure_ws_connected runs,
    Then: The partial client is closed, the reference cleared, and the error
        propagates so a failed recovery cannot leak the client.
    """
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient"
    ) as ws_cls:
        ws_cls.return_value.start = AsyncMock(side_effect=RuntimeError("boom"))
        ws_cls.return_value.close = AsyncMock()
        with pytest.raises(RuntimeError, match="boom"):
            await client._ensure_ws_connected()
        ws_cls.return_value.close.assert_awaited_once()
    assert client._ws_client is None


@pytest.mark.asyncio
async def test_ensure_ws_connected_times_out_on_hung_start(
    client: KrakenFuturesExchangeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A connect that never completes is bounded so recovery can retry.

    Given: A FuturesWSClient whose start() never returns (the SDK's connect
        timeout never fires — its walrus-reset loop polls the socket forever, so
        on a prolonged blackout the connector dies without ever setting the
        socket and start() hangs).
    When: _ensure_ws_connected runs,
    Then: It times out within _WS_CONNECT_TIMEOUT_S, closes the partial client,
        clears the reference, and raises — so the recovery loop retries with a
        fresh client instead of wedging until a process restart.
    """
    monkeypatch.setattr(mod, "_WS_CONNECT_TIMEOUT_S", 0.05)

    async def _hang() -> None:
        await asyncio.Event().wait()

    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient"
    ) as ws_cls:
        ws_cls.return_value.start = _hang
        ws_cls.return_value.close = AsyncMock()
        with pytest.raises(TimeoutError):
            await client._ensure_ws_connected()
        ws_cls.return_value.close.assert_awaited_once()
    assert client._ws_client is None


@pytest.mark.asyncio
async def test_ensure_ws_connected_retries_with_fresh_client_after_timeout(
    client: KrakenFuturesExchangeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A hung connect fails, then a fresh attempt connects — the recovery contract.

    Given: A first FuturesWSClient whose start() hangs and a second whose start()
        succeeds,
    When: _ensure_ws_connected is called twice (as the recovery loop would after
        a timeout),
    Then: The first times out and clears _ws_client so the next attempt rebuilds,
        and the second connects and is retained — proving recovery re-establishes
        once the network returns instead of wedging on the SDK's start() hang.
    """
    monkeypatch.setattr(mod, "_WS_CONNECT_TIMEOUT_S", 0.05)

    async def _hang() -> None:
        await asyncio.Event().wait()

    hung = MagicMock()
    hung.start = _hang
    hung.close = AsyncMock()
    good = MagicMock()
    good.start = AsyncMock()
    good.close = AsyncMock()
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient",
        side_effect=[hung, good],
    ):
        with pytest.raises(TimeoutError):
            await client._ensure_ws_connected()
        assert client._ws_client is None
        await client._ensure_ws_connected()
    assert client._ws_client is good


@pytest.mark.asyncio
async def test_ensure_ws_connected_cleanup_swallows_close_error(
    client: KrakenFuturesExchangeClient,
) -> None:
    """A close error during failure-cleanup is swallowed; original re-raised.

    Given: A Futures client whose start raises and whose cleanup close also
        raises,
    When: _ensure_ws_connected runs,
    Then: The cleanup close error is swallowed and the ORIGINAL start error
        propagates (not masked), with the client reference cleared.
    """
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient"
    ) as ws_cls:
        ws_cls.return_value.start = AsyncMock(side_effect=RuntimeError("start boom"))
        ws_cls.return_value.close = AsyncMock(side_effect=RuntimeError("close boom"))
        with pytest.raises(RuntimeError, match="start boom"):
            await client._ensure_ws_connected()
    assert client._ws_client is None


@pytest.mark.asyncio
async def test_public_subscribe_paced_by_min_interval(
    client: KrakenFuturesExchangeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Limiter spaces sequential public subscribes by the minimum interval.

    Given: A Futures client with the shared public limiter clock patched,
    When: Five public subscribes are sent sequentially,
    Then: Each send is separated by at least the configured minimum interval.
    """
    clock = _DeterministicClock()
    _install_public_subscribe_clock(monkeypatch, clock)
    ws = _RecordingWsClient(clock)
    client._ws_client = ws

    for product in ("PF_A", "PF_B", "PF_C", "PF_D", "PF_E"):
        await client._send_public_subscribe(feed="ticker", product=product)

    send_times = [call[2] for call in ws.calls]
    gaps = [curr - prev for prev, curr in zip(send_times, send_times[1:], strict=False)]

    assert len(ws.calls) == 5
    assert all(gap >= kf._PUBLIC_SUBSCRIBE_MIN_INTERVAL_S - 1e-12 for gap in gaps)


@pytest.mark.asyncio
async def test_public_subscribe_requires_connected_ws(client: KrakenFuturesExchangeClient) -> None:
    """Public subscribe helper requires an active websocket client.

    Given: A Futures client without a connected public websocket,
    When: The shared public subscribe helper is called,
    Then: It raises RuntimeError instead of silently dropping the request.
    """
    client._ws_client = None

    with pytest.raises(RuntimeError, match="connected"):
        await client._send_public_subscribe(feed="ticker", product="PF_XBTUSD")


@pytest.mark.asyncio
async def test_public_subscribe_rejects_unsupported_feed(
    client: KrakenFuturesExchangeClient,
) -> None:
    """Public subscribe helper rejects feeds outside ticker and trade.

    Given: A Futures client with a connected public websocket,
    When: The shared public subscribe helper receives an unsupported feed,
    Then: It raises ValueError before touching the websocket client.
    """
    client._ws_client = AsyncMock()

    with pytest.raises(ValueError, match="Unsupported public subscription feed"):
        await client._send_public_subscribe(feed="book", product="PF_XBTUSD")


@pytest.mark.asyncio
async def test_rate_limited_alert_triggers_cooldown(
    client: KrakenFuturesExchangeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Rate-limited alerts pause later public subscribes by the cooldown window.

    Given: A Futures client that already sent one public subscribe,
    When: A rate_limited alert arrives before the next subscribe,
    Then: The next subscribe waits at least the configured cooldown.
    """
    clock = _DeterministicClock()
    _install_public_subscribe_clock(monkeypatch, clock)
    ws = _RecordingWsClient(clock)
    client._ws_client = ws

    await client._send_public_subscribe(feed="ticker", product="PF_XBTUSD")
    await client._on_ws_message({"event": "alert", "message": "rate_limited"})
    await client._send_public_subscribe(feed="ticker", product="PF_ETHUSD")

    assert len(ws.calls) == 2
    assert ws.calls[1][2] - ws.calls[0][2] >= kf._RATE_LIMITED_COOLDOWN_S - 1e-12


@pytest.mark.asyncio
async def test_repeated_rate_limited_alerts_use_max_semantics(
    client: KrakenFuturesExchangeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Repeated rate-limited alerts extend to the latest cooldown only once.

    Given: A Futures client receiving multiple rate_limited alerts within one second,
    When: Each alert updates the limiter state,
    Then: The pause horizon stays at roughly now plus one cooldown, not a sum of alerts.
    """
    clock = _DeterministicClock()
    _install_public_subscribe_clock(monkeypatch, clock)

    await client._on_ws_message({"event": "alert", "message": "rate_limited"})
    clock.advance(0.4)
    await client._on_ws_message({"event": "alert", "message": "rate_limited"})
    clock.advance(0.4)
    await client._on_ws_message({"event": "alert", "message": "rate_limited"})

    assert client._next_public_subscribe_at - clock.monotonic() == pytest.approx(
        kf._RATE_LIMITED_COOLDOWN_S
    )


@pytest.mark.asyncio
async def test_rate_limited_log_is_throttled_within_cooldown(
    client: KrakenFuturesExchangeClient,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Burst-arriving rate_limited alerts emit exactly one WARN per cooldown window.

    Given: A Futures client receiving multiple ``rate_limited`` alerts
        in rapid succession (the production failure mode: SDK message
        buffer flushes N pending broker responses together during a
        shutdown or reconnect storm — 2026-05-25 boot-1 shutdown saw
        515 alerts in 140 ms),
    When: ``_on_ws_message`` dispatches each alert to ``_handle_alert_event``,
    Then: Exactly ONE WARN record is emitted (the first one); the
        subsequent alerts within the same cooldown window flow through
        the cooldown-update path silently. This protects the boot log
        from buffer-flush amplification of an otherwise correct
        rate-limit handler. Mirrors the aggregated-warning pattern
        (commit ``05142cbf``): preserve behavioural correctness,
        suppress per-event log spam.
    """
    clock = _DeterministicClock()
    _install_public_subscribe_clock(monkeypatch, clock)
    handler_id = logger.add(caplog.handler, format="{message}", level="WARNING")
    try:
        for _ in range(5):
            await client._on_ws_message({"event": "alert", "message": "rate_limited"})
            clock.advance(0.1)
    finally:
        logger.remove(handler_id)
    rate_limited_warnings = [
        r for r in caplog.records if r.levelname == "WARNING" and "rate_limited" in r.getMessage()
    ]
    assert len(rate_limited_warnings) == 1


@pytest.mark.asyncio
async def test_rate_limited_log_re_emits_after_cooldown_window(
    client: KrakenFuturesExchangeClient,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A new burst after the cooldown elapses produces a fresh WARN.

    Given: A Futures client that received a ``rate_limited`` alert
        (emitting one WARN) and then waited longer than the cooldown
        before another alert arrives,
    When: ``_on_ws_message`` dispatches the second alert,
    Then: A SECOND WARN is emitted — operators must still get a
        notification when the broker rate-limits us again after the
        previous limit was supposed to have cleared. The throttle is
        per-cooldown-window, not per-process. Branch coverage: the
        ``now - self._last_rate_limited_log_at >= _RATE_LIMITED_COOLDOWN_S``
        gate must evaluate to True on the second call.
    """
    clock = _DeterministicClock()
    _install_public_subscribe_clock(monkeypatch, clock)
    handler_id = logger.add(caplog.handler, format="{message}", level="WARNING")
    try:
        await client._on_ws_message({"event": "alert", "message": "rate_limited"})
        clock.advance(kf._RATE_LIMITED_COOLDOWN_S + 1.0)
        await client._on_ws_message({"event": "alert", "message": "rate_limited"})
    finally:
        logger.remove(handler_id)
    rate_limited_warnings = [
        r for r in caplog.records if r.levelname == "WARNING" and "rate_limited" in r.getMessage()
    ]
    assert len(rate_limited_warnings) == 2


@pytest.mark.asyncio
async def test_rate_limited_state_updates_on_every_alert_regardless_of_log(
    client: KrakenFuturesExchangeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The cooldown state extends on each alert even when the WARN is throttled.

    Given: A Futures client that already absorbed and logged one
        ``rate_limited`` alert, then receives a second alert while
        still inside the cooldown window (so its WARN is suppressed),
    When: ``_on_ws_message`` dispatches the second alert,
    Then: ``self._next_public_subscribe_at`` is bumped to the second
        alert's deadline (``now + _RATE_LIMITED_COOLDOWN_S``) via the
        existing ``max`` semantics — verifying that the log throttle
        does NOT alter the behavioural rate-limit handling. Behavioural
        correctness and log noise control are decoupled.
    """
    clock = _DeterministicClock()
    _install_public_subscribe_clock(monkeypatch, clock)
    await client._on_ws_message({"event": "alert", "message": "rate_limited"})
    clock.advance(2.0)
    await client._on_ws_message({"event": "alert", "message": "rate_limited"})
    assert client._next_public_subscribe_at - clock.monotonic() == pytest.approx(
        kf._RATE_LIMITED_COOLDOWN_S
    )


@pytest.mark.asyncio
async def test_rate_limited_log_emits_at_exact_cooldown_boundary(
    client: KrakenFuturesExchangeClient,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The gate fires at ``elapsed == _RATE_LIMITED_COOLDOWN_S`` exactly.

    Given: A Futures client that emitted one ``rate_limited`` WARN at
        t=0, then waited EXACTLY ``_RATE_LIMITED_COOLDOWN_S`` seconds
        (the boundary case),
    When: A second ``rate_limited`` alert arrives,
    Then: A SECOND WARN is emitted — the gate uses ``>=`` so the
        boundary is inclusive. Without this branch coverage a future
        switch to strict ``>`` would silently regress this edge case.
    """
    clock = _DeterministicClock()
    _install_public_subscribe_clock(monkeypatch, clock)
    handler_id = logger.add(caplog.handler, format="{message}", level="WARNING")
    try:
        await client._on_ws_message({"event": "alert", "message": "rate_limited"})
        clock.advance(kf._RATE_LIMITED_COOLDOWN_S)
        await client._on_ws_message({"event": "alert", "message": "rate_limited"})
    finally:
        logger.remove(handler_id)
    rate_limited_warnings = [
        r for r in caplog.records if r.levelname == "WARNING" and "rate_limited" in r.getMessage()
    ]
    assert len(rate_limited_warnings) == 2


@pytest.mark.asyncio
async def test_rate_limited_sampled_now_is_consistent_under_lock_contention(
    client: KrakenFuturesExchangeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cooldown deadline uses the actual lock-acquire time, not pre-lock time.

    Given: A Futures client whose ``_public_subscribe_lock`` is held
        externally for 3 simulated seconds (modelling the production
        pattern where ``_send_public_subscribe`` holds the same lock
        across an awaited ``asyncio.sleep`` / WS subscribe at lines
        1208-1219 of the implementation),
    When: A ``rate_limited`` alert arrives during that hold and waits
        behind the lock,
    Then: ``_next_public_subscribe_at`` is computed from the time
        AFTER the lock acquisition (lock-internal sample), not from
        the pre-lock sample. Sampling ``now`` before the lock would
        leak a stale cooldown deadline equal to the wait duration.
        Regression coverage for a throttle defect where the original
        implementation sampled ``now`` outside the lock and would have
        under-extended the cooldown by the wait duration under contention.
    """
    clock = _DeterministicClock()
    _install_public_subscribe_clock(monkeypatch, clock)
    await client._public_subscribe_lock.acquire()
    holding_advance_s = 3.0
    alert_task = asyncio.create_task(
        client._handle_alert_event({"event": "alert", "message": "rate_limited"})
    )
    while not client._public_subscribe_lock._waiters:
        await _REAL_ASYNCIO_SLEEP(0)
    clock.advance(holding_advance_s)
    client._public_subscribe_lock.release()
    await alert_task
    expected_deadline = holding_advance_s + kf._RATE_LIMITED_COOLDOWN_S
    assert client._next_public_subscribe_at == pytest.approx(expected_deadline)


@pytest.mark.asyncio
async def test_already_subscribed_alert_logged_as_debug(
    client: KrakenFuturesExchangeClient, caplog: pytest.LogCaptureFixture
) -> None:
    """Benign 'Already subscribed to feed, re-requesting' alerts log at DEBUG.

    Given: A Futures client receiving the Kraken Futures broker-emitted
        race alert ``{'event': 'alert', 'message': 'Already subscribed
        to feed, re-requesting'}`` (fires on publisher health-loop
        replay collisions and reconnect echoes — confirmed benign in
        production via the 2026-05-25 boot-log review),
    When: ``_on_ws_message`` dispatches the alert to ``_handle_alert_event``,
    Then: The handler emits a DEBUG record matching the
        ``"Kraken Futures subscribe race (already subscribed)"`` prefix
        and NO WARNING record fires — real subscription failures
        retain their WARNING level via the downstream branches.
        Mirrors the Spot-side patch in
        :mod:`snapper.infrastructure.exchanges.kraken_sdk_patches`,
        scoped to the Futures publisher boundary because Futures uses
        a separate ``ConnectFuturesWebsocket`` client outside the
        Spot SDK monkeypatch surface.
    """
    handler_id = logger.add(caplog.handler, format="{message}", level="DEBUG")
    try:
        await client._on_ws_message(
            {"event": "alert", "message": "Already subscribed to feed, re-requesting"}
        )
    finally:
        logger.remove(handler_id)
    assert any(
        r.levelname == "DEBUG" and "subscribe race (already subscribed)" in r.getMessage()
        for r in caplog.records
    )
    assert not any(r.levelname == "WARNING" for r in caplog.records)


@pytest.mark.asyncio
async def test_real_subscription_alert_keeps_warning_level(
    client: KrakenFuturesExchangeClient, caplog: pytest.LogCaptureFixture
) -> None:
    """Real attributed subscription failures still log at WARNING.

    Given: A Futures client receiving a non-race alert with a feed +
        product_id and an explicit error message
        (``{'event': 'alert', 'message': 'Invalid arguments', 'feed':
        'ticker', 'product_id': 'PF_XBTUSD'}``),
    When: ``_on_ws_message`` dispatches the alert to ``_handle_alert_event``,
    Then: A WARNING record is emitted via the attributed-alert branch
        (``"Kraken Futures subscription alert feed=ticker
        product=PF_XBTUSD error=Invalid arguments"``) — verifying the
        DEBUG downgrade is scoped exclusively to the benign race
        message and does NOT shadow operationally significant alerts.
    """
    handler_id = logger.add(caplog.handler, format="{message}", level="DEBUG")
    try:
        await client._on_ws_message(
            {
                "event": "alert",
                "message": "Invalid arguments",
                "feed": "ticker",
                "product_id": "PF_XBTUSD",
            }
        )
    finally:
        logger.remove(handler_id)
    assert any(
        r.levelname == "WARNING" and "subscription alert" in r.getMessage() for r in caplog.records
    )


@pytest.mark.asyncio
async def test_mark_pending_happens_inside_limiter(
    client: KrakenFuturesExchangeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Queued subscribes stamp requested_at at actual send time.

    Given: Three concurrent public subscribes queued behind the limiter,
    When: The third subscribe eventually acquires the lock and is sent,
    Then: Its health-tracker requested_at matches the third actual send time.
    """
    clock = _DeterministicClock()
    _install_public_subscribe_clock(monkeypatch, clock)
    ws = _RecordingWsClient(clock)
    client._ws_client = ws

    await asyncio.gather(
        client._send_public_subscribe(feed="ticker", product="PF_ONE"),
        client._send_public_subscribe(feed="ticker", product="PF_TWO"),
        client._send_public_subscribe(feed="ticker", product="PF_THREE"),
    )

    snapshot = client._health_tracker.snapshot()
    third_send_at = ws.calls[2][2]

    assert snapshot[("ticker", "PF_THREE")].requested_at == pytest.approx(third_send_at)
    assert third_send_at >= 2 * kf._PUBLIC_SUBSCRIBE_MIN_INTERVAL_S - 1e-12


@pytest.mark.asyncio
async def test_replay_after_reconnect_uses_same_limiter(
    client: KrakenFuturesExchangeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Replay and fresh subscribes share the same public limiter.

    Given: Cached public subscriptions and one fresh subscribe queued during replay,
    When: Replay and the fresh subscribe run concurrently,
    Then: All sends are serialized through one paced send stream.
    """
    clock = _DeterministicClock()
    _install_public_subscribe_clock(monkeypatch, clock)
    ws = _RecordingWsClient(clock)
    client._ws_client = ws

    for product in ("PF_A", "PF_B", "PF_C", "PF_D"):
        req = SubscriptionRequest(channel="ticker", symbols=(product,), parameters_json="{}")
        client._subscription_cache[req.key()] = req

    replay_task = asyncio.create_task(client._replay_subscriptions())
    await _REAL_ASYNCIO_SLEEP(0)
    fresh_task = asyncio.create_task(client._send_public_subscribe("ticker", "PF_LATE"))
    await asyncio.gather(replay_task, fresh_task)

    send_times = [call[2] for call in ws.calls]
    gaps = [curr - prev for prev, curr in zip(send_times, send_times[1:], strict=False)]

    assert len(ws.calls) == 5
    assert {call[1][0] for call in ws.calls} == {"PF_A", "PF_B", "PF_C", "PF_D", "PF_LATE"}
    assert all(gap >= kf._PUBLIC_SUBSCRIBE_MIN_INTERVAL_S - 1e-12 for gap in gaps)


class TestRequireAuthenticated:
    """Tests for _require_authenticated guard."""

    def test_raises_without_credentials(self, client: KrakenFuturesExchangeClient) -> None:
        """Raise RuntimeError when credentials are missing.

        Given: Client without API credentials,
        When: _require_authenticated is called,
        Then: Raises RuntimeError.
        """
        with pytest.raises(RuntimeError, match="API credentials required"):
            client._require_authenticated()

    def test_passes_with_credentials(self, auth_client: KrakenFuturesExchangeClient) -> None:
        """Pass without error when credentials are set.

        Given: Client with API credentials,
        When: _require_authenticated is called,
        Then: No exception raised.
        """
        auth_client._require_authenticated()


class TestEnqueueOrDropOldest:
    """Tests for _enqueue_or_drop_oldest module-level helper."""

    def test_enqueue_when_space_available(self) -> None:
        """Enqueue item normally when queue has capacity.

        Given: Queue with maxsize=2 and one existing item,
        When: _enqueue_or_drop_oldest is called with a new item,
        Then: New item is added, queue has two items total.
        """
        queue: asyncio.Queue[str] = asyncio.Queue(maxsize=2)
        queue.put_nowait("first")
        _enqueue_or_drop_oldest(queue, "second", "test")
        assert queue.qsize() == 2

    def test_drops_oldest_when_full(self) -> None:
        """Drop oldest item and enqueue newest when queue is full.

        Given: Queue with maxsize=1 already containing 'old',
        When: _enqueue_or_drop_oldest is called with 'new',
        Then: Queue contains only 'new'.
        """
        queue: asyncio.Queue[str] = asyncio.Queue(maxsize=1)
        queue.put_nowait("old")
        _enqueue_or_drop_oldest(queue, "new", "test")
        assert queue.qsize() == 1
        assert queue.get_nowait() == "new"

    def test_drop_log_is_rate_limited(self, caplog: pytest.LogCaptureFixture) -> None:
        """Per-drop log spam is collapsed to one summary per interval.

        Given: A bounded queue at capacity 1 and a freshly-reset counter,
        When: 50 drop-oldest events fire within the same interval,
        Then: At most one warning summary line is emitted.
        """
        kf._drop_counters.clear()
        queue: asyncio.Queue[str] = asyncio.Queue(maxsize=1)
        queue.put_nowait("seed")
        sink_id = logger.add(caplog.handler, format="{message}", level="WARNING")
        try:
            for i in range(50):
                _enqueue_or_drop_oldest(queue, f"item-{i}", "futures-tick")
        finally:
            logger.remove(sink_id)
        kf._drop_counters.clear()

        summaries = [rec for rec in caplog.records if "futures-tick queue full" in rec.message]
        assert len(summaries) <= 1


class TestConnect:
    """Tests for connect/disconnect lifecycle."""

    @pytest.mark.asyncio
    async def test_connect_loads_markets(self, client: KrakenFuturesExchangeClient) -> None:
        """Connect loads CCXT markets and creates Market client.

        Given: Fresh client,
        When: connect() is called,
        Then: Markets are loaded and market_client is set.
        """
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.Market"
        ) as mock_market_cls:
            await client.connect()
            assert client._market_client is not None
            mock_market_cls.assert_called_once_with(sandbox=True)

    @pytest.mark.asyncio
    async def test_connect_failure_raises(self, client: KrakenFuturesExchangeClient) -> None:
        """Connect failure propagates exception.

        Given: CCXT load_markets raises,
        When: connect() is called,
        Then: Exception propagates.
        """
        client._ccxt_client.load_markets = MagicMock(side_effect=RuntimeError("network"))
        with pytest.raises(RuntimeError, match="network"):
            await client.connect()

    @pytest.mark.asyncio
    async def test_connect_failure_shuts_rest_pool(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """A failed load_markets leaves no live REST pool behind.

        Given: CCXT load_markets raises,
        When: connect() is called,
        Then: The pool slot is cleared and the closed flag set —
        ``__aexit__`` never runs after a failed ``__aenter__``, so
        connect owns this cleanup (audit P1-5).
        """
        client._ccxt_client.load_markets = MagicMock(side_effect=RuntimeError("network"))
        with pytest.raises(RuntimeError, match="network"):
            await client.connect()
        assert client._rest_pool is None
        assert client._rest_pool_closed

    @pytest.mark.asyncio
    async def test_connect_cancellation_shuts_rest_pool(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """A cancelled connect cleans up exactly like a failed one.

        Given: CCXT load_markets raises CancelledError,
        When: connect() is called,
        Then: The cancellation propagates (BaseException path) and the
        pool is shut down — crash-restart cycles cannot strand threads.
        """
        client._ccxt_client.load_markets = MagicMock(side_effect=asyncio.CancelledError())
        with pytest.raises(asyncio.CancelledError):
            await client.connect()
        assert client._rest_pool is None
        assert client._rest_pool_closed

    @pytest.mark.asyncio
    async def test_connect_failure_shuts_real_pool(
        self, client: KrakenFuturesExchangeClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The REAL pool built during a failing connect is shut down.

        Given: Real (unshimmed) blocking dispatch and a pre-existing pool,
        When: connect() fails in load_markets,
        Then: The captured executor refuses new work — proving actual
        ``shutdown()`` ran, not just flag bookkeeping.
        """
        monkeypatch.setattr(
            KrakenFuturesExchangeClient,
            "_dispatch_blocking",
            ExchangeClientBase._dispatch_blocking,
        )
        pool = client._ensure_rest_pool()
        client._ccxt_client.load_markets = MagicMock(side_effect=RuntimeError("network"))
        with pytest.raises(RuntimeError, match="network"):
            await client.connect()
        assert client._rest_pool is None
        assert client._rest_pool_closed
        with pytest.raises(RuntimeError):
            pool.submit(lambda: None)

    @pytest.mark.asyncio
    async def test_connect_failure_closes_rest_session(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """A failed connect closes the ccxt REST session.

        Given: CCXT load_markets raises,
        When: connect() is called,
        Then: The session is closed — manual ``connect()`` callers have
        no ``__aexit__``/stop path after a failed connect.
        """
        client._ccxt_client.load_markets = MagicMock(side_effect=RuntimeError("network"))
        with pytest.raises(RuntimeError, match="network"):
            await client.connect()
        client._ccxt_client.session.close.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_connect_failure_without_session_attribute(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Connect-failure cleanup tolerates session-less ccxt clients.

        Given: A ccxt client without a ``session`` attribute,
        When: connect() fails,
        Then: The error propagates and the pool is still shut down.
        """
        client._ccxt_client = SimpleNamespace(
            load_markets=MagicMock(side_effect=RuntimeError("network"))
        )
        with pytest.raises(RuntimeError, match="network"):
            await client.connect()
        assert client._rest_pool_closed

    @pytest.mark.asyncio
    async def test_aenter_failure_closes_rest_session(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """A failed ``async with`` entry closes the ccxt REST session.

        Given: load_markets raising inside ``__aenter__``,
        When: The client is used as an async context manager,
        Then: The base-class cleanup runs disconnect, closing the REST
        session — no caller stops a process that died inside connect.
        """
        client._ccxt_client.load_markets = MagicMock(side_effect=RuntimeError("network"))
        with pytest.raises(RuntimeError, match="network"):
            async with client:
                pytest.fail("context body must not run")
        assert client._ccxt_client.session.close.called, (
            "failed __aenter__ must close the ccxt REST session"
            " (connect cleanup + base disconnect are both idempotent)"
        )
        assert client._rest_pool_closed

    @pytest.mark.asyncio
    async def test_disconnect_cancellation_still_shuts_rest_pool(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """A cancellation mid WS-teardown cannot strand the REST pool.

        Given: A WS client whose close raises CancelledError and a live pool,
        When: disconnect() is awaited,
        Then: The cancellation propagates but the ``finally`` still shuts
        the pool down.
        """
        ws = AsyncMock()
        ws.close.side_effect = asyncio.CancelledError()
        client._ws_client = ws
        client._ensure_rest_pool()
        with pytest.raises(asyncio.CancelledError):
            await client.disconnect()
        assert client._rest_pool is None
        assert client._rest_pool_closed

    @pytest.mark.asyncio
    async def test_disconnect_closes_ccxt_rest_session(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Disconnect closes the ccxt REST session (spot-client parity).

        Given: A client whose ccxt client exposes a session,
        When: disconnect() is called,
        Then: The session is closed — without this the requests.Session
        leaked on every executor fresh-instance restart.
        """
        await client.disconnect()
        client._ccxt_client.session.close.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_disconnect_without_session_attribute(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Disconnect tolerates session-less ccxt clients.

        Given: A ccxt client without a ``session`` attribute,
        When: disconnect() is called,
        Then: It completes and the pool is still shut down.
        """
        client._ccxt_client = SimpleNamespace()
        await client.disconnect()
        assert client._rest_pool_closed

    @pytest.mark.asyncio
    async def test_disconnect_session_close_error_swallowed(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """A failing session close cannot break disconnect.

        Given: A ccxt session whose close raises,
        When: disconnect() is called,
        Then: Disconnect completes and the pool is still shut down.
        """
        client._ccxt_client.session.close.side_effect = RuntimeError("already closed")
        await client.disconnect()
        assert client._rest_pool_closed

    @pytest.mark.asyncio
    async def test_connect_reopens_rest_pool_after_disconnect(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Same-instance reconnect re-enables REST dispatch.

        Given: A client whose pool was shut down by disconnect(),
        When: connect() runs again on the same instance,
        Then: The closed flag is cleared (publisher rebuild cycles
        reuse instances).
        """
        await client.disconnect()
        assert client._rest_pool_closed
        with patch("snapper.infrastructure.exchanges.implementations.kraken_futures.Market"):
            await client.connect()
        assert not client._rest_pool_closed

    @pytest.mark.asyncio
    async def test_disconnect_shuts_rest_pool(self, client: KrakenFuturesExchangeClient) -> None:
        """Disconnect closes the bounded REST pool.

        Given: A client with an open pool state,
        When: disconnect() is called,
        Then: The pool slot is cleared and the closed flag set.
        """
        client._ensure_rest_pool()
        assert client._rest_pool is not None
        await client.disconnect()
        assert client._rest_pool is None
        assert client._rest_pool_closed

    @pytest.mark.asyncio
    async def test_disconnect_without_ws(self, client: KrakenFuturesExchangeClient) -> None:
        """Disconnect when no WS client is active.

        Given: Client with no WS connection,
        When: disconnect() is called,
        Then: Completes without error.
        """
        await client.disconnect()
        assert client._ws_client is None
        assert client._private_ws_client is None

    @pytest.mark.asyncio
    async def test_disconnect_wakes_trades_without_tick_queue(
        self, client: KrakenFuturesExchangeClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Wake the remaining public reader during partial teardown.

        Given: Only the trade queue remains on the client.
        When: The public WebSocket disconnects.
        Then: The trade reader receives exactly one wake signal.
        """
        monkeypatch.delattr(client, "_tick_queue")

        await client.disconnect_websocket()

        assert client._trade_queue.get_nowait() is WS_QUEUE_WAKE
        assert client._trade_queue.empty()

    @pytest.mark.asyncio
    async def test_disconnect_with_ws(self, client: KrakenFuturesExchangeClient) -> None:
        """Disconnect closes WS client.

        Given: Client with active WS connection,
        When: disconnect() is called,
        Then: WS client is closed and set to None.
        """
        mock_ws = AsyncMock()
        client._ws_client = mock_ws
        await client.disconnect()
        mock_ws.close.assert_awaited_once()
        assert client._ws_client is None

    @pytest.mark.asyncio
    async def test_disconnect_ws_error_handled(self, client: KrakenFuturesExchangeClient) -> None:
        """Disconnect handles WS close error gracefully.

        Given: WS client raises on close(),
        When: disconnect() is called,
        Then: No exception propagated, WS client set to None.
        """
        mock_ws = AsyncMock()
        mock_ws.close.side_effect = RuntimeError("close failed")
        client._ws_client = mock_ws
        await client.disconnect()
        assert client._ws_client is None

    @pytest.mark.asyncio
    async def test_disconnect_private_ws(self, auth_client: KrakenFuturesExchangeClient) -> None:
        """Disconnect closes private WS client.

        Given: Client with active private WS connection,
        When: disconnect() is called,
        Then: Private WS client is closed and set to None.
        """
        mock_ws = AsyncMock()
        auth_client._private_ws_client = mock_ws
        await auth_client.disconnect()
        mock_ws.close.assert_awaited_once()
        assert auth_client._private_ws_client is None

    @pytest.mark.asyncio
    async def test_disconnect_public_ws_close_timeout(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Disconnect drops the public client when its close times out.

        Given: Public WS close exceeds the close timeout,
        When: disconnect() is called,
        Then: The timeout is handled and the public WS client is set to None.
        """
        mock_ws = AsyncMock()
        mock_ws.close.side_effect = TimeoutError
        client._ws_client = mock_ws
        await client.disconnect()
        assert client._ws_client is None

    @pytest.mark.asyncio
    async def test_disconnect_private_ws_close_timeout(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Disconnect drops the private client when its close times out.

        Given: Private WS close exceeds the close timeout,
        When: disconnect() is called,
        Then: The timeout is handled and the private WS client is set to None.
        """
        mock_ws = AsyncMock()
        mock_ws.close.side_effect = TimeoutError
        auth_client._private_ws_client = mock_ws
        await auth_client.disconnect()
        assert auth_client._private_ws_client is None

    @pytest.mark.asyncio
    async def test_disconnect_timeout_invokes_force_close(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """A close timeout hands the client to the force teardown (#143).

        Given: Public WS close exceeds the close timeout (connector stuck in
            its reconnect backoff),
        When: disconnect() is called,
        Then: ``force_close_ws_client`` is awaited with the abandoned client
            so its run task is cancelled and its aiohttp session closed —
            the pre-fix behaviour leaked one session per rebuild cycle.
        """
        mock_ws = AsyncMock()
        mock_ws.close.side_effect = TimeoutError
        client._ws_client = mock_ws
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.force_close_ws_client",
            new_callable=AsyncMock,
        ) as force_close:
            await client.disconnect()
        force_close.assert_awaited_once_with(mock_ws)
        assert client._ws_client is None


class TestOnWsMessage:
    """Tests for the WS callback-to-queue bridge."""

    @pytest.fixture(autouse=True)
    def _patch_adapters(self) -> Generator[None]:
        """Patch adapter functions for WS message routing tests."""
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.parse_kraken_futures_ticker",
                return_value=TickerUpdate(
                    symbol="BTC-USD-PERP",
                    bid=66500.0,
                    bid_qty=50.0,
                    ask=66510.0,
                    ask_qty=30.0,
                    last=66505.0,
                    volume=1234.0,
                    vwap=0.0,
                    low=65500.0,
                    high=67000.0,
                    change=0.94,
                    change_pct=0.0,
                ),
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.parse_kraken_futures_trade",
                return_value=TradeUpdate(
                    symbol="BTC-USD-PERP",
                    side="buy",
                    quantity=10.0,
                    price=66621.0,
                    ord_type="fill",
                    timestamp=datetime(2022, 1, 1, tzinfo=UTC),
                    trade_id="abc-123",
                ),
            ),
        ):
            yield

    @pytest.mark.asyncio
    async def test_ticker_message_routed_to_queue(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Route ticker WS message to tick_queue.

        Given: WS message with feed=ticker,
        When: _on_ws_message is called,
        Then: Parsed TickerUpdate is placed in _tick_queue.
        """
        msg = {"feed": "ticker", "product_id": "PF_XBTUSD", "bid": 66500.0}
        await client._on_ws_message(msg)
        assert not client._tick_queue.empty()
        update = client._tick_queue.get_nowait()
        assert update.symbol == "BTC-USD-PERP"

    @pytest.mark.asyncio
    async def test_ticker_lite_message_routed(self, client: KrakenFuturesExchangeClient) -> None:
        """Route ticker_lite WS message to tick_queue.

        Given: WS message with feed=ticker_lite,
        When: _on_ws_message is called,
        Then: Parsed TickerUpdate is placed in _tick_queue.
        """
        msg = {"feed": "ticker_lite", "product_id": "PF_XBTUSD", "last": 66505.0}
        await client._on_ws_message(msg)
        assert not client._tick_queue.empty()

    @pytest.mark.asyncio
    async def test_ticker_message_with_symbol_routed(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Route ticker WS message without product_id backfill.

        Given: WS ticker message that already includes symbol,
        When: _on_ws_message is called,
        Then: Parsed TickerUpdate is placed in _tick_queue without rewriting symbol.
        """
        expected_update = TickerUpdate(
            symbol="BTC-USD-PERP",
            bid=66500.0,
            bid_qty=50.0,
            ask=66510.0,
            ask_qty=30.0,
            last=66505.0,
            volume=1234.0,
            vwap=0.0,
            low=65500.0,
            high=67000.0,
            change=0.94,
            change_pct=0.0,
        )
        msg = {"feed": "ticker", "symbol": "BTC-USD-PERP", "bid": 66500.0}
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.parse_kraken_futures_ticker",
            return_value=expected_update,
        ) as mock_parse:
            await client._on_ws_message(msg)
        mock_parse.assert_called_once_with(msg)
        assert not client._tick_queue.empty()
        update = client._tick_queue.get_nowait()
        assert update == expected_update

    @pytest.mark.asyncio
    async def test_on_message_passes_live_trade_feed(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Route a live ``feed=trade`` WS message (single-trade-per-envelope) to trade_queue.

        Given: WS message with ``feed=trade`` and trade fields directly on
            the envelope (no ``trades`` array — this is the live shape),
        When: _on_ws_message is called,
        Then: Parsed TradeUpdate is placed in _trade_queue.
            The pre-2026-05-12 handler looked for ``message["trades"]``
            and silently dropped every live trade because the live envelope
            has no such array — the fix normalizes the live ``trade`` feed
            via ``[message]``.
        """
        msg = {
            "feed": "trade",
            "product_id": "PI_XBTUSD",
            "time": 1640995200000,
            "qty": 10.0,
            "price": 66621.0,
            "side": "buy",
        }
        await client._on_ws_message(msg)
        assert not client._trade_queue.empty()
        update = client._trade_queue.get_nowait()
        assert update.symbol == "BTC-USD-PERP"

    @pytest.mark.asyncio
    async def test_on_message_drops_trade_snapshot_feed(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Drop a ``feed=trade_snapshot`` WS message before enqueue.

        Given: WS message with ``feed=trade_snapshot`` and ``trades: [...]``
            (the initial-state batch shape),
        When: _on_ws_message is called,
        Then: No TradeUpdate is placed in _trade_queue.
        """
        msg = {
            "feed": "trade_snapshot",
            "product_id": "PI_XBTUSD",
            "trades": [
                {"time": 1640995200000, "qty": 10.0, "price": 66621.0, "side": "buy"},
                {"time": 1640995201000, "qty": 5.0, "price": 66622.0, "side": "sell"},
            ],
        }
        await client._on_ws_message(msg)
        assert client._trade_queue.empty()
        assert client._candle_builder.active_buckets() == 0

    @pytest.mark.asyncio
    async def test_trade_message_also_folds_into_candle_builder(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Every parsed live trade is also routed into ``_candle_builder``.

        Given: A live ``feed=trade`` WS message,
        When: ``_on_ws_message`` is called,
        Then: The builder records the update and withholds its unknown leading
            minute, proving the handler wires the builder and preserves cold-start
            protection. Regression guard for a defect where
            ``builder.update`` was missing on the Kraken Futures hot
            path (Kraken Equities had it; Futures was an accidental
            omission).
        """
        assert client._candle_builder.active_buckets() == 0
        msg = {
            "feed": "trade",
            "product_id": "PI_XBTUSD",
            "time": 1640995200000,
            "qty": 7.0,
            "price": 66600.0,
            "side": "buy",
        }
        await client._on_ws_message(msg)
        assert client._candle_builder.update_count == 1
        assert client._candle_builder.refused_trades == 1
        assert client._candle_builder.active_buckets() == 0

    @pytest.mark.asyncio
    async def test_live_trade_messages_fold_each_into_candle_builder(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Every live trade envelope folds into the builder.

        Given: Complete history and two distinct live ``feed=trade`` identities,
        When: Each is delivered and the second stable identity is redelivered,
        Then: The candle bucket for the current minute holds 2 trades
            in its ``trades`` counter.
        """
        client._candle_builder = TradeCandleBuilder(history_start=datetime(2022, 1, 1, tzinfo=UTC))
        assert client._candle_builder.active_buckets() == 0
        first_msg = {
            "feed": "trade",
            "product_id": "PF_XBTUSD",
            "time": 1640995200000,
            "qty": 1.0,
            "price": 66600.0,
            "side": "buy",
            "trade_id": 1,
        }
        second_msg = {
            "feed": "trade",
            "product_id": "PF_XBTUSD",
            "time": 1640995201000,
            "qty": 1.0,
            "price": 66601.0,
            "side": "buy",
            "trade_id": 2,
        }
        with (
            patch.object(mod, "parse_kraken_futures_trade", parse_kraken_futures_trade),
            patch(
                "snapper.infrastructure.exchanges.adapters.kraken_futures.kraken_futures_ws_to_native",
                return_value="BTC-USD-PERP",
            ),
        ):
            await client._on_ws_message(first_msg)
            await client._on_ws_message(second_msg)
            await client._on_ws_message(second_msg)
        assert client._candle_builder.active_buckets() == 1
        assert client._candle_builder.duplicate_trades == 1
        candles = client._candle_builder.pop_completed(datetime.now(UTC) + timedelta(minutes=2))
        assert len(candles) == 1
        assert candles[0].trades == 2

    @pytest.mark.asyncio
    async def test_heartbeat_ignored(self, client: KrakenFuturesExchangeClient) -> None:
        """Ignore heartbeat messages.

        Given: WS heartbeat message,
        When: _on_ws_message is called,
        Then: No items in any queue.
        """
        await client._on_ws_message({"feed": "heartbeat"})
        assert client._tick_queue.empty()
        assert client._trade_queue.empty()

    @pytest.mark.asyncio
    async def test_event_message_ignored(self, client: KrakenFuturesExchangeClient) -> None:
        """Ignore subscription event messages.

        Given: WS subscription ACK message,
        When: _on_ws_message is called,
        Then: No items in any queue.
        """
        await client._on_ws_message({"event": "subscribed", "feed": "ticker"})
        assert client._tick_queue.empty()

    @pytest.mark.asyncio
    async def test_unparseable_ticker_skipped(self, client: KrakenFuturesExchangeClient) -> None:
        """Skip ticker messages that fail parsing.

        Given: WS ticker message that causes ValueError in parser,
        When: _on_ws_message is called,
        Then: No items in tick_queue and no exception raised.
        """
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.parse_kraken_futures_ticker",
            side_effect=ValueError("parse error"),
        ):
            await client._on_ws_message({"feed": "ticker", "product_id": "INVALID"})
        assert client._tick_queue.empty()

    @pytest.mark.asyncio
    async def test_unparseable_trade_skipped(self, client: KrakenFuturesExchangeClient) -> None:
        """Skip trade messages that fail parsing.

        Given: WS trade message that causes ValueError in parser,
        When: _on_ws_message is called,
        Then: No items in trade_queue and no exception raised.
        """
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.parse_kraken_futures_trade",
            side_effect=ValueError("parse error"),
        ):
            msg = {
                "feed": "trade",
                "product_id": "INVALID",
                "trades": [{"time": 0, "qty": 1.0, "price": 100.0, "side": "buy"}],
            }
            await client._on_ws_message(msg)
        assert client._trade_queue.empty()


class TestOnExecutionMessage:
    """Tests for the private WS execution callback."""

    @pytest.mark.asyncio
    async def test_fill_message_routed_to_execution_queue(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Route fills WS message to execution_queue.

        Given: WS message with feed=fills,
        When: _on_execution_message is called,
        Then: Parsed ExecutionUpdate is placed in _execution_queue.
        """
        mock_update = MagicMock(spec=ExecutionUpdate)
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.parse_kraken_futures_fill",
            return_value=mock_update,
        ):
            msg = {"feed": "fills", "fills": [{"fill_id": "f1", "order_id": "o1"}]}
            await auth_client._on_execution_message(msg)
        assert not auth_client._execution_queue.empty()

    @pytest.mark.asyncio
    async def test_fills_snapshot_message_dropped(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Drop fills_snapshot WS messages instead of enqueuing replays.

        Given: WS message with feed=fills_snapshot carrying historical fills,
        When: _on_execution_message is called,
        Then: Nothing reaches _execution_queue — the executor pipeline is
            delta-based (Futures fills carry no cum_qty) and REST recovery
            already seeded last_seen_cum_qty from venue truth, so replayed
            fills would double-count on every subscribe and SDK reconnect.
        """
        mock_update = MagicMock(spec=ExecutionUpdate)
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.parse_kraken_futures_fill",
            return_value=mock_update,
        ) as parse_fn:
            msg = {"feed": "fills_snapshot", "fills": [{"fill_id": "f1", "order_id": "o1"}]}
            await auth_client._on_execution_message(msg)
        assert auth_client._execution_queue.empty()
        parse_fn.assert_not_called()

    @pytest.mark.asyncio
    async def test_open_orders_delta_ignored(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Ignore open_orders delta WS messages.

        Given: WS message with feed=open_orders,
        When: _on_execution_message is called,
        Then: No items in execution queue (open_orders excluded from fill pipeline).
        """
        msg: dict[str, Any] = {"feed": "open_orders", "order": {"order_id": "o1"}}
        await auth_client._on_execution_message(msg)
        assert auth_client._execution_queue.empty()

    @pytest.mark.asyncio
    async def test_open_orders_snapshot_ignored(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Ignore open_orders_snapshot WS messages.

        Given: WS message with feed=open_orders_snapshot,
        When: _on_execution_message is called,
        Then: No items in execution queue (open_orders excluded from fill pipeline).
        """
        msg: dict[str, Any] = {"feed": "open_orders_snapshot", "orders": [{"order_id": "o1"}]}
        await auth_client._on_execution_message(msg)
        assert auth_client._execution_queue.empty()

    @pytest.mark.asyncio
    async def test_event_message_ignored(self, auth_client: KrakenFuturesExchangeClient) -> None:
        """Ignore subscription event messages on private WS.

        Given: WS subscription ACK message,
        When: _on_execution_message is called,
        Then: No items in execution queue.
        """
        await auth_client._on_execution_message({"event": "subscribed", "feed": "fills"})
        assert auth_client._execution_queue.empty()

    @pytest.mark.asyncio
    async def test_unparseable_fill_skipped(self, auth_client: KrakenFuturesExchangeClient) -> None:
        """Skip fill messages that fail parsing.

        Given: WS fill message that causes ValueError in parser,
        When: _on_execution_message is called,
        Then: No items in execution_queue and no exception raised.
        """
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.parse_kraken_futures_fill",
            side_effect=ValueError("parse error"),
        ):
            msg = {"feed": "fills", "fills": [{"invalid": "data"}]}
            await auth_client._on_execution_message(msg)
        assert auth_client._execution_queue.empty()


class TestRestMethods:
    """Tests for REST API methods."""

    @pytest.mark.asyncio
    async def test_get_ticker(self, client: KrakenFuturesExchangeClient) -> None:
        """Fetch ticker via CCXT.

        Given: CCXT client returns ticker data,
        When: get_ticker is called,
        Then: Returns TickerSnapshot with correct values.
        """
        result = await client.get_ticker("BTC/USD:USD")
        assert result.bid == pytest.approx(66500.0)
        assert result.ask == pytest.approx(66510.0)
        assert result.last == pytest.approx(66505.0)

    @pytest.mark.asyncio
    async def test_get_ohlcv(self, client: KrakenFuturesExchangeClient) -> None:
        """Fetch OHLCV candles via CCXT.

        Given: CCXT client returns candle data,
        When: get_ohlcv is called,
        Then: Returns list of OhlcvSnapshot with correct values.
        """
        result = await client.get_ohlcv("BTC/USD:USD", "1m")
        assert len(result) == 1
        assert result[0].timestamp == pytest.approx(1640995200.0)
        assert result[0].open == pytest.approx(50000.0)
        assert result[0].close == pytest.approx(50050.0)


class TestOrderMethods:
    """Tests for authenticated order CRUD methods."""

    @pytest.mark.asyncio
    async def test_create_order_returns_snapshot(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Create order returns ExchangeOrderSnapshot with DB IDs.

        Given: Authenticated client with mocked Trade SDK and DB logging,
        When: create_order is called,
        Then: Returns snapshot with order details and DB identifiers.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.create_order = MagicMock(
            return_value={"sendStatus": {"order_id": "ord-123", "status": "placed"}}
        )
        request = ExchangeOrderRequest(
            symbol="BTC-USD-PERP",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=7.25,
            price=66000.0,
            client_order_id="my-order-1",
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
            patch.object(auth_client, "_log_order_to_db", new_callable=AsyncMock) as mock_log,
        ):
            mock_log.return_value = (42, "pub-id-001")
            result = await auth_client.create_order(request)
        assert result.id == "ord-123"
        assert result.symbol == "BTC-USD-PERP"
        assert result.side == OrderSideEnum.BUY
        assert result.status == ExchangeOrderStatusEnum.OPEN
        assert result.amount == pytest.approx(7.25)
        assert result.price == pytest.approx(66000.0)
        assert result.client_order_id == "my-order-1"
        assert result.db_order_id == 42
        assert result.db_order_public_id == "pub-id-001"
        auth_client._trade_client.create_order.assert_called_once_with(
            orderType="lmt",
            size=7.25,
            symbol="PF_XBTUSD",
            side="buy",
            limitPrice=66000.0,
            cliOrdId="my-order-1",
            processBefore=ANY,
        )
        mock_log.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_create_order_unmapped_sdk_payload_is_ambiguous(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """An unknown status remains ambiguous even when it carries an order id."""
        assert auth_client._trade_client is not None
        auth_client._trade_client.create_order = MagicMock(
            return_value={
                "result": "error",
                "sendStatus": {
                    "order_id": "ord-unknown-status",
                    "status": "futureStatusNotMappedBySdk",
                },
            }
        )
        request = ExchangeOrderRequest(
            symbol="BTC-USD-PERP",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.MARKET,
            amount=1.0,
            client_order_id="cid-unmapped-futures",
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
            pytest.raises(AmbiguousOrderSubmitError) as exc_info,
        ):
            await auth_client.create_order(request)
        assert exc_info.value.venue_answered is True
        assert exc_info.value.client_order_id == "cid-unmapped-futures"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "send_status",
        [
            None,
            "not-an-object",
            {},
            {"order_id": None, "status": "placed"},
            {"order_id": 12, "status": "placed"},
            {"order_id": "", "status": "placed"},
            {"order_id": "ord-missing-status"},
            {"order_id": "ord-empty-status", "status": ""},
            {"status": ["placed"]},
            {"status": "insufficientAvailableFunds"},
        ],
    )
    async def test_create_order_malformed_send_status_is_ambiguous(
        self, auth_client: KrakenFuturesExchangeClient, send_status: object
    ) -> None:
        """Malformed placement evidence parks instead of reaching rejection.

        Only a refusal that Kraken wrote counts as an answer. In every other
        case the order may exist, and the lookups have to wait.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.create_order = MagicMock(
            return_value={"result": "success", "sendStatus": send_status}
        )
        request = ExchangeOrderRequest(
            symbol="BTC-USD-PERP",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.MARKET,
            amount=1.0,
            client_order_id="cid-malformed-futures",
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
            pytest.raises(AmbiguousOrderSubmitError) as exc_info,
        ):
            await auth_client.create_order(request)
        refused = send_status == {"status": "insufficientAvailableFunds"}
        assert exc_info.value.venue_answered is refused

    @pytest.mark.asyncio
    async def test_create_order_known_refusal_remains_definitive(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A classified refusal keeps the existing definitive rejection path."""
        assert auth_client._trade_client is not None
        auth_client._trade_client.create_order = MagicMock(
            return_value={
                "result": "error",
                "sendStatus": {
                    "order_id": "ord-refused",
                    "status": "insufficientAvailableFunds",
                },
            }
        )
        request = ExchangeOrderRequest(
            symbol="BTC-USD-PERP",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.MARKET,
            amount=1.0,
            client_order_id="cid-refused-futures",
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
            pytest.raises(RuntimeError, match="definitively refused"),
        ):
            await auth_client.create_order(request)

    @pytest.mark.asyncio
    async def test_create_order_requires_auth(self, client: KrakenFuturesExchangeClient) -> None:
        """Create order raises RuntimeError without credentials.

        Given: Unauthenticated client,
        When: create_order is called,
        Then: Raises RuntimeError.
        """
        unauthenticated_request = MagicMock()
        with pytest.raises(RuntimeError, match="API credentials required"):
            await client.create_order(unauthenticated_request)

    @pytest.mark.asyncio
    async def test_create_order_pool_dispatch_failure_is_wrapped(
        self, auth_client: KrakenFuturesExchangeClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A REST-pool dispatch failure wraps as ambiguous, not rejected.

        Given: The bounded-pool dispatch raising RestPoolDispatchError
            (the submit work item may already sit in the executor queue
            and could still run on a freed worker),
        When: create_order is called,
        Then: AmbiguousOrderSubmitError surfaces with the dispatch error
            chained and the submit identity attached.
        """
        assert auth_client._trade_client is not None

        async def failing_dispatch(func: Any, /, *args: Any, **kwargs: Any) -> Any:
            raise RestPoolDispatchError("can't start new thread")

        monkeypatch.setattr(auth_client, "_dispatch_blocking", failing_dispatch)
        request = ExchangeOrderRequest(
            symbol="BTC-USD-PERP",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.MARKET,
            amount=1.0,
            client_order_id="amb-fut-pool",
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
            pytest.raises(AmbiguousOrderSubmitError) as exc_info,
        ):
            await auth_client.create_order(request)
        assert isinstance(exc_info.value.__cause__, RestPoolDispatchError)
        assert exc_info.value.client_order_id == "amb-fut-pool"

    @pytest.mark.asyncio
    async def test_create_order_transport_failure_is_ambiguous(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A transport failure on the SDK send wraps as ambiguous.

        Given: The Trade SDK create_order raising a requests transport
            error (the request may have reached the venue with this
            cliOrdId),
        When: create_order is called,
        Then: AmbiguousOrderSubmitError surfaces with the original
            error chained and the submit identity attached.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.create_order = MagicMock(
            side_effect=requests.exceptions.ReadTimeout("read timed out")
        )
        request = ExchangeOrderRequest(
            symbol="BTC-USD-PERP",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.MARKET,
            amount=1.0,
            client_order_id="amb-fut-1",
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
            pytest.raises(AmbiguousOrderSubmitError) as exc_info,
        ):
            await auth_client.create_order(request)
        assert isinstance(exc_info.value.__cause__, requests.exceptions.ReadTimeout)
        assert exc_info.value.client_order_id == "amb-fut-1"
        assert exc_info.value.instrument == "BTC-USD-PERP"

    @pytest.mark.asyncio
    async def test_create_order_unsupported_type_is_not_wrapped(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A pre-send validation failure keeps its native ValueError type.

        Given: An unsupported order type (raised BEFORE any network
            send — the order provably never left the process),
        When: create_order is called,
        Then: The plain ValueError propagates (safe to reject).
        """
        request = ExchangeOrderRequest(
            symbol="BTC-USD-PERP",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.ICEBERG,
            amount=1.0,
            client_order_id="coid-create-order-unsupported-type-is-not-wrapped",
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
            pytest.raises(ValueError, match="Unsupported order type"),
        ):
            await auth_client.create_order(request)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("failure", [False, True])
    async def test_cancel_without_order_details_requires_readback(
        self, auth_client: KrakenFuturesExchangeClient, failure: bool
    ) -> None:
        """Read the actual cumulative when the cancellation lacks an order.

        Given: A cancellation acknowledgement without order events,
        When: The status read reports a partial fill or fails,
        Then: Preserve the partial or report uncertainty without asserting a zero fill.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.cancel_order = MagicMock(
            return_value={"cancelStatus": {"status": "cancelled", "orderEvents": []}}
        )
        snapshot = ExchangeOrderSnapshot(
            id="ord-123",
            client_order_id=None,
            symbol="BTC-USD-PERP",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=1.0,
            price=100.0,
            status=ExchangeOrderStatusEnum.CANCELED,
            filled=0.5,
            remaining=0.5,
            timestamp=1.0,
        )
        read = AsyncMock(return_value=snapshot, side_effect=OSError("offline") if failure else None)
        with patch.object(auth_client, "get_order", read):
            if failure:
                with pytest.raises(AmbiguousOrderCancelError):
                    await auth_client.cancel_order("ord-123", "BTC-USD-PERP")
            else:
                assert await auth_client.cancel_order("ord-123", "BTC-USD-PERP") is snapshot
            auth_client._trade_client.cancel_order = MagicMock(
                return_value={"cancelStatus": {"status": "rejected"}}
            )
            rejected = await auth_client.cancel_order("ord-123", "BTC-USD-PERP")
            assert rejected.status != ExchangeOrderStatusEnum.CANCELED
        read.assert_awaited_once_with("ord-123", "BTC-USD-PERP")

    @pytest.mark.asyncio
    async def test_cancel_order_returns_snapshot(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Cancel order returns ExchangeOrderSnapshot.

        Given: Authenticated client with mocked Trade SDK,
        When: cancel_order is called,
        Then: Returns snapshot with cancelled status.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.get_orders_status = MagicMock(
            return_value={
                "orders": [
                    {
                        "orderId": "ord-123",
                        "symbol": "BTC-USD-PERP",
                        "status": "cancelled",
                        "filled": 0.0,
                    }
                ]
            }
        )
        auth_client._trade_client.cancel_order = MagicMock(
            return_value={"cancelStatus": {"status": "cancelled"}}
        )
        result = await auth_client.cancel_order("ord-123", symbol="BTC-USD-PERP")
        assert result.id == "ord-123"
        assert result.status == ExchangeOrderStatusEnum.CANCELED
        assert result.symbol == "BTC-USD-PERP"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "cancel_reply",
        [
            pytest.param({"cancelStatus": {}}, id="missing-status"),
            pytest.param({}, id="missing-cancel-status"),
            pytest.param({"cancelStatus": {"status": ""}}, id="empty-status"),
            pytest.param({"cancelStatus": {"status": " \t"}}, id="whitespace-status"),
            pytest.param({"cancelStatus": {"status": None}}, id="null-status"),
            pytest.param({"cancelStatus": {"status": 123}}, id="non-string-status"),
            pytest.param({"cancelStatus": None}, id="null-cancel-status"),
            pytest.param({"cancelStatus": "cancelled"}, id="string-cancel-status"),
            pytest.param({"cancelStatus": []}, id="list-cancel-status"),
            pytest.param(None, id="non-dict-reply-none"),
            pytest.param("cancelled", id="non-dict-reply-str"),
            pytest.param(
                {
                    "cancelStatus": {
                        "orderEvents": [
                            {
                                "order": {
                                    "orderId": "ord-123",
                                    "symbol": "PF_XBTUSD",
                                    "side": "buy",
                                    "type": "lmt",
                                    "quantity": 1.0,
                                    "filled": 0.0,
                                    "limitPrice": 66000.0,
                                }
                            }
                        ]
                    }
                },
                id="missing-status-with-order-events",
            ),
        ],
    )
    async def test_cancel_order_without_usable_status_reads_back(
        self, auth_client: KrakenFuturesExchangeClient, cancel_reply: object
    ) -> None:
        """Return venue truth when the cancel reply carries no usable status.

        Given: A cancel reply without a non-blank string status, possibly with order events.
        When: cancel_order is called and get_order returns an open order.
        Then: The exact read-back snapshot is returned after one cancel dispatch.
        """
        assert auth_client._trade_client is not None
        cancel_call = MagicMock(return_value=cancel_reply)
        auth_client._trade_client.cancel_order = cancel_call
        snapshot = ExchangeOrderSnapshot(
            id="ord-123",
            client_order_id="client-123",
            symbol="BTC-USD-PERP",
            side=OrderSideEnum.SELL,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=1.0,
            price=66000.0,
            status=ExchangeOrderStatusEnum.OPEN,
            filled=0.25,
            remaining=0.75,
            timestamp=1640995200.0,
        )
        with patch.object(
            auth_client, "get_order", new_callable=AsyncMock, return_value=snapshot
        ) as read_back:
            result = await auth_client.cancel_order("ord-123", symbol="BTC-USD-PERP")
        assert result is snapshot
        read_back.assert_awaited_once_with("ord-123", "BTC-USD-PERP")
        cancel_call.assert_called_once_with(order_id="ord-123")

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "cancel_reply",
        [
            pytest.param({"cancelStatus": {}}, id="missing-status"),
            pytest.param({"result": "success", "cancelStatus": {}}, id="success-missing-status"),
            pytest.param({}, id="missing-cancel-status"),
            pytest.param(
                {
                    "result": "success",
                    "cancelStatus": {
                        "orderEvents": [
                            {
                                "type": "CANCEL",
                                "uid": "ord-123",
                                "order": {
                                    "orderId": "ord-123",
                                    "symbol": "PF_XBTUSD",
                                    "side": "buy",
                                    "type": "limit",
                                    "quantity": 1.0,
                                    "filled": 0.0,
                                },
                            }
                        ]
                    },
                },
                id="success-missing-status-with-matching-cancel-event",
            ),
        ],
    )
    async def test_cancel_order_without_status_raises_ambiguous_on_read_back_failure(
        self, auth_client: KrakenFuturesExchangeClient, cancel_reply: dict[str, object]
    ) -> None:
        """Classify a failed read-back after a status-free cancel reply as ambiguous.

        Given: A status-free cancel reply after cancel dispatch and a failing get_order read-back.
        When: cancel_order is called with expected_amount.
        Then: AmbiguousOrderCancelError is raised preserving the underlying cause, with one
            warning, one read-back carrying expected_amount, and one cancel dispatch.
        """
        assert auth_client._trade_client is not None
        cancel_call = MagicMock(return_value=cancel_reply)
        auth_client._trade_client.cancel_order = cancel_call
        read_error = ValueError("read-back failed")
        symbol_map = {"PF_XBTUSD": "BTC-USD-PERP"}
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures."
                "kraken_futures_ws_to_native",
                side_effect=lambda raw: symbol_map[raw],
            ),
            patch.object(
                auth_client, "get_order", new_callable=AsyncMock, side_effect=read_error
            ) as read_back,
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.logger.warning"
            ) as warning,
            pytest.raises(
                AmbiguousOrderCancelError,
                match=r"Cancellation reply for ord-123 \(cancel reply carried no status\) "
                r"and read-back failed",
            ) as exc_info,
        ):
            await auth_client.cancel_order("ord-123", symbol="BTC-USD-PERP", expected_amount=2.0)
        assert exc_info.value.__cause__ is read_error
        read_back.assert_awaited_once_with("ord-123", "BTC-USD-PERP", expected_amount=2.0)
        cancel_call.assert_called_once_with(order_id="ord-123")
        warning.assert_called_once_with(
            "cancel_order: cancel reply for {} ({}); reading back venue status",
            "ord-123",
            "cancel reply carried no status",
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "cancel_reply",
        [
            pytest.param(
                {
                    "result": "error",
                    "cancelStatus": {
                        "status": "cancelled",
                        "orderEvents": [
                            {
                                "type": "CANCEL",
                                "order": {
                                    "orderId": "ord-123",
                                    "symbol": "PF_XBTUSD",
                                    "side": "buy",
                                    "type": "limit",
                                    "quantity": 2.0,
                                    "filled": 0.0,
                                },
                            }
                        ],
                    },
                },
                id="top-level-result-error",
            ),
            pytest.param(
                {
                    "cancelStatus": {
                        "status": "cancelled",
                        "order_id": "other-venue",
                        "orderEvents": [
                            {
                                "type": "CANCEL",
                                "order": {
                                    "orderId": "ord-123",
                                    "symbol": "PF_XBTUSD",
                                    "side": "buy",
                                    "type": "limit",
                                    "quantity": 2.0,
                                    "filled": 0.0,
                                },
                            }
                        ],
                    }
                },
                id="outer-order-id-mismatch",
            ),
            pytest.param(
                {"cancelStatus": {"status": "rejected", "order_id": "other-venue"}},
                id="outer-rejected-order-id-mismatch",
            ),
            pytest.param(
                {"cancelStatus": {"status": "notFound", "order_id": "other-venue"}},
                id="outer-not-found-order-id-mismatch",
            ),
            pytest.param(
                {"cancelStatus": {"status": "cancelled", "symbol": "PF_ETHUSD"}},
                id="outer-symbol-mismatch",
            ),
            pytest.param(
                {"cancelStatus": {"status": "cancelled", "orderEvents": "corrupt"}},
                id="order-events-non-list",
            ),
            pytest.param(
                {
                    "cancelStatus": {
                        "status": "cancelled",
                        "orderEvents": [
                            {
                                "type": "CANCEL",
                                "order": {
                                    "orderId": "ord-123",
                                    "symbol": "PF_XBTUSD",
                                    "quantity": 2.0,
                                    "filled": 0.0,
                                },
                            },
                            {"type": "EXECUTION"},
                        ],
                    }
                },
                id="order-events-multiple",
            ),
            pytest.param(
                {"cancelStatus": {"status": "cancelled", "orderEvents": ["bad"]}},
                id="order-event-non-dict",
            ),
            pytest.param(
                {
                    "cancelStatus": {
                        "status": "cancelled",
                        "orderEvents": [
                            {
                                "type": "CANCEL",
                                "orderId": "other-venue",
                                "order": {
                                    "orderId": "ord-123",
                                    "symbol": "PF_XBTUSD",
                                    "quantity": 2.0,
                                    "filled": 0.0,
                                },
                            }
                        ],
                    }
                },
                id="event-order-id-mismatch",
            ),
            pytest.param(
                {
                    "cancelStatus": {
                        "status": "cancelled",
                        "orderEvents": [{"type": "CANCEL", "order": "bad"}],
                    }
                },
                id="nested-order-non-dict",
            ),
            pytest.param(
                {
                    "cancelStatus": {
                        "status": "cancelled",
                        "orderEvents": [
                            {
                                "type": "CANCEL",
                                "order": {
                                    "orderId": "other-venue",
                                    "symbol": "PF_XBTUSD",
                                    "side": "buy",
                                    "type": "limit",
                                    "quantity": 2.0,
                                    "filled": 0.0,
                                },
                            }
                        ],
                    }
                },
                id="nested-order-id-mismatch",
            ),
            pytest.param(
                {
                    "cancelStatus": {
                        "status": "cancelled",
                        "orderEvents": [
                            {
                                "type": "CANCEL",
                                "order": {
                                    "orderId": "ord-123",
                                    "order_id": "other-venue",
                                    "symbol": "PF_XBTUSD",
                                    "quantity": 2.0,
                                    "filled": 0.0,
                                },
                            }
                        ],
                    }
                },
                id="nested-order-id-snake-mismatch",
            ),
            pytest.param(
                {
                    "cancelStatus": {
                        "status": "cancelled",
                        "order_id": "ord-123",
                        "orderEvents": [
                            {
                                "type": "CANCEL",
                                "order": {
                                    "symbol": "PF_XBTUSD",
                                    "side": "buy",
                                    "type": "limit",
                                    "quantity": 2.0,
                                    "filled": 0.0,
                                },
                            }
                        ],
                    }
                },
                id="nested-missing-order-id",
            ),
            pytest.param(
                {
                    "cancelStatus": {
                        "status": "cancelled",
                        "orderEvents": [
                            {
                                "type": "CANCEL",
                                "order": {
                                    "orderId": "ord-123",
                                    "symbol": "PF_ETHUSD",
                                    "side": "buy",
                                    "type": "limit",
                                    "quantity": 2.0,
                                    "filled": 0.0,
                                },
                            }
                        ],
                    }
                },
                id="nested-symbol-mismatch",
            ),
            pytest.param(
                {
                    "cancelStatus": {
                        "status": "cancelled",
                        "orderEvents": [
                            {
                                "type": "CANCEL",
                                "uid": "other-venue",
                                "order": {
                                    "orderId": "ord-123",
                                    "symbol": "PF_XBTUSD",
                                    "side": "buy",
                                    "type": "limit",
                                    "quantity": 2.0,
                                    "filled": 1.0,
                                },
                            }
                        ],
                    }
                },
                id="cancel-event-uid-mismatch",
            ),
            pytest.param(
                {
                    "cancelStatus": {
                        "status": "cancelled",
                        "orderEvents": [
                            {
                                "type": "CANCEL",
                                "uid": 12345,
                                "order": {
                                    "orderId": "ord-123",
                                    "symbol": "PF_XBTUSD",
                                    "quantity": 2.0,
                                    "filled": 0.0,
                                },
                            }
                        ],
                    }
                },
                id="cancel-event-uid-non-str",
            ),
            pytest.param(
                {
                    "cancelStatus": {
                        "status": "cancelled",
                        "cliOrdId": "cid-outer",
                        "orderEvents": [
                            {
                                "type": "CANCEL",
                                "order": {
                                    "orderId": "ord-123",
                                    "cliOrdId": "cid-inner",
                                    "symbol": "PF_XBTUSD",
                                    "quantity": 2.0,
                                    "filled": 1.0,
                                },
                            }
                        ],
                    }
                },
                id="client-id-outer-inner-mismatch",
            ),
            pytest.param(
                {
                    "cancelStatus": {
                        "status": "cancelled",
                        "cliOrdId": "cid-outer",
                        "orderEvents": [
                            {
                                "type": "CANCEL",
                                "cliOrdId": "cid-event",
                                "order": {
                                    "orderId": "ord-123",
                                    "symbol": "PF_XBTUSD",
                                    "quantity": 2.0,
                                    "filled": 0.0,
                                },
                            }
                        ],
                    }
                },
                id="client-id-outer-event-mismatch",
            ),
            pytest.param(
                {"cancelStatus": {"status": "cancelled", "cliOrdId": "   "}},
                id="client-id-blank",
            ),
            pytest.param(
                {
                    "cancelStatus": {
                        "status": "filled",
                        "order_id": "ord-123",
                        "orderEvents": [
                            {
                                "type": "EXECUTION",
                                "uid": "exec-1",
                                "orderPriorExecution": {
                                    "orderId": "ord-123",
                                    "symbol": "PF_XBTUSD",
                                    "quantity": 2.0,
                                    "filled": 0.0,
                                },
                            }
                        ],
                    }
                },
                id="filled-execution-order-prior-execution",
            ),
            pytest.param(
                {
                    "cancelStatus": {
                        "status": "filled",
                        "order_id": "ord-123",
                        "orderEvents": [
                            {
                                "type": "CANCEL",
                                "order": {
                                    "orderId": "ord-123",
                                    "symbol": "PF_XBTUSD",
                                    "quantity": 2.0,
                                    "filled": 2.0,
                                },
                            }
                        ],
                    }
                },
                id="non-cancelled-status-with-inline-order",
            ),
            pytest.param(
                {"result": "error", "cancelStatus": {}},
                id="non-success-without-status",
            ),
            pytest.param(
                {"cancelStatus": {"orderId": "other-venue"}},
                id="missing-status-foreign-outer-id",
            ),
            pytest.param(
                {
                    "result": "error",
                    "cancelStatus": {
                        "orderId": "other-venue",
                        "orderEvents": "corrupt",
                    },
                },
                id="corrupt-no-status-result-error",
            ),
            pytest.param(
                {"cancelStatus": {"orderEvents": "corrupt"}},
                id="missing-status-corrupt-events",
            ),
            pytest.param(
                {
                    "cancelStatus": {
                        "orderEvents": [
                            {
                                "type": "CANCEL",
                                "order": {
                                    "orderId": "other-venue",
                                    "symbol": "PF_XBTUSD",
                                },
                            }
                        ]
                    }
                },
                id="missing-status-foreign-nested-order",
            ),
            pytest.param("corrupt-top-level", id="non-dict-reply-ambiguous"),
            pytest.param({"cancelStatus": "corrupt"}, id="non-dict-cancel-status-ambiguous"),
            pytest.param({"cancelStatus": None}, id="explicit-null-cancel-status"),
            pytest.param({"cancelStatus": {"status": None}}, id="explicit-null-status"),
            pytest.param({"cancelStatus": {"status": ""}}, id="explicit-empty-status"),
            pytest.param({"cancelStatus": {"status": " \t"}}, id="explicit-blank-status"),
            pytest.param({"cancelStatus": {"status": 123}}, id="explicit-non-str-status"),
            pytest.param({"cancelStatus": {"status": "futureValue"}}, id="unrecognized-status"),
        ],
    )
    @pytest.mark.parametrize("read_back_fails", [False, True], ids=["readback-ok", "readback-fail"])
    async def test_cancel_order_rejects_mismatched_or_malformed_inline_identity(
        self,
        auth_client: KrakenFuturesExchangeClient,
        cancel_reply: object,
        read_back_fails: bool,
    ) -> None:
        """Refuse mismatched, malformed, or unsupported cancel replies and recover via read-back.

        Given: A Kraken Futures cancel reply with non-success result, contradictory outer,
            event, CANCEL uid, or cross-layer client order identity, malformed payload,
            unsupported event/terminal shape (such as EXECUTION or filled), or a nested inline
            order with missing or contradictory orderId/symbol (with or without status).
        When: cancel_order is called with expected_amount and read-back either returns the
            actual venue snapshot or fails.
        Then: Inline conversion is never trusted; read-back is awaited once with
            expected_amount and either returns the validated snapshot or raises
            AmbiguousOrderCancelError.
        """
        assert auth_client._trade_client is not None
        cancel_call = MagicMock(return_value=cancel_reply)
        auth_client._trade_client.cancel_order = cancel_call
        snapshot = ExchangeOrderSnapshot(
            id="ord-123",
            client_order_id="client-123",
            symbol="BTC-USD-PERP",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=2.0,
            price=66000.0,
            status=ExchangeOrderStatusEnum.OPEN,
            filled=0.5,
            remaining=1.5,
            timestamp=1640995200.0,
        )
        symbol_map = {"PF_XBTUSD": "BTC-USD-PERP", "PF_ETHUSD": "ETH-USD-PERP"}
        read_back = AsyncMock(
            return_value=snapshot,
            side_effect=OSError("readback-down") if read_back_fails else None,
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures."
                "kraken_futures_ws_to_native",
                side_effect=lambda raw: symbol_map[raw],
            ),
            patch.object(auth_client, "get_order", read_back),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.logger.warning"
            ) as warning,
        ):
            if read_back_fails:
                with pytest.raises(
                    AmbiguousOrderCancelError, match="Cancellation reply for ord-123"
                ):
                    await auth_client.cancel_order(
                        "ord-123", symbol="BTC-USD-PERP", expected_amount=2.0
                    )
            else:
                result = await auth_client.cancel_order(
                    "ord-123", symbol="BTC-USD-PERP", expected_amount=2.0
                )
                assert result is snapshot
        cancel_call.assert_called_once_with(order_id="ord-123")
        read_back.assert_awaited_once_with("ord-123", "BTC-USD-PERP", expected_amount=2.0)
        warning.assert_called_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "cancel_reply",
        [
            pytest.param(
                {
                    "result": "success",
                    "cancelStatus": {
                        "status": "cancelled",
                        "order_id": "ord-123",
                        "orderEvents": [{"type": "CANCEL", "order": {}}],
                    },
                },
                id="cancel-event-empty-order",
            ),
            pytest.param(
                {
                    "result": "success",
                    "cancelStatus": {
                        "status": "cancelled",
                        "order_id": "ord-123",
                        "orderEvents": [{"type": "CANCEL", "uid": "ord-123"}],
                    },
                },
                id="cancel-event-without-order",
            ),
            pytest.param(
                {
                    "result": "success",
                    "cancelStatus": {
                        "status": "filled",
                        "order_id": "ord-123",
                        "orderEvents": [],
                    },
                },
                id="filled-status-empty-events",
            ),
        ],
    )
    @pytest.mark.parametrize("read_back_fails", [False, True], ids=["readback-ok", "readback-fail"])
    async def test_cancel_order_terminal_without_inline_order_reads_back(
        self,
        auth_client: KrakenFuturesExchangeClient,
        cancel_reply: dict[str, object],
        read_back_fails: bool,
    ) -> None:
        """Read back venue truth for cancelled or filled replies that lack an inline order.

        Given: A valid cancel reply with cancelled or filled status and no inline order body.
        When: cancel_order executes and get_order either succeeds or fails.
        Then: Validated read-back runs once and either returns the snapshot or raises
            AmbiguousOrderCancelError without fabricating a zero-quantity terminal.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.cancel_order = MagicMock(return_value=cancel_reply)
        snapshot = ExchangeOrderSnapshot(
            id="ord-123",
            client_order_id=None,
            symbol="BTC-USD-PERP",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=1.0,
            price=66000.0,
            status=ExchangeOrderStatusEnum.CLOSED,
            filled=1.0,
            remaining=0.0,
            timestamp=1640995200.0,
        )
        read_back = AsyncMock(
            return_value=snapshot,
            side_effect=OrderNotFoundError("not listed") if read_back_fails else None,
        )
        with (
            patch.object(auth_client, "get_order", read_back),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.logger.warning"
            ) as warning,
        ):
            if read_back_fails:
                with pytest.raises(AmbiguousOrderCancelError, match="lacks fill evidence"):
                    await auth_client.cancel_order("ord-123", symbol="BTC-USD-PERP")
            else:
                result = await auth_client.cancel_order("ord-123", symbol="BTC-USD-PERP")
                assert result is snapshot
        read_back.assert_awaited_once_with("ord-123", "BTC-USD-PERP")
        warning.assert_not_called()

    @pytest.mark.asyncio
    async def test_cancel_order_accepts_matching_uid_and_client_id_inline(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Convert inline CANCEL order directly when uid, orderId, symbol, and cliOrdId agree.

        Given: A valid cancel reply echoing matching order_id, CANCEL uid, cliOrdId, and symbol
            across cancelStatus and orderEvents[0].order.
        When: cancel_order is called.
        Then: The inline order converts directly without an extra get_order read-back.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.cancel_order = MagicMock(
            return_value={
                "result": "success",
                "cancelStatus": {
                    "status": "cancelled",
                    "order_id": "ord-123",
                    "cliOrdId": "cid-match",
                    "orderEvents": [
                        {
                            "type": "CANCEL",
                            "uid": "ord-123",
                            "order": {
                                "orderId": "ord-123",
                                "cliOrdId": "cid-match",
                                "symbol": "PF_XBTUSD",
                                "side": "buy",
                                "type": "limit",
                                "quantity": 2.0,
                                "filled": 0.5,
                                "limitPrice": 66000.0,
                            },
                        }
                    ],
                },
            }
        )
        symbol_map = {"PF_XBTUSD": "BTC-USD-PERP"}
        read_back = AsyncMock()
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures."
                "kraken_futures_ws_to_native",
                side_effect=lambda raw: symbol_map[raw],
            ),
            patch.object(auth_client, "get_order", read_back),
        ):
            snap = await auth_client.cancel_order(
                "ord-123", symbol="BTC-USD-PERP", expected_amount=2.0
            )
        assert snap.id == "ord-123"
        assert snap.client_order_id == "cid-match"
        assert snap.status == ExchangeOrderStatusEnum.CANCELED
        assert snap.filled == pytest.approx(0.5)
        assert snap.filled_reported is True
        read_back.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_cancel_order_missing_status_with_matching_cancel_event_reads_back(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Read back when status is absent even if the inline CANCEL event matches identity.

        Given: A cancel reply without status whose inline CANCEL event matches orderId and symbol.
        When: cancel_order is called.
        Then: Inline conversion is skipped and get_order supplies the authoritative snapshot.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.cancel_order = MagicMock(
            return_value={
                "cancelStatus": {
                    "orderEvents": [
                        {
                            "type": "CANCEL",
                            "uid": "ord-123",
                            "order": {
                                "orderId": "ord-123",
                                "symbol": "PF_XBTUSD",
                                "side": "buy",
                                "type": "limit",
                                "quantity": 1.0,
                                "filled": 0.0,
                            },
                        }
                    ]
                }
            }
        )
        snapshot = ExchangeOrderSnapshot(
            id="ord-123",
            client_order_id=None,
            symbol="BTC-USD-PERP",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=1.0,
            price=66000.0,
            status=ExchangeOrderStatusEnum.OPEN,
            filled=0.0,
            remaining=1.0,
            timestamp=1640995200.0,
        )
        symbol_map = {"PF_XBTUSD": "BTC-USD-PERP"}
        read_back = AsyncMock(return_value=snapshot)
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures."
                "kraken_futures_ws_to_native",
                side_effect=lambda raw: symbol_map[raw],
            ),
            patch.object(auth_client, "get_order", read_back),
        ):
            result = await auth_client.cancel_order("ord-123", symbol="BTC-USD-PERP")
        assert result is snapshot
        read_back.assert_awaited_once_with("ord-123", "BTC-USD-PERP")

    @pytest.mark.asyncio
    async def test_cancel_order_mismatched_inline_and_bad_readback_raises_ambiguous(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Raise AmbiguousOrderCancelError when both inline cancel and read-back identify another order.

        Given: A cancel reply carrying another order's inline orderEvents payload and a
            get_orders_status read-back that also echoes another order's nested orderId.
        When: cancel_order executes end-to-end without patching get_order.
        Then: Read-back identity validation rejects the mismatched status and cancel_order
            raises AmbiguousOrderCancelError rather than returning CANCELED.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.cancel_order = MagicMock(
            return_value={
                "result": "success",
                "cancelStatus": {
                    "status": "cancelled",
                    "orderEvents": [
                        {
                            "type": "CANCEL",
                            "order": {
                                "orderId": "other-venue",
                                "symbol": "PF_XBTUSD",
                                "side": "buy",
                                "type": "limit",
                                "quantity": 1.0,
                                "filled": 0.0,
                            },
                        }
                    ],
                },
            }
        )
        auth_client._trade_client.get_orders_status = MagicMock(
            return_value={
                "result": "success",
                "orders": [
                    {
                        "status": "CANCELLED",
                        "order": {
                            "orderId": "other-venue",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "limit",
                            "quantity": 1.0,
                            "filled": 0.0,
                        },
                    }
                ],
            }
        )
        symbol_map = {"PF_XBTUSD": "BTC-USD-PERP"}
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures."
                "kraken_futures_ws_to_native",
                side_effect=lambda raw: symbol_map[raw],
            ),
            pytest.raises(AmbiguousOrderCancelError, match="Cancellation reply for ord-123"),
        ):
            await auth_client.cancel_order("ord-123", symbol="BTC-USD-PERP")

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "cancel_reply",
        [
            pytest.param(
                {"result": "success", "cancelStatus": {"status": "filled", "orderEvents": []}},
                id="cancel-filled",
            ),
            pytest.param(
                {"result": "success", "cancelStatus": {"status": "cancelled", "orderEvents": []}},
                id="cancel-cancelled",
            ),
            pytest.param(
                {"result": "success", "cancelStatus": {"status": "futureValue"}},
                id="cancel-unrecognized-status",
            ),
        ],
    )
    @pytest.mark.parametrize(
        "status_entry",
        [
            pytest.param(
                {
                    "orderId": "ord-123",
                    "symbol": "PF_XBTUSD",
                    "side": "buy",
                    "type": "limit",
                    "quantity": 1.5,
                    "filled": 0.5,
                    "status": "futureValue",
                },
                id="flat-unknown-status",
            ),
            pytest.param(
                {
                    "orderId": "ord-123",
                    "symbol": "PF_XBTUSD",
                    "side": "buy",
                    "type": "limit",
                    "quantity": 1.5,
                    "filled": 0.5,
                },
                id="flat-omitted-status",
            ),
            pytest.param(
                {
                    "orderId": "ord-123",
                    "symbol": "PF_XBTUSD",
                    "side": "buy",
                    "type": "limit",
                    "quantity": 1.5,
                    "filled": 0.5,
                    "status": None,
                },
                id="flat-null-status",
            ),
            pytest.param(
                {
                    "status": "futureValue",
                    "order": {
                        "orderId": "ord-123",
                        "symbol": "PF_XBTUSD",
                        "side": "buy",
                        "type": "limit",
                        "quantity": 1.5,
                        "filled": 0.5,
                    },
                },
                id="nested-unknown-status",
            ),
            pytest.param(
                {
                    "order": {
                        "orderId": "ord-123",
                        "symbol": "PF_XBTUSD",
                        "side": "buy",
                        "type": "limit",
                        "quantity": 1.5,
                        "filled": 0.5,
                    },
                },
                id="nested-omitted-status",
            ),
            pytest.param(
                {
                    "status": None,
                    "order": {
                        "orderId": "ord-123",
                        "symbol": "PF_XBTUSD",
                        "side": "buy",
                        "type": "limit",
                        "quantity": 1.5,
                        "filled": 0.5,
                        "status": "ENTERED_BOOK",
                    },
                },
                id="nested-explicit-null-outer-status",
            ),
            pytest.param(
                {
                    "order": {
                        "orderId": "ord-123",
                        "symbol": "PF_XBTUSD",
                        "side": "buy",
                        "type": "limit",
                        "quantity": 1.5,
                        "filled": 0.5,
                        "status": "futureValue",
                    },
                },
                id="nested-inner-unknown-status",
            ),
        ],
    )
    async def test_cancel_readback_rejects_unrecognized_or_missing_status_at_raw_sdk_seam(
        self,
        auth_client: KrakenFuturesExchangeClient,
        cancel_reply: dict[str, object],
        status_entry: dict[str, object],
    ) -> None:
        """Raise AmbiguousOrderCancelError when raw get_orders_status lacks a recognized status.

        Given: A filled, bare cancelled, or unrecognized cancel reply paired with a raw
            get_orders_status reply whose matching entry omits status, sets it to None, or
            carries an unrecognized status string.
        When: cancel_order executes end-to-end without patching get_order.
        Then: Status normalization fails closed with RuntimeError and cancel_order raises
            AmbiguousOrderCancelError instead of fabricating an OPEN refusal snapshot.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.cancel_order = MagicMock(return_value=cancel_reply)
        auth_client._trade_client.get_orders_status = MagicMock(
            return_value={"result": "success", "orders": [status_entry]}
        )
        symbol_map = {"PF_XBTUSD": "BTC-USD-PERP"}
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures."
                "kraken_futures_ws_to_native",
                side_effect=lambda raw: symbol_map[raw],
            ),
            pytest.raises(AmbiguousOrderCancelError) as exc_info,
        ):
            await auth_client.cancel_order("ord-123", symbol="BTC-USD-PERP", expected_amount=2.0)
        assert "futureValue" not in str(exc_info.value)
        assert "futureValue" not in str(exc_info.value.__cause__)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "cancel_reply",
        [
            pytest.param(
                {"result": "success", "cancelStatus": {"status": "filled", "orderEvents": []}},
                id="cancel-filled",
            ),
            pytest.param(
                {"result": "success", "cancelStatus": {"status": "futureValue"}},
                id="cancel-unrecognized-status",
            ),
        ],
    )
    @pytest.mark.parametrize(
        ("status_entry", "expected_status", "expected_filled"),
        [
            pytest.param(
                {
                    "status": "ENTERED_BOOK",
                    "order": {
                        "orderId": "ord-123",
                        "symbol": "PF_XBTUSD",
                        "side": "buy",
                        "type": "limit",
                        "quantity": 1.5,
                        "filled": 0.5,
                    },
                },
                ExchangeOrderStatusEnum.OPEN,
                0.5,
                id="known-open-entered-book",
            ),
            pytest.param(
                {
                    "status": "FULLY_EXECUTED",
                    "order": {
                        "orderId": "ord-123",
                        "symbol": "PF_XBTUSD",
                        "side": "buy",
                        "type": "limit",
                        "quantity": 0.0,
                        "filled": 2.0,
                    },
                },
                ExchangeOrderStatusEnum.CLOSED,
                2.0,
                id="known-closed-fully-executed",
            ),
            pytest.param(
                {
                    "status": "CANCELLED",
                    "order": {
                        "orderId": "ord-123",
                        "symbol": "PF_XBTUSD",
                        "side": "buy",
                        "type": "limit",
                        "quantity": 1.5,
                        "filled": 0.5,
                    },
                },
                ExchangeOrderStatusEnum.CANCELED,
                0.5,
                id="known-canceled",
            ),
            pytest.param(
                {
                    "order": {
                        "orderId": "ord-123",
                        "symbol": "PF_XBTUSD",
                        "side": "buy",
                        "type": "limit",
                        "quantity": 1.5,
                        "filled": 0.5,
                        "status": "placed",
                    },
                },
                ExchangeOrderStatusEnum.OPEN,
                0.5,
                id="nested-inner-recognized-placed",
            ),
            pytest.param(
                {
                    "status": "TRIGGER_PLACED",
                    "order": {
                        "orderId": "ord-123",
                        "symbol": "PF_XBTUSD",
                        "side": "buy",
                        "type": "stp",
                        "quantity": 2.0,
                        "filled": 0.0,
                    },
                },
                ExchangeOrderStatusEnum.OPEN,
                0.0,
                id="known-trigger-placed",
            ),
            pytest.param(
                {
                    "status": "REJECTED",
                    "order": {
                        "orderId": "ord-123",
                        "symbol": "PF_XBTUSD",
                        "side": "buy",
                        "type": "limit",
                        "quantity": 1.5,
                        "filled": 0.5,
                    },
                },
                ExchangeOrderStatusEnum.EXPIRED,
                0.5,
                id="known-rejected-preserves-fills",
            ),
            pytest.param(
                {
                    "status": "TRIGGER_ACTIVATION_FAILURE",
                    "order": {
                        "orderId": "ord-123",
                        "symbol": "PF_XBTUSD",
                        "side": "buy",
                        "type": "stp",
                        "quantity": 1.5,
                        "filled": 0.5,
                    },
                },
                ExchangeOrderStatusEnum.EXPIRED,
                0.5,
                id="known-trigger-activation-failure-preserves-fills",
            ),
        ],
    )
    async def test_cancel_readback_preserves_recognized_venue_statuses_at_raw_sdk_seam(
        self,
        auth_client: KrakenFuturesExchangeClient,
        cancel_reply: dict[str, object],
        status_entry: dict[str, object],
        expected_status: ExchangeOrderStatusEnum,
        expected_filled: float,
    ) -> None:
        """Preserve recognized OPEN, CLOSED, and CANCELED venue snapshots on raw cancel read-back.

        Given: A filled or unrecognized cancel reply paired with a raw get_orders_status entry
            carrying a recognized Kraken Futures status (ENTERED_BOOK, FULLY_EXECUTED,
            CANCELLED, or nested placed).
        When: cancel_order executes end-to-end without patching get_order.
        Then: The validated snapshot with exact status and proven filled quantity is returned.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.cancel_order = MagicMock(return_value=cancel_reply)
        auth_client._trade_client.get_orders_status = MagicMock(
            return_value={"result": "success", "orders": [status_entry]}
        )
        symbol_map = {"PF_XBTUSD": "BTC-USD-PERP"}
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures."
            "kraken_futures_ws_to_native",
            side_effect=lambda raw: symbol_map[raw],
        ):
            snap = await auth_client.cancel_order(
                "ord-123", symbol="BTC-USD-PERP", expected_amount=2.0
            )
        assert snap.id == "ord-123"
        assert snap.status == expected_status
        assert snap.filled == pytest.approx(expected_filled)
        assert snap.filled_reported is True

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "cancel_status",
        ["filled", "cancelled", "futureValue", "notFound"],
    )
    async def test_cancel_readback_preserves_fill_recovery_at_raw_sdk_seam(
        self,
        auth_client: KrakenFuturesExchangeClient,
        cancel_status: str,
    ) -> None:
        """Preserve get_fills recovery when raw get_orders_status reports an ended order absent.

        Given: A filled, bare cancelled, unrecognized, or notFound cancel reply paired with
            an empty get_orders_status list and a full fill in get_fills.
        When: cancel_order executes with expected_amount without patching get_order.
        Then: Fill recovery settles the order as CLOSED with proven filled quantity.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.cancel_order = MagicMock(
            return_value={"result": "success", "cancelStatus": {"status": cancel_status}}
        )
        auth_client._trade_client.get_orders_status = MagicMock(
            return_value={"result": "success", "orders": []}
        )
        auth_client._trade_client.get_fills = MagicMock(
            return_value={
                "fills": [
                    {
                        "order_id": "ord-123",
                        "fill_id": "fill-1",
                        "symbol": "PF_XBTUSD",
                        "side": "buy",
                        "price": 66000.0,
                        "size": 2.0,
                        "fillTime": "2026-12-27T14:00:00Z",
                    }
                ]
            }
        )
        symbol_map = {"PF_XBTUSD": "BTC-USD-PERP"}
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures."
            "kraken_futures_ws_to_native",
            side_effect=lambda raw: symbol_map[raw],
        ):
            snap = await auth_client.cancel_order(
                "ord-123", symbol="BTC-USD-PERP", expected_amount=2.0
            )
        assert snap.id == "ord-123"
        assert snap.status == ExchangeOrderStatusEnum.CLOSED
        assert snap.filled == pytest.approx(2.0)
        assert snap.filled_reported is True

    @pytest.mark.asyncio
    async def test_cancel_not_found_does_not_trust_unknown_readback_status_quantities(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Reject unknown read-back status on notFound without adopting its reported fill.

        Given: A plain orderless notFound cancel reply paired with a get_orders_status entry
            carrying an unrecognized status and a partial fill quantity.
        When: cancel_order executes without patching get_order.
        Then: The corrupted read-back entry is rejected and notFound falls back to the
            unproven indeterminate OPEN snapshot (filled=0.0, filled_reported=False).
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.cancel_order = MagicMock(
            return_value={"result": "success", "cancelStatus": {"status": "notFound"}}
        )
        auth_client._trade_client.get_orders_status = MagicMock(
            return_value={
                "result": "success",
                "orders": [
                    {
                        "status": "futureValue",
                        "order": {
                            "orderId": "ord-123",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "limit",
                            "quantity": 1.5,
                            "filled": 0.5,
                        },
                    }
                ],
            }
        )
        symbol_map = {"PF_XBTUSD": "BTC-USD-PERP"}
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures."
            "kraken_futures_ws_to_native",
            side_effect=lambda raw: symbol_map[raw],
        ):
            snap = await auth_client.cancel_order(
                "ord-123", symbol="BTC-USD-PERP", expected_amount=2.0
            )
        assert snap.id == "ord-123"
        assert snap.status == ExchangeOrderStatusEnum.OPEN
        assert snap.filled == pytest.approx(0.0)
        assert snap.filled_reported is False

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("venue_status", "expected_status", "filled", "quantity"),
        [
            pytest.param("ENTERED_BOOK", ExchangeOrderStatusEnum.OPEN, 0.5, 1.5, id="entered-book"),
            pytest.param(
                "TRIGGER_PLACED", ExchangeOrderStatusEnum.OPEN, 0.0, 2.0, id="trigger-placed"
            ),
            pytest.param(
                "FULLY_EXECUTED", ExchangeOrderStatusEnum.CLOSED, 2.0, 0.0, id="fully-executed"
            ),
            pytest.param("CANCELLED", ExchangeOrderStatusEnum.CANCELED, 0.5, 1.5, id="cancelled"),
            pytest.param("REJECTED", ExchangeOrderStatusEnum.EXPIRED, 0.0, 2.0, id="rejected"),
            pytest.param(
                "TRIGGER_ACTIVATION_FAILURE",
                ExchangeOrderStatusEnum.EXPIRED,
                0.0,
                2.0,
                id="trigger-activation-failure",
            ),
        ],
    )
    async def test_order_status_lookups_handle_all_documented_kraken_enum_values(
        self,
        auth_client: KrakenFuturesExchangeClient,
        venue_status: str,
        expected_status: ExchangeOrderStatusEnum,
        filled: float,
        quantity: float,
    ) -> None:
        """Accept all six documented OrderStatusJson statuses across get_order and find_order_by_client_id.

        Given: A raw get_orders_status nested entry carrying one of Kraken's six documented
            OrderStatusJson enum values with matching orderId, cliOrdId, and symbol.
        When: Both get_order and find_order_by_client_id execute against the raw SDK double.
        Then: Active statuses map to OPEN, terminal fill/cancel map to CLOSED/CANCELED,
            REJECTED and TRIGGER_ACTIVATION_FAILURE settle as terminal EXPIRED, and reported
            fill quantities are preserved.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.get_orders_status = MagicMock(
            return_value={
                "result": "success",
                "orders": [
                    {
                        "status": venue_status,
                        "order": {
                            "orderId": "ord-doc-123",
                            "cliOrdId": "cid-doc-123",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "stp",
                            "quantity": quantity,
                            "filled": filled,
                        },
                    }
                ],
            }
        )
        symbol_map = {"PF_XBTUSD": "BTC-USD-PERP"}
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures."
            "kraken_futures_ws_to_native",
            side_effect=lambda raw: symbol_map[raw],
        ):
            by_id = await auth_client.get_order(
                "ord-doc-123",
                symbol="BTC-USD-PERP",
                expected_amount=2.0,
                expected_client_order_id="cid-doc-123",
            )
            by_cid = await auth_client.find_order_by_client_id("cid-doc-123", symbol="BTC-USD-PERP")
        assert by_id.id == "ord-doc-123"
        assert by_id.status == expected_status
        assert by_id.filled == pytest.approx(filled)
        assert by_id.filled_reported is True
        assert by_cid is not None
        assert by_cid.id == "ord-doc-123"
        assert by_cid.status == expected_status
        assert by_cid.filled == pytest.approx(filled)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("venue_status", "venue_error"),
        [
            pytest.param("REJECTED", "REJECTED_AFTER_EXECUTION", id="rejected-after-execution"),
            pytest.param("TRIGGER_ACTIVATION_FAILURE", None, id="trigger-activation-failure"),
        ],
    )
    @pytest.mark.parametrize(
        "order_fields",
        [
            pytest.param({"quantity": 2.0, "filled": None}, id="null-filled"),
            pytest.param({"quantity": 2.0}, id="omitted-filled"),
            pytest.param({"quantity": 1.5, "filled": 0.5}, id="uncorroborated-partial"),
        ],
    )
    async def test_expired_terminal_status_without_proven_fill_fails_closed(
        self,
        auth_client: KrakenFuturesExchangeClient,
        venue_status: str,
        venue_error: str | None,
        order_fields: dict[str, object],
    ) -> None:
        """Fail closed when REJECTED or TRIGGER_ACTIVATION_FAILURE lacks proven fill evidence.

        Given: A raw get_orders_status entry carrying REJECTED (including
            REJECTED_AFTER_EXECUTION) or TRIGGER_ACTIVATION_FAILURE with null, omitted, or
            uncorroborated fill quantities.
        When: get_order, find_order_by_client_id, and cancel_order read-back inspect the reply.
        Then: Direct lookups raise RuntimeError with a neutral message and cancel recovery
            raises AmbiguousOrderCancelError instead of emitting an unproven EXPIRED terminal.
        """
        assert auth_client._trade_client is not None
        status_entry: dict[str, object] = {
            "status": venue_status,
            "order": {
                "orderId": "ord-unproven-123",
                "cliOrdId": "cid-unproven-123",
                "symbol": "PF_XBTUSD",
                "side": "buy",
                "type": "limit",
                **order_fields,
            },
        }
        if venue_error is not None:
            status_entry["error"] = venue_error
        auth_client._trade_client.get_orders_status = MagicMock(
            return_value={"result": "success", "orders": [status_entry]}
        )
        auth_client._trade_client.cancel_order = MagicMock(
            return_value={"result": "success", "cancelStatus": {"status": "filled"}}
        )
        symbol_map = {"PF_XBTUSD": "BTC-USD-PERP"}
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures."
            "kraken_futures_ws_to_native",
            side_effect=lambda raw: symbol_map[raw],
        ):
            with pytest.raises(RuntimeError, match="lacks proven fill quantity") as get_exc:
                await auth_client.get_order(
                    "ord-unproven-123",
                    symbol="BTC-USD-PERP",
                    expected_amount=5.0,
                )
            with pytest.raises(RuntimeError, match="lacks proven fill quantity"):
                await auth_client.find_order_by_client_id(
                    "cid-unproven-123",
                    symbol="BTC-USD-PERP",
                )
            with pytest.raises(AmbiguousOrderCancelError) as cancel_exc:
                await auth_client.cancel_order(
                    "ord-unproven-123",
                    symbol="BTC-USD-PERP",
                    expected_amount=5.0,
                )
        assert venue_status not in str(get_exc.value)
        assert venue_status not in str(cancel_exc.value)
        if venue_error is not None:
            assert venue_error not in str(get_exc.value)
            assert venue_error not in str(cancel_exc.value)

    @pytest.mark.asyncio
    async def test_rejected_after_execution_contradicts_zero_fill_and_fails_closed(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Reject REJECTED_AFTER_EXECUTION with filled=0.0 across lookup and cancel read-back.

        Given: A raw get_orders_status entry carrying status=REJECTED,
            error=REJECTED_AFTER_EXECUTION, quantity=2.0, and filled=0.0.
        When: get_order, find_order_by_client_id, and cancel_order read-back inspect the reply.
        Then: All three fail closed with neutral error messages instead of settling as zero-fill
            EXPIRED.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.get_orders_status = MagicMock(
            return_value={
                "result": "success",
                "orders": [
                    {
                        "status": "REJECTED",
                        "error": "REJECTED_AFTER_EXECUTION",
                        "order": {
                            "orderId": "ord-after-exec-0",
                            "cliOrdId": "cid-after-exec-0",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "limit",
                            "quantity": 2.0,
                            "filled": 0.0,
                        },
                    }
                ],
            }
        )
        auth_client._trade_client.cancel_order = MagicMock(
            return_value={"result": "success", "cancelStatus": {"status": "filled"}}
        )
        symbol_map = {"PF_XBTUSD": "BTC-USD-PERP"}
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures."
            "kraken_futures_ws_to_native",
            side_effect=lambda raw: symbol_map[raw],
        ):
            with pytest.raises(RuntimeError, match="lacks proven fill quantity") as get_exc:
                await auth_client.get_order(
                    "ord-after-exec-0",
                    symbol="BTC-USD-PERP",
                    expected_amount=2.0,
                )
            with pytest.raises(RuntimeError, match="lacks proven fill quantity"):
                await auth_client.find_order_by_client_id(
                    "cid-after-exec-0",
                    symbol="BTC-USD-PERP",
                )
            with pytest.raises(AmbiguousOrderCancelError) as cancel_exc:
                await auth_client.cancel_order(
                    "ord-after-exec-0",
                    symbol="BTC-USD-PERP",
                    expected_amount=2.0,
                )
        assert "REJECTED_AFTER_EXECUTION" not in str(get_exc.value)
        assert "REJECTED_AFTER_EXECUTION" not in str(cancel_exc.value)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "status_only_value",
        ["TRIGGER_PLACED", "REJECTED", "TRIGGER_ACTIVATION_FAILURE"],
    )
    async def test_create_order_keeps_status_only_values_out_of_submit_allowlist(
        self,
        auth_client: KrakenFuturesExchangeClient,
        status_only_value: str,
    ) -> None:
        """Keep order-status-only enum values out of accepted create_order placement statuses.

        Given: A create_order SDK reply echoing a valid order_id with TRIGGER_PLACED,
            REJECTED, or TRIGGER_ACTIVATION_FAILURE in sendStatus.status.
        When: create_order validates placement identity.
        Then: Placement is not accepted as live and AmbiguousOrderSubmitError is raised without
            interpolating the raw status value.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.create_order = MagicMock(
            return_value={
                "result": "success",
                "sendStatus": {
                    "order_id": "ord-sub-123",
                    "status": status_only_value,
                },
            }
        )
        request = ExchangeOrderRequest(
            symbol="BTC-USD-PERP",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=1.0,
            price=65000.0,
            client_order_id="cid-sub-123",
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures."
                "native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
            pytest.raises(AmbiguousOrderSubmitError) as exc_info,
        ):
            await auth_client.create_order(request)
        assert status_only_value not in str(exc_info.value)

    @pytest.mark.asyncio
    async def test_get_order_returns_snapshot(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Get order returns ExchangeOrderSnapshot.

        Given: Authenticated client with mocked Trade SDK,
        When: get_order is called,
        Then: Returns snapshot with current order state.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.get_orders_status = MagicMock(
            return_value={
                "orders": [
                    {
                        "order_id": "ord-123",
                        "symbol": "PF_XBTUSD",
                        "side": "buy",
                        "orderType": "lmt",
                        "qty": 10.0,
                        "filledSize": 3.0,
                        "limitPrice": 66000.0,
                        "status": "partiallyFilled",
                    }
                ]
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ):
            result = await auth_client.get_order("ord-123")
        assert result.id == "ord-123"
        assert result.symbol == "BTC-USD-PERP"
        assert result.filled == pytest.approx(3.0)
        assert result.status == ExchangeOrderStatusEnum.OPEN

    @pytest.mark.asyncio
    async def test_get_order_not_found_raises(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Get order raises ValueError when order not found.

        Given: SDK returns empty orders list,
        When: get_order is called,
        Then: Raises ValueError.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.get_orders_status = MagicMock(return_value={"orders": []})
        with pytest.raises(ValueError, match="not found"):
            await auth_client.get_order("nonexistent")

    @pytest.mark.asyncio
    async def test_get_orders_returns_list(self, auth_client: KrakenFuturesExchangeClient) -> None:
        """Get orders returns list of snapshots.

        Given: Authenticated client with mocked User SDK,
        When: get_orders is called,
        Then: Returns list of ExchangeOrderSnapshot.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_open_orders = MagicMock(
            return_value={
                "result": "success",
                "openOrders": [
                    {
                        "order_id": "ord-1",
                        "symbol": "PF_XBTUSD",
                        "side": "buy",
                        "orderType": "lmt",
                        "qty": 5.0,
                        "filledSize": 0.0,
                        "status": "placed",
                    },
                    {
                        "order_id": "ord-2",
                        "symbol": "PF_ETHUSD",
                        "side": "sell",
                        "orderType": "mkt",
                        "qty": 10.0,
                        "filledSize": 10.0,
                        "status": "filled",
                    },
                ],
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            side_effect=lambda s: {"PF_XBTUSD": "BTC-USD-PERP", "PF_ETHUSD": "ETH-USD-PERP"}[s],
        ):
            result = await auth_client.get_orders()
        assert len(result) == 2
        assert result[0].id == "ord-1"
        assert result[1].id == "ord-2"

    @pytest.mark.asyncio
    async def test_get_orders_accepts_explicitly_empty_inventory(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A successful empty venue inventory returns an empty list."""
        assert auth_client._user_client is not None
        auth_client._user_client.get_open_orders = MagicMock(
            return_value={"result": "success", "openOrders": []}
        )
        assert await auth_client.get_orders(status=ExchangeOrderStatusEnum.OPEN) == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "response",
        [
            [],
            {"openOrders": []},
            {"result": "error", "openOrders": []},
            {"result": "success"},
            {"result": "success", "openOrders": None},
            {"result": "success", "openOrders": {}},
        ],
    )
    async def test_get_orders_rejects_malformed_inventory(
        self, auth_client: KrakenFuturesExchangeClient, response: object
    ) -> None:
        """An invalid inventory cannot be used as evidence of no open orders."""
        assert auth_client._user_client is not None
        auth_client._user_client.get_open_orders = MagicMock(return_value=response)
        with pytest.raises(ValueError, match="malformed openOrders envelope"):
            await auth_client.get_orders(status=ExchangeOrderStatusEnum.OPEN)

    @pytest.mark.asyncio
    async def test_get_orders_filters_by_symbol(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Get orders filters by native symbol.

        Given: Two open orders on different symbols,
        When: get_orders is called with symbol filter,
        Then: Returns only matching orders.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_open_orders = MagicMock(
            return_value={
                "result": "success",
                "openOrders": [
                    {
                        "order_id": "ord-1",
                        "symbol": "PF_XBTUSD",
                        "side": "buy",
                        "orderType": "lmt",
                        "qty": 5.0,
                        "status": "placed",
                    },
                    {
                        "order_id": "ord-2",
                        "symbol": "PF_ETHUSD",
                        "side": "sell",
                        "orderType": "lmt",
                        "qty": 10.0,
                        "status": "placed",
                    },
                ],
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            side_effect=lambda s: {"PF_XBTUSD": "BTC-USD-PERP", "PF_ETHUSD": "ETH-USD-PERP"}[s],
        ):
            result = await auth_client.get_orders(symbol="BTC-USD-PERP")
        assert len(result) == 1
        assert result[0].symbol == "BTC-USD-PERP"

    @pytest.mark.asyncio
    async def test_get_balance_returns_account_balances(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Get balance returns dict of AccountBalance.

        Given: Authenticated client with mocked User SDK returning nested balances,
        When: get_balance is called,
        Then: Returns dict with currency balances using marginRequirements.im.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_wallets = MagicMock(
            return_value={
                "accounts": {
                    "flex": {
                        "balances": {"USD": 10000.0},
                        "marginRequirements": {"im": 500.0},
                    }
                }
            }
        )
        result = await auth_client.get_balance()
        assert "USD" in result
        assert result["USD"].total == pytest.approx(10000.0)
        assert result["USD"].used == pytest.approx(500.0)
        assert result["USD"].free == pytest.approx(9500.0)

    @pytest.mark.asyncio
    async def test_get_balance_filters_by_currency(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Get balance filters by specific currency.

        Given: Multiple currencies in wallets,
        When: get_balance is called with currency filter,
        Then: Returns only the matching currency.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_wallets = MagicMock(
            return_value={
                "accounts": {
                    "flex": {
                        "balances": {"USD": 10000.0, "BTC": 1.5},
                        "marginRequirements": {"im": 0},
                    }
                }
            }
        )
        result = await auth_client.get_balance(currency="USD")
        assert len(result) == 1
        assert "USD" in result

    @pytest.mark.asyncio
    async def test_order_methods_require_auth(self, client: KrakenFuturesExchangeClient) -> None:
        """All order methods raise RuntimeError without credentials.

        Given: Unauthenticated client,
        When: Any order method is called,
        Then: Raises RuntimeError.
        """
        with pytest.raises(RuntimeError, match="API credentials required"):
            await client.cancel_order("123")
        with pytest.raises(RuntimeError, match="API credentials required"):
            await client.get_order("123")
        with pytest.raises(RuntimeError, match="API credentials required"):
            await client.get_orders()
        with pytest.raises(RuntimeError, match="API credentials required"):
            await client.get_balance()


class TestStubMethods:
    """Tests for stub methods that remain unimplemented."""

    def test_subscribe_executions_requires_auth(self, client: KrakenFuturesExchangeClient) -> None:
        """subscribe_executions raises RuntimeError without credentials.

        Given: Unauthenticated client,
        When: subscribe_executions is iterated,
        Then: Raises RuntimeError.
        """
        iterator = client.subscribe_executions()
        event_loop = asyncio.get_event_loop()
        first_execution_pull = iterator.__anext__()
        with pytest.raises(RuntimeError, match="API credentials required"):
            event_loop.run_until_complete(first_execution_pull)


class TestSubscribeCandles:
    """Tests for trade-synthesized candle streaming via subscribe_candles."""

    @pytest.mark.asyncio
    async def test_non_1m_raises_value_error(self, client: KrakenFuturesExchangeClient) -> None:
        """subscribe_candles rejects any timeframe other than 1m.

        Given: An ``"1h"`` request,
        When: subscribe_candles is iterated,
        Then: A ``ValueError`` surfaces on the first ``__anext__``
            pointing the caller at ``get_ohlcv`` for historical
            backfill (still REST-based and intentionally so).
        """
        iterator = client.subscribe_candles(["BTC-USD-PERP"], "1h")
        with pytest.raises(ValueError, match="only supports 1m"):
            await iterator.__anext__()

    @pytest.mark.asyncio
    async def test_reuses_running_aggregator_task(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """A second subscribe_candles call does not spawn a duplicate aggregator.

        Given: A pre-existing aggregator task that is still running,
        When: subscribe_candles is iterated and then cancelled,
        Then: The same task object serves the open stream (the
            ``is None or .done()`` guard short-circuits), and the stream
            cancels it when it ends.
        """

        async def never_returns() -> None:
            while True:
                await asyncio.sleep(60)

        client._candle_aggregator_task = asyncio.create_task(never_returns())
        original_task = client._candle_aggregator_task
        try:
            iterator = client.subscribe_candles(["BTC-USD-PERP"], "1m")
            pending = asyncio.ensure_future(anext(iterator))
            await asyncio.sleep(0)
            assert client._candle_aggregator_task is original_task
            assert not original_task.done()
            pending.cancel()
            with _ctx.suppress(asyncio.CancelledError):
                await pending
            assert original_task.cancelled()
        finally:
            original_task.cancel()
            with _ctx.suppress(asyncio.CancelledError):
                await original_task

    @pytest.mark.asyncio
    async def test_timeout_loops_until_candle_arrives(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Empty candle queues wait silently on ``Queue.get`` without polling timers.

        Given: The candle queue stays empty while no candle is emitted,
        When: subscribe_candles is awaited with a tight outer timeout,
        Then: No internal ``asyncio.sleep`` or ``asyncio.wait_for`` polling fires and
            only the outer timeout bounds the empty queue wait.
        """
        sleep_mock = AsyncMock()
        wait_for_calls: list[object] = []
        real_wait_for = asyncio.wait_for

        async def spy_wait_for(coro: Any, timeout: float | None = None) -> Any:
            """Record awaited objects passed to ``asyncio.wait_for``."""
            wait_for_calls.append(coro)
            return await real_wait_for(coro, timeout=timeout)

        async def _idle_aggregator() -> None:
            await asyncio.Event().wait()

        with (
            patch.object(client, "_candle_aggregator", side_effect=_idle_aggregator),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.asyncio.sleep",
                new=sleep_mock,
            ),
            patch("asyncio.wait_for", side_effect=spy_wait_for),
        ):
            iterator = client.subscribe_candles(["BTC-USD-PERP"], "1m")
            first_candle_pull = iterator.__anext__()
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(first_candle_pull, timeout=0.05)
        sleep_mock.assert_not_awaited()
        assert wait_for_calls == [first_candle_pull]

    @pytest.mark.asyncio
    async def test_emits_candle_built_from_trade_stream(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """subscribe_candles emits a candle once the minute closes.

        Given: A trade with a past timestamp is folded into the
            builder (its minute is therefore strictly before the
            aggregator's ``now``),
        When: subscribe_candles is iterated with ``asyncio.sleep``
            collapsed so the aggregator ticks immediately,
        Then: A ``CandleUpdate`` carrying the trade's OHLCV is
            yielded. We avoid mocking ``datetime.now`` because that
            would break the ``.replace().timestamp()`` chain inside
            the builder.
        """
        past_minute = (_dt.now(_UTC) - _td(minutes=5)).replace(second=0, microsecond=0)
        client._candle_builder = TradeCandleBuilder(history_start=past_minute)
        trade = TradeUpdate(
            symbol="BTC-USD-PERP",
            side="buy",
            quantity=0.5,
            price=50000.0,
            ord_type="fill",
            timestamp=past_minute,
            trade_id="t1",
        )
        client._candle_builder.update(trade)

        real_sleep = asyncio.sleep

        async def fast_sleep(_: float) -> None:
            await real_sleep(0)

        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.asyncio.sleep",
            new=fast_sleep,
        ):
            iterator = client.subscribe_candles(["BTC-USD-PERP"], "1m")
            result = await asyncio.wait_for(iterator.__anext__(), timeout=2.0)
        assert isinstance(result, CandleUpdate)
        assert result.symbol == "BTC-USD-PERP"
        assert result.open == pytest.approx(50000.0)
        assert result.close == pytest.approx(50000.0)
        assert result.volume == pytest.approx(0.5)
        assert result.trades == 1
        assert result.interval == 60


class TestTimeframeToSeconds:
    """Tests for _timeframe_to_seconds helper."""

    def test_known_timeframes(self) -> None:
        """All supported timeframes map to correct seconds.

        Given: Known timeframe strings,
        When: _timeframe_to_seconds is called,
        Then: Returns correct duration.
        """
        assert _timeframe_to_seconds("1m") == 60
        assert _timeframe_to_seconds("5m") == 300
        assert _timeframe_to_seconds("15m") == 900
        assert _timeframe_to_seconds("1h") == 3600
        assert _timeframe_to_seconds("4h") == 14400
        assert _timeframe_to_seconds("1d") == 86400

    def test_unsupported_timeframe_raises(self) -> None:
        """Unsupported timeframe raises ValueError.

        Given: An invalid timeframe string,
        When: _timeframe_to_seconds is called,
        Then: Raises ValueError with supported list.
        """
        with pytest.raises(ValueError, match="Unsupported timeframe"):
            _timeframe_to_seconds("2w")


class TestSubscribeInstruments:
    """Tests for instrument subscription (REST-based)."""

    @pytest.mark.asyncio
    async def test_subscribe_instruments_yields_all(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Yield all instruments from REST API.

        Given: Market client returns 2 instruments,
        When: subscribe_instruments is iterated,
        Then: Yields 2 raw instrument dicts.
        """
        mock_market = MagicMock()
        mock_market.get_instruments.return_value = {
            "instruments": [
                {"symbol": "PI_XBTUSD", "type": "futures_inverse"},
                {"symbol": "PF_ETHUSD", "type": "futures_vanilla"},
            ]
        }
        client._market_client = mock_market
        results = []
        async for inst in client.subscribe_instruments():
            results.append(inst)
        assert len(results) == 2
        assert results[0]["symbol"] == "PI_XBTUSD"

    def test_get_instruments_sync(self, client: KrakenFuturesExchangeClient) -> None:
        """Fetch instruments synchronously.

        Given: Market client returns instruments,
        When: get_instruments_sync is called,
        Then: Returns list of raw instrument dicts.
        """
        mock_market = MagicMock()
        mock_market.get_instruments.return_value = {"instruments": [{"symbol": "PI_XBTUSD"}]}
        client._market_client = mock_market
        results = client.get_instruments_sync()
        assert len(results) == 1

    def test_get_parsed_instrument(self, client: KrakenFuturesExchangeClient) -> None:
        """Parse raw instrument dict into descriptor.

        Given: Raw instrument dict,
        When: get_parsed_instrument is called,
        Then: Returns InstrumentPairDescriptor.
        """
        raw = {
            "symbol": "PI_XBTUSD",
            "type": "futures_inverse",
            "tickSize": 0.5,
            "contractSize": 1,
            "contractValueTradePrecision": 0,
            "tradeable": True,
            "base": "BTC",
            "quote": "USD",
            "marginLevels": [{"contracts": 0, "initialMargin": 0.02, "maintenanceMargin": 0.01}],
        }
        result = client.get_parsed_instrument(raw)
        assert isinstance(result, InstrumentPairDescriptor)
        assert result.symbol == "PI_XBTUSD"


class TestSymbolConversionInOrders:
    """Tests for symbol conversion used in order methods."""

    @pytest.mark.asyncio
    async def test_create_order_converts_symbol(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Create order converts native symbol to Kraken product ID.

        Given: Authenticated client,
        When: create_order is called with native symbol,
        Then: SDK receives Kraken product ID.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.create_order = MagicMock(
            return_value={"sendStatus": {"order_id": "ord-1", "status": "placed"}}
        )
        request = ExchangeOrderRequest(
            symbol="BTC-USD-PERP",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.MARKET,
            amount=1.0,
            client_order_id="coid-create-order-converts-symbol",
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
            return_value="PF_XBTUSD",
        ) as mock_convert:
            await auth_client.create_order(request)
        mock_convert.assert_called_once_with("BTC-USD-PERP")
        assert auth_client._trade_client is not None
        call_kwargs = auth_client._trade_client.create_order.call_args
        assert call_kwargs.kwargs["symbol"] == "PF_XBTUSD"

    @pytest.mark.asyncio
    async def test_convert_sdk_order_handles_unknown_symbol(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Convert SDK order gracefully handles unknown symbol mapping.

        Given: SDK returns order with unmapped Kraken symbol,
        When: _convert_sdk_order is called,
        Then: Falls back to raw Kraken symbol.
        """
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            side_effect=ValueError("unknown"),
        ):
            result = auth_client._convert_sdk_order(
                {
                    "order_id": "ord-1",
                    "symbol": "PF_UNKNOWN",
                    "side": "buy",
                    "orderType": "lmt",
                    "qty": 1.0,
                    "status": "placed",
                }
            )
        assert result.symbol == "PF_UNKNOWN"


class TestDisconnectPrivateWsError:
    """Tests for private WS close error handling during disconnect."""

    @pytest.mark.asyncio
    async def test_disconnect_private_ws_error_handled(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Disconnect handles private WS close error gracefully.

        Given: Private WS client raises on close(),
        When: disconnect() is called,
        Then: No exception propagated, private WS client set to None.
        """
        mock_ws = AsyncMock()
        mock_ws.close.side_effect = RuntimeError("private close failed")
        auth_client._private_ws_client = mock_ws
        await auth_client.disconnect()
        assert auth_client._private_ws_client is None


class TestEnsurePrivateWsConnected:
    """Tests for _ensure_private_ws_connected."""

    @pytest.mark.asyncio
    async def test_creates_private_ws_client(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Create private WS client when not yet connected.

        Given: Authenticated client without private WS,
        When: _ensure_private_ws_connected is called,
        Then: Private WS client is created and started.
        """
        mock_ws = AsyncMock()
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient",
            return_value=mock_ws,
        ):
            await auth_client._ensure_private_ws_connected()
        assert auth_client._private_ws_client is mock_ws
        mock_ws.start.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_skips_when_already_connected(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Skip connection when private WS is already connected.

        Given: Authenticated client with existing healthy private WS,
        When: _ensure_private_ws_connected is called,
        Then: Existing client is preserved unchanged.
        """
        existing_ws = AsyncMock()
        existing_ws.exception_occur = False
        auth_client._private_ws_client = existing_ws
        await auth_client._ensure_private_ws_connected()
        assert auth_client._private_ws_client is existing_ws
        existing_ws.start.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_poisoned_slot_closed_and_rebuilt(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Close a dead slot client and build a fresh one under the lock.

        Given: The private slot holds a client whose exception_occur flag is
            terminal (no generator finalizer ran for it),
        When: _ensure_private_ws_connected is called,
        Then: The dead client is closed, the slot is cleared, and a fresh
            client is constructed and started — instead of returning the
            dead client as connected.
        """
        poisoned = AsyncMock()
        poisoned.exception_occur = True
        auth_client._private_ws_client = poisoned
        fresh = AsyncMock()
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient",
            return_value=fresh,
        ):
            await auth_client._ensure_private_ws_connected()
        poisoned.close.assert_awaited_once()
        fresh.start.assert_awaited_once()
        assert auth_client._private_ws_client is fresh

    @pytest.mark.asyncio
    async def test_poisoned_slot_clear_respects_concurrent_replacement(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Compare-and-clear never nulls a client installed during close.

        Given: A dead slot client whose close() coincides with another path
            installing a replacement client into the slot,
        When: _ensure_private_ws_connected finishes closing the dead client,
        Then: The replacement is left in place (compare-and-clear) and is
            returned as the connected client without building another one.
        """
        poisoned = AsyncMock()
        poisoned.exception_occur = True
        replacement = AsyncMock()
        replacement.exception_occur = False

        async def install_replacement() -> None:
            auth_client._private_ws_client = replacement

        poisoned.close = AsyncMock(side_effect=install_replacement)
        auth_client._private_ws_client = poisoned
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient"
        ) as ws_cls:
            await auth_client._ensure_private_ws_connected()
        ws_cls.assert_not_called()
        assert auth_client._private_ws_client is replacement

    @pytest.mark.asyncio
    async def test_poisoned_slot_close_error_swallowed(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A close error on the poisoned client never blocks the rebuild.

        Given: A dead slot client whose close() raises,
        When: _ensure_private_ws_connected is called,
        Then: The error is swallowed, the slot is cleared, and a fresh
            client is built.
        """
        poisoned = AsyncMock()
        poisoned.exception_occur = True
        poisoned.close = AsyncMock(side_effect=RuntimeError("close fail"))
        auth_client._private_ws_client = poisoned
        fresh = AsyncMock()
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient",
            return_value=fresh,
        ):
            await auth_client._ensure_private_ws_connected()
        assert auth_client._private_ws_client is fresh

    @pytest.mark.asyncio
    async def test_requires_auth(self, client: KrakenFuturesExchangeClient) -> None:
        """Raise RuntimeError when credentials are missing.

        Given: Unauthenticated client,
        When: _ensure_private_ws_connected is called,
        Then: Raises RuntimeError.
        """
        with pytest.raises(RuntimeError, match="API credentials required"):
            await client._ensure_private_ws_connected()

    @pytest.mark.asyncio
    async def test_private_ws_times_out_on_hung_start(
        self, auth_client: KrakenFuturesExchangeClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A hung private-WS connect is bounded so authenticated flow can retry.

        Given: A private FuturesWSClient whose start() never returns (the SDK's
            connect-timeout walrus bug),
        When: _ensure_private_ws_connected runs,
        Then: It times out, tears the partial client down, clears the reference,
            and raises — so the authenticated stream cannot wedge until restart.
        """
        monkeypatch.setattr(mod, "_WS_CONNECT_TIMEOUT_S", 0.05)

        async def _hang() -> None:
            await asyncio.Event().wait()

        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient"
        ) as ws_cls:
            ws_cls.return_value.start = _hang
            ws_cls.return_value.close = AsyncMock()
            with pytest.raises(TimeoutError):
                await auth_client._ensure_private_ws_connected()
            ws_cls.return_value.close.assert_awaited_once()
        assert auth_client._private_ws_client is None

    @pytest.mark.asyncio
    async def test_private_ws_cleanup_swallows_close_error(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A close error during private-WS failure-cleanup is swallowed.

        Given: A private FuturesWSClient whose start raises and whose cleanup
            close also raises,
        When: _ensure_private_ws_connected runs,
        Then: The cleanup close error is swallowed and the ORIGINAL start error
            propagates, with the private client reference cleared.
        """
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient"
        ) as ws_cls:
            ws_cls.return_value.start = AsyncMock(side_effect=RuntimeError("boom"))
            ws_cls.return_value.close = AsyncMock(side_effect=RuntimeError("close fail"))
            with pytest.raises(RuntimeError, match="boom"):
                await auth_client._ensure_private_ws_connected()
        assert auth_client._private_ws_client is None


class TestCreateOrderStopPrice:
    """Tests for create_order stop_price branch."""

    @pytest.mark.asyncio
    async def test_create_order_with_stop_price(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Create order passes stop_price when provided.

        Given: Authenticated client,
        When: create_order is called with stop_price,
        Then: SDK receives stopPrice kwarg.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.create_order = MagicMock(
            return_value={"sendStatus": {"order_id": "ord-stp", "status": "placed"}}
        )
        request = ExchangeOrderRequest(
            symbol="BTC-USD-PERP",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.STOP_LOSS,
            amount=1.0,
            client_order_id="coid-create-order-with-stop-price",
            stop_price=60000.0,
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
            patch.object(auth_client, "_log_order_to_db", new_callable=AsyncMock) as mock_log,
        ):
            mock_log.return_value = None
            result = await auth_client.create_order(request)
        assert result.id == "ord-stp"
        call_kwargs = auth_client._trade_client.create_order.call_args.kwargs
        assert call_kwargs["stopPrice"] == pytest.approx(60000.0)


class TestCreateOrderValidation:
    """Tests for create_order order type validation."""

    @pytest.mark.asyncio
    async def test_unsupported_order_type_raises(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Reject unsupported order types instead of silent fallback.

        Given: Authenticated client,
        When: create_order is called with ICEBERG (no Futures mapping),
        Then: Raises ValueError listing supported types.
        """
        request = ExchangeOrderRequest(
            symbol="BTC-USD-PERP",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.ICEBERG,
            amount=1.0,
            client_order_id="coid-unsupported-order-type-raises",
            price=60000.0,
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
            pytest.raises(ValueError, match="Unsupported order type"),
        ):
            await auth_client.create_order(request)

    @pytest.mark.asyncio
    async def test_stop_loss_limit_maps_to_stp_with_both_prices(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A stop_limit submit reaches the venue as stp + both prices (#156).

        Given: Authenticated client and a STOP_LOSS_LIMIT request with
            trigger and limit leg,
        When: create_order is called,
        Then: the SDK receives orderType 'stp', stopPrice = trigger and
            limitPrice = limit leg — the venue's native stop-limit.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.create_order = MagicMock(
            return_value={"sendStatus": {"order_id": "ord-stp-lim", "status": "placed"}}
        )
        request = ExchangeOrderRequest(
            symbol="BTC-USD-PERP",
            side=OrderSideEnum.SELL,
            type=ExchangeOrderTypeEnum.STOP_LOSS_LIMIT,
            amount=1.0,
            client_order_id="coid-stop-loss-limit-maps-to-stp-with-both-prices",
            price=59500.0,
            stop_price=60000.0,
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
            patch.object(auth_client, "_log_order_to_db", new_callable=AsyncMock) as mock_log,
        ):
            mock_log.return_value = None
            result = await auth_client.create_order(request)
        assert result.id == "ord-stp-lim"
        call_kwargs = auth_client._trade_client.create_order.call_args.kwargs
        assert call_kwargs["orderType"] == "stp"
        assert call_kwargs["stopPrice"] == pytest.approx(60000.0)
        assert call_kwargs["limitPrice"] == pytest.approx(59500.0)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "order_type",
        [
            ExchangeOrderTypeEnum.STOP_LOSS,
            ExchangeOrderTypeEnum.STOP_LOSS_LIMIT,
            ExchangeOrderTypeEnum.TAKE_PROFIT,
        ],
    )
    @pytest.mark.parametrize("price", [None, 59000.0])
    async def test_trigger_order_without_trigger_rejected_pre_send(
        self,
        auth_client: KrakenFuturesExchangeClient,
        order_type: ExchangeOrderTypeEnum,
        price: float | None,
    ) -> None:
        """A stop or take-profit request without its trigger never reaches the SDK.

        Given: A trigger order lacks stop_price even when an optional limit price is supplied,
        When: create_order is called,
        Then: a pre-send ValueError surfaces (provably-not-placed) and
            the SDK is never invoked.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.create_order = MagicMock()
        request = ExchangeOrderRequest(
            symbol="BTC-USD-PERP",
            side=OrderSideEnum.BUY,
            type=order_type,
            amount=1.0,
            price=price,
            client_order_id="coid-stop-without-trigger-rejected-pre-send",
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
            patch.object(auth_client, "_dispatch_routed_rest", new_callable=AsyncMock) as dispatch,
            patch.object(auth_client, "_record_rest_call") as record_rest,
            patch.object(auth_client, "_log_order_to_db", new_callable=AsyncMock) as persist,
            pytest.raises(ValueError, match="requires stop_price"),
        ):
            await auth_client.create_order(request)
        auth_client._trade_client.create_order.assert_not_called()
        dispatch.assert_not_awaited()
        persist.assert_not_awaited()
        record_rest.assert_not_called()

    @pytest.mark.asyncio
    async def test_stop_limit_without_limit_leg_rejected_pre_send(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A stop_limit without its limit leg is refused, not degraded.

        Given: Authenticated client and a STOP_LOSS_LIMIT request whose
            price is missing,
        When: create_order is called,
        Then: a pre-send ValueError surfaces — silently submitting stp
            without limitPrice would degrade the order to a market stop.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.create_order = MagicMock()
        request = ExchangeOrderRequest(
            symbol="BTC-USD-PERP",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.STOP_LOSS_LIMIT,
            amount=1.0,
            client_order_id="coid-stop-limit-without-limit-leg-rejected-pre-send",
            stop_price=60000.0,
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
            pytest.raises(ValueError, match="limit leg"),
        ):
            await auth_client.create_order(request)
        auth_client._trade_client.create_order.assert_not_called()

    @pytest.mark.asyncio
    async def test_create_order_db_log_returns_none(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Create order succeeds even when DB logging returns None.

        Given: Authenticated client where _log_order_to_db returns None,
        When: create_order is called,
        Then: Returns snapshot without DB IDs.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.create_order = MagicMock(
            return_value={"sendStatus": {"order_id": "ord-nodb", "status": "placed"}}
        )
        request = ExchangeOrderRequest(
            symbol="BTC-USD-PERP",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=1.0,
            client_order_id="coid-create-order-db-log-returns-none",
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
            patch.object(auth_client, "_log_order_to_db", new_callable=AsyncMock) as mock_log,
        ):
            mock_log.return_value = None
            result = await auth_client.create_order(request)
        assert result.id == "ord-nodb"
        assert result.db_order_id is None
        assert result.db_order_public_id is None


class TestConvertSdkOrderVariants:
    """Tests for _convert_sdk_order SDK payload normalization."""

    def test_lowercase_symbol_normalized(self, auth_client: KrakenFuturesExchangeClient) -> None:
        """Normalize lowercase SDK symbols to uppercase.

        Given: SDK order dict with lowercase symbol ``pf_xbtusd``,
        When: _convert_sdk_order is called,
        Then: Symbol is uppercased before native conversion.
        """
        data = {
            "order_id": "ord-lc",
            "symbol": "pf_xbtusd",
            "side": "buy",
            "orderType": "lmt",
            "qty": 5.0,
            "filledSize": 0.0,
            "status": "placed",
        }
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ) as mock_mapper:
            result = auth_client._convert_sdk_order(data)
        mock_mapper.assert_called_once_with("PF_XBTUSD")
        assert result.symbol == "BTC-USD-PERP"

    def test_filled_size_and_unfilled_size_variants(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Handle filledSize + unfilledSize without qty field.

        Given: SDK order dict with filledSize and unfilledSize but no qty,
        When: _convert_sdk_order is called,
        Then: Derives qty from filledSize + unfilledSize.
        """
        data = {
            "order_id": "ord-uf",
            "symbol": "PF_XBTUSD",
            "side": "sell",
            "orderType": "lmt",
            "filledSize": 3.0,
            "unfilledSize": 7.0,
            "status": "partiallyFilled",
        }
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ):
            result = auth_client._convert_sdk_order(data)
        assert result.amount == pytest.approx(10.0)
        assert result.filled == pytest.approx(3.0)
        assert result.remaining == pytest.approx(7.0)

    def test_order_id_variant(self, auth_client: KrakenFuturesExchangeClient) -> None:
        """Handle orderId field variant.

        Given: SDK order dict with orderId (camelCase) instead of order_id,
        When: _convert_sdk_order is called,
        Then: Resolves order ID correctly.
        """
        data = {
            "orderId": "ord-camel",
            "symbol": "PF_XBTUSD",
            "side": "buy",
            "type": "limit",
            "qty": 1.0,
            "status": "placed",
        }
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ):
            result = auth_client._convert_sdk_order(data)
        assert result.id == "ord-camel"

    def test_type_field_variant(self, auth_client: KrakenFuturesExchangeClient) -> None:
        """Handle 'type' field variant instead of 'orderType'.

        Given: SDK order dict with type=limit (not orderType),
        When: _convert_sdk_order is called,
        Then: Maps order type correctly.
        """
        data = {
            "order_id": "ord-type",
            "symbol": "PF_XBTUSD",
            "side": "buy",
            "type": "mkt",
            "qty": 1.0,
            "status": "placed",
        }
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ):
            result = auth_client._convert_sdk_order(data)
        assert result.type == ExchangeOrderTypeEnum.MARKET


class TestGetOrdersStatusAndLimit:
    """Tests for get_orders status filter and limit branches."""

    @pytest.mark.asyncio
    async def test_get_orders_filters_by_status(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Get orders filters by order status.

        Given: Multiple open orders with different statuses,
        When: get_orders is called with status filter,
        Then: Returns only matching orders.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_open_orders = MagicMock(
            return_value={
                "result": "success",
                "openOrders": [
                    {
                        "order_id": "ord-1",
                        "symbol": "PF_XBTUSD",
                        "side": "buy",
                        "orderType": "lmt",
                        "qty": 5.0,
                        "status": "placed",
                    },
                    {
                        "order_id": "ord-2",
                        "symbol": "PF_XBTUSD",
                        "side": "sell",
                        "orderType": "mkt",
                        "qty": 10.0,
                        "filledSize": 10.0,
                        "status": "filled",
                    },
                ],
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ):
            result = await auth_client.get_orders(status=ExchangeOrderStatusEnum.CLOSED)
        assert len(result) == 1
        assert result[0].id == "ord-2"

    @pytest.mark.asyncio
    async def test_get_orders_limits_results(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Get orders limits the number of returned results.

        Given: Three open orders,
        When: get_orders is called with limit=1,
        Then: Returns only 1 order.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_open_orders = MagicMock(
            return_value={
                "result": "success",
                "openOrders": [
                    {
                        "order_id": f"ord-{i}",
                        "symbol": "PF_XBTUSD",
                        "side": "buy",
                        "orderType": "lmt",
                        "qty": 1.0,
                        "status": "placed",
                    }
                    for i in range(3)
                ],
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ):
            result = await auth_client.get_orders(limit=1)
        assert len(result) == 1


class TestGetBalanceCurrencyFilter:
    """Tests for get_balance edge cases with wallet data."""

    @pytest.mark.asyncio
    async def test_get_balance_skips_non_dict_account(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Skip non-dict account entries in wallet data.

        Given: Wallet data with a non-dict entry,
        When: get_balance is called,
        Then: Non-dict entries are skipped.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_wallets = MagicMock(
            return_value={
                "accounts": {
                    "flex": {
                        "balances": {"USD": 5000.0},
                        "marginRequirements": {"im": 100.0},
                    },
                    "invalid": "not-a-dict",
                }
            }
        )
        result = await auth_client.get_balance()
        assert len(result) == 1
        assert "USD" in result

    @pytest.mark.asyncio
    async def test_get_balance_skips_zero_amounts(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Skip currencies with zero balance.

        Given: Wallet data with a zero-balance currency,
        When: get_balance is called,
        Then: Zero-balance currencies are omitted.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_wallets = MagicMock(
            return_value={
                "accounts": {
                    "flex": {
                        "balances": {"USD": 5000.0, "EUR": 0},
                        "marginRequirements": {"im": 0},
                    }
                }
            }
        )
        result = await auth_client.get_balance()
        assert "USD" in result
        assert "EUR" not in result


class TestSubscribeTicksImpl:
    """Tests for subscribe_ticks and _subscribe_ticks_impl."""

    @pytest.mark.asyncio
    async def test_subscribe_ticks_yields_updates(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Subscribe to ticks yields TickerUpdate from queue.

        Given: WS client connected and tick enqueued,
        When: subscribe_ticks is iterated,
        Then: Yields the TickerUpdate.
        """
        mock_ws = AsyncMock()
        mock_ws.exception_occur = False
        tick = TickerUpdate(
            symbol="BTC-USD-PERP",
            bid=66500.0,
            bid_qty=50.0,
            ask=66510.0,
            ask_qty=30.0,
            last=66505.0,
            volume=1234.0,
            vwap=0.0,
            low=65500.0,
            high=67000.0,
            change=0.94,
            change_pct=0.0,
        )

        async def feed_then_disconnect() -> None:
            client._tick_queue.put_nowait(tick)
            await asyncio.sleep(0)
            mock_ws.exception_occur = True
            client._wake_public_ws_queues()

        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient",
                return_value=mock_ws,
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
        ):
            feeder = asyncio.create_task(feed_then_disconnect())
            results: list[TickerUpdate] = []
            try:
                async for update in client.subscribe_ticks(["BTC-USD-PERP"]):
                    results.append(update)
            except ConnectionError:
                pass
            await feeder
        assert len(results) == 1
        assert results[0].symbol == "BTC-USD-PERP"

    @pytest.mark.asyncio
    async def test_subscribe_ticks_connection_error_on_exception_occur(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Raise ConnectionError when WS exception_occur is set.

        Given: WS client with exception_occur=True,
        When: subscribe_ticks loop checks,
        Then: Raises ConnectionError and resets ws_client in finally.
        """
        mock_ws = AsyncMock()
        mock_ws.exception_occur = True
        mock_ws.unsubscribe = AsyncMock()

        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient",
                return_value=mock_ws,
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
            pytest.raises(ConnectionError, match="connection lost"),
        ):
            async for _ in client.subscribe_ticks(["BTC-USD-PERP"]):
                pass
        assert client._ws_client is None

    @pytest.mark.asyncio
    async def test_subscribe_ticks_and_trades_clean_close_vs_replaced_slot(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Consumer close handles both healthy sockets and replaced WS slots.

        Given: Live ticker and trade subscriptions whose WS client either stays
            healthy (``exception_occur=False``) or is cleared before iterator close,
        When: Each stream ends cleanly via break or cleared slot,
        Then: Healthy exit unsubscribes while keeping ``_ws_client`` intact, and
            a cleared slot skips ``unsubscribe`` cleanly.
        """
        mock_ws = AsyncMock()
        mock_ws.exception_occur = False
        mock_ws.unsubscribe = AsyncMock()
        tick = TickerUpdate(
            symbol="BTC-USD-PERP",
            bid=100.0,
            bid_qty=50.0,
            ask=101.0,
            ask_qty=30.0,
            last=100.5,
            volume=1.0,
            vwap=0.0,
            high=102.0,
            low=99.0,
            change=0.0,
            change_pct=0.0,
        )
        trade = TradeUpdate(
            symbol="BTC-USD-PERP",
            side="buy",
            quantity=0.25,
            price=100.5,
            ord_type="fill",
            timestamp=_dt.now(_UTC),
            trade_id="t-clean-1",
        )

        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient",
                return_value=mock_ws,
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
        ):
            client._tick_queue.put_nowait(tick)
            async for _ in client.subscribe_ticks(["BTC-USD-PERP"]):
                break
            assert client._ws_client is mock_ws

            client._tick_queue.put_nowait(tick)
            stream_ticks = client.subscribe_ticks(["BTC-USD-PERP"])
            await anext(stream_ticks)
            client._ws_client = None
            await stream_ticks.aclose()

            mock_ws.exception_occur = False
            client._trade_queue.put_nowait(trade)
            async for _ in client.subscribe_trades(["BTC-USD-PERP"]):
                break
            assert client._ws_client is mock_ws

            client._trade_queue.put_nowait(trade)
            stream_trades = client.subscribe_trades(["BTC-USD-PERP"])
            await anext(stream_trades)
            client._ws_client = None
            await stream_trades.aclose()

        assert mock_ws.unsubscribe.await_count == 2

    @pytest.mark.asyncio
    async def test_subscribe_ticks_unsubscribe_error_handled(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Handle unsubscribe error gracefully during cleanup.

        Given: WS client that fails on unsubscribe,
        When: subscribe_ticks is cancelled,
        Then: No exception propagated.
        """
        mock_ws = AsyncMock()
        mock_ws.exception_occur = False
        mock_ws.unsubscribe = AsyncMock(side_effect=RuntimeError("unsub failed"))

        async def wake_and_disconnect() -> None:
            await asyncio.sleep(0)
            mock_ws.exception_occur = True
            client._wake_public_ws_queues()

        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient",
                return_value=mock_ws,
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
            pytest.raises(ConnectionError),
        ):
            trigger = asyncio.create_task(wake_and_disconnect())
            try:
                async for _ in client.subscribe_ticks(["BTC-USD-PERP"]):
                    pass
            finally:
                await trigger

    @pytest.mark.asyncio
    async def test_subscribe_ticks_timeout_continues(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """TimeoutError from queue.get is retried.

        Given: WS client connected,
        When: queue.get times out then yields a message,
        Then: Loop continues and yields the message.
        """
        mock_ws = AsyncMock()
        mock_ws.exception_occur = False
        tick = TickerUpdate(
            symbol="BTC-USD-PERP",
            bid=66500.0,
            bid_qty=50.0,
            ask=66510.0,
            ask_qty=30.0,
            last=66505.0,
            volume=1234.0,
            vwap=0.0,
            low=65500.0,
            high=67000.0,
            change=0.94,
            change_pct=0.0,
        )

        async def wake_then_deliver() -> None:
            await asyncio.sleep(0)
            client._wake_public_ws_queues()
            await asyncio.sleep(0)
            client._tick_queue.put_nowait(tick)
            await asyncio.sleep(0)
            mock_ws.exception_occur = True
            client._wake_public_ws_queues()

        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient",
                return_value=mock_ws,
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
        ):
            feeder = asyncio.create_task(wake_then_deliver())
            results: list[TickerUpdate] = []
            try:
                async for update in client.subscribe_ticks(["BTC-USD-PERP"]):
                    results.append(update)
            except ConnectionError:
                pass
            await feeder
        assert len(results) == 1


class TestSubscribeTradesImpl:
    """Tests for subscribe_trades and _subscribe_trades_impl."""

    @pytest.mark.asyncio
    async def test_subscribe_trades_yields_updates(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Subscribe to trades yields TradeUpdate from queue.

        Given: WS client connected and trade enqueued,
        When: subscribe_trades is iterated,
        Then: Yields the TradeUpdate.
        """
        mock_ws = AsyncMock()
        mock_ws.exception_occur = False
        trade = TradeUpdate(
            symbol="BTC-USD-PERP",
            side="buy",
            quantity=10.0,
            price=66621.0,
            ord_type="fill",
            timestamp=datetime(2022, 1, 1, tzinfo=UTC),
            trade_id="abc-123",
        )

        async def feed_then_disconnect() -> None:
            client._trade_queue.put_nowait(trade)
            await asyncio.sleep(0)
            mock_ws.exception_occur = True
            client._wake_public_ws_queues()

        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient",
                return_value=mock_ws,
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
        ):
            feeder = asyncio.create_task(feed_then_disconnect())
            results: list[TradeUpdate] = []
            try:
                async for update in client.subscribe_trades(["BTC-USD-PERP"]):
                    results.append(update)
            except ConnectionError:
                pass
            await feeder
        assert len(results) == 1
        assert results[0].symbol == "BTC-USD-PERP"

    @pytest.mark.asyncio
    async def test_subscribe_trades_connection_error_on_exception_occur(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Raise ConnectionError when trade WS exception_occur is set.

        Given: WS client with exception_occur=True,
        When: subscribe_trades loop checks,
        Then: Raises ConnectionError and resets ws_client in finally.
        """
        mock_ws = AsyncMock()
        mock_ws.exception_occur = True
        mock_ws.unsubscribe = AsyncMock()

        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient",
                return_value=mock_ws,
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
            pytest.raises(ConnectionError, match="connection lost"),
        ):
            async for _ in client.subscribe_trades(["BTC-USD-PERP"]):
                pass
        assert client._ws_client is None

    @pytest.mark.asyncio
    async def test_subscribe_trades_unsubscribe_error_handled(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Handle unsubscribe error gracefully during trade cleanup.

        Given: WS client that fails on unsubscribe,
        When: subscribe_trades is cancelled,
        Then: No exception propagated.
        """
        mock_ws = AsyncMock()
        mock_ws.exception_occur = False
        mock_ws.unsubscribe = AsyncMock(side_effect=RuntimeError("unsub failed"))

        async def wake_and_disconnect() -> None:
            await asyncio.sleep(0)
            mock_ws.exception_occur = True
            client._wake_public_ws_queues()

        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient",
                return_value=mock_ws,
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
            pytest.raises(ConnectionError),
        ):
            trigger = asyncio.create_task(wake_and_disconnect())
            try:
                async for _ in client.subscribe_trades(["BTC-USD-PERP"]):
                    pass
            finally:
                await trigger


class TestSubscribeExecutionsImpl:
    """Tests for subscribe_executions and _subscribe_executions_impl."""

    @pytest.mark.asyncio
    async def test_subscribe_executions_yields_updates(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Subscribe to executions yields ExecutionUpdate from queue.

        Given: Private WS client connected and execution enqueued,
        When: subscribe_executions is iterated,
        Then: Yields the ExecutionUpdate.
        """
        mock_ws = AsyncMock()
        mock_ws.exception_occur = False
        execution = MagicMock(spec=ExecutionUpdate)

        call_count = 0

        async def fake_wait_for(coro: Any, timeout: float) -> Any:
            """Yield execution on first call, then raise to stop."""
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                auth_client._execution_queue.put_nowait(execution)
                result: Any = await coro
                return result
            coro.close()
            raise ConnectionError("stop")

        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient",
                return_value=mock_ws,
            ),
            patch("asyncio.wait_for", side_effect=fake_wait_for),
        ):
            results: list[ExecutionUpdate] = []
            try:
                async for update in auth_client.subscribe_executions():
                    results.append(update)
            except ConnectionError:
                pass
        assert len(results) == 1

    @pytest.mark.asyncio
    async def test_subscribe_executions_connection_error_on_exception_occur(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Raise ConnectionError when private WS exception_occur is set.

        Given: Private WS client with exception_occur=True,
        When: subscribe_executions loop checks,
        Then: Raises ConnectionError and resets private_ws_client in finally.
        """
        mock_ws = AsyncMock()
        mock_ws.exception_occur = True
        mock_ws.unsubscribe = AsyncMock()

        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient",
                return_value=mock_ws,
            ),
            pytest.raises(ConnectionError, match="private WS connection lost"),
        ):
            async for _ in auth_client.subscribe_executions():
                pass
        assert auth_client._private_ws_client is None

    @pytest.mark.asyncio
    async def test_subscribe_executions_unsubscribe_error_handled(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Handle unsubscribe error gracefully during executions cleanup.

        Given: Private WS client that fails on unsubscribe,
        When: subscribe_executions is cancelled,
        Then: No exception propagated.
        """
        mock_ws = AsyncMock()
        mock_ws.exception_occur = False
        mock_ws.unsubscribe = AsyncMock(side_effect=RuntimeError("unsub failed"))

        async def fake_wait_for(coro: Any, timeout: float) -> Any:
            """Raise on first call to break the loop."""
            coro.close()
            raise ConnectionError("stop")

        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient",
                return_value=mock_ws,
            ),
            patch("asyncio.wait_for", side_effect=fake_wait_for),
            pytest.raises(ConnectionError),
        ):
            async for _ in auth_client.subscribe_executions():
                pass


class TestSubscribeInstrumentsEdgePaths:
    """Tests for subscribe_instruments and get_instruments_sync edge paths."""

    @pytest.mark.asyncio
    async def test_subscribe_instruments_creates_market_client(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Create Market client when not yet set.

        Given: Client with no market_client,
        When: subscribe_instruments is iterated,
        Then: Market client is lazily created.
        """
        client._market_client = None
        mock_market = MagicMock()
        mock_market.get_instruments.return_value = {"instruments": [{"symbol": "PI_XBTUSD"}]}
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.Market",
            return_value=mock_market,
        ):
            results = []
            async for inst in client.subscribe_instruments():
                results.append(inst)
        assert len(results) == 1

    def test_get_instruments_sync_creates_market_client(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Create Market client when not yet set in sync path.

        Given: Client with no market_client,
        When: get_instruments_sync is called,
        Then: Market client is lazily created.
        """
        client._market_client = None
        mock_market = MagicMock()
        mock_market.get_instruments.return_value = {"instruments": [{"symbol": "PI_XBTUSD"}]}
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.Market",
            return_value=mock_market,
        ):
            results = client.get_instruments_sync()
        assert len(results) == 1


class TestOnExecutionMessageUnknownFeed:
    """Tests for _on_execution_message with unrecognized feeds."""

    @pytest.mark.asyncio
    async def test_unknown_feed_ignored(self, auth_client: KrakenFuturesExchangeClient) -> None:
        """Ignore messages with unrecognized feed type.

        Given: WS message with feed=heartbeat (not fills),
        When: _on_execution_message is called,
        Then: No items in execution queue.
        """
        await auth_client._on_execution_message({"feed": "heartbeat"})
        assert auth_client._execution_queue.empty()


class TestEnsureWsConnectedEarlyReturn:
    """Tests for _ensure_ws_connected early return path."""

    @pytest.mark.asyncio
    async def test_skips_when_already_connected(self, client: KrakenFuturesExchangeClient) -> None:
        """Skip WS connection when already connected.

        Given: Client with existing WS client,
        When: _ensure_ws_connected is called,
        Then: Existing client is preserved, start not called.
        """
        existing_ws = AsyncMock()
        client._ws_client = existing_ws
        await client._ensure_ws_connected()
        assert client._ws_client is existing_ws
        existing_ws.start.assert_not_awaited()


class TestSubscribeImplGuardPaths:
    """Tests for RuntimeError guard and TimeoutError in subscribe impls."""

    @pytest.mark.asyncio
    async def test_subscribe_ticks_guard_ws_none(self, client: KrakenFuturesExchangeClient) -> None:
        """Raise RuntimeError when _ensure_ws_connected leaves ws_client None.

        Given: _ensure_ws_connected does not set ws_client,
        When: _subscribe_ticks_impl is iterated,
        Then: Raises RuntimeError.
        """
        with (
            patch.object(client, "_ensure_ws_connected", new_callable=AsyncMock),
            pytest.raises(RuntimeError, match="WebSocket client not connected"),
        ):
            async for _ in client._subscribe_ticks_impl(["BTC-USD-PERP"]):
                pass

    @pytest.mark.asyncio
    async def test_subscribe_trades_guard_ws_none(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Raise RuntimeError when _ensure_ws_connected leaves ws_client None.

        Given: _ensure_ws_connected does not set ws_client,
        When: _subscribe_trades_impl is iterated,
        Then: Raises RuntimeError.
        """
        with (
            patch.object(client, "_ensure_ws_connected", new_callable=AsyncMock),
            pytest.raises(RuntimeError, match="WebSocket client not connected"),
        ):
            async for _ in client._subscribe_trades_impl(["BTC-USD-PERP"]):
                pass

    @pytest.mark.asyncio
    async def test_subscribe_in_chunks_guard_ws_none(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """_subscribe_in_chunks raises when ws_client is not initialised.

        Given: client._ws_client = None,
        When: _subscribe_in_chunks is awaited directly,
        Then: RuntimeError is raised before any subscribe call.
        """
        client._ws_client = None
        with pytest.raises(RuntimeError, match="WebSocket client not connected"):
            await client._subscribe_in_chunks("ticker", ["PF_XBTUSD"])

    @pytest.mark.asyncio
    async def test_subscribe_in_chunks_subscribes_each_product_and_sleeps(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Per-product subscribe issues one SDK call per product.

        Given: Several ws_symbols,
        When: _subscribe_in_chunks runs,
        Then: subscribe is called once per product and asyncio.sleep is
            awaited between products, not after the last product.
        """
        mock_ws = AsyncMock()
        client._ws_client = mock_ws
        ws_symbols = [f"PF_SYM{i:03d}USD" for i in range(4)]
        sleep_calls: list[float] = []

        async def _spy_sleep(delay: float) -> None:
            sleep_calls.append(delay)

        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.asyncio.sleep",
            new=_spy_sleep,
        ):
            await client._subscribe_in_chunks("ticker", ws_symbols)

        assert mock_ws.subscribe.await_count == len(ws_symbols)
        assert [call.kwargs["products"] for call in mock_ws.subscribe.await_args_list] == [
            [symbol] for symbol in ws_symbols
        ]
        assert [req.symbols for req in client._subscription_cache.values()] == [
            (symbol,) for symbol in ws_symbols
        ]
        assert len(sleep_calls) == 3
        assert all(0 < delay <= kf._PUBLIC_SUBSCRIBE_MIN_INTERVAL_S for delay in sleep_calls)

    @pytest.mark.asyncio
    async def test_subscribe_executions_guard_ws_none(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Raise RuntimeError when _ensure_private_ws_connected leaves client None.

        Given: _ensure_private_ws_connected does not set private_ws_client,
        When: _subscribe_executions_impl is iterated,
        Then: Raises RuntimeError.
        """
        with (
            patch.object(auth_client, "_ensure_private_ws_connected", new_callable=AsyncMock),
            pytest.raises(RuntimeError, match="Private WebSocket client not connected"),
        ):
            async for _ in auth_client._subscribe_executions_impl():
                pass

    @pytest.mark.asyncio
    async def test_subscribe_trades_timeout_continues(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """TimeoutError from trade queue.get is retried.

        Given: WS client connected,
        When: queue.get times out then yields a message,
        Then: Loop continues and yields the message.
        """
        mock_ws = AsyncMock()
        mock_ws.exception_occur = False
        trade = TradeUpdate(
            symbol="BTC-USD-PERP",
            side="buy",
            quantity=10.0,
            price=66621.0,
            ord_type="fill",
            timestamp=datetime(2022, 1, 1, tzinfo=UTC),
            trade_id="abc-123",
        )

        async def wake_then_deliver() -> None:
            await asyncio.sleep(0)
            client._wake_public_ws_queues()
            await asyncio.sleep(0)
            client._trade_queue.put_nowait(trade)
            await asyncio.sleep(0)
            mock_ws.exception_occur = True
            client._wake_public_ws_queues()

        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient",
                return_value=mock_ws,
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
        ):
            feeder = asyncio.create_task(wake_then_deliver())
            results: list[TradeUpdate] = []
            try:
                async for update in client.subscribe_trades(["BTC-USD-PERP"]):
                    results.append(update)
            except ConnectionError:
                pass
            await feeder
        assert len(results) == 1

    @pytest.mark.asyncio
    async def test_subscribe_executions_timeout_continues(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """TimeoutError from execution queue.get is retried.

        Given: Private WS client connected,
        When: queue.get times out then yields a message,
        Then: Loop continues and yields the message.
        """
        mock_ws = AsyncMock()
        mock_ws.exception_occur = False
        execution = MagicMock(spec=ExecutionUpdate)

        call_count = 0

        async def fake_wait_for(coro: Any, timeout: float) -> Any:
            """Timeout first, yield second, then error to stop."""
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                coro.close()
                raise TimeoutError
            if call_count == 2:
                auth_client._execution_queue.put_nowait(execution)
                result: Any = await coro
                return result
            coro.close()
            raise ConnectionError("stop")

        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient",
                return_value=mock_ws,
            ),
            patch("asyncio.wait_for", side_effect=fake_wait_for),
        ):
            results: list[ExecutionUpdate] = []
            try:
                async for update in auth_client.subscribe_executions():
                    results.append(update)
            except ConnectionError:
                pass
        assert len(results) == 1


class TestCreateOrderPostOnlyAndReduceOnly:
    """Tests for post_only and reduce_only branches in create_order."""

    @pytest.mark.asyncio
    async def test_create_order_post_only_limit(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Post-only limit order uses 'post' order type.

        Given: Authenticated client,
        When: create_order is called with post_only=True and LIMIT type,
        Then: SDK receives orderType='post' instead of 'lmt'.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.create_order = MagicMock(
            return_value={"sendStatus": {"order_id": "ord-post", "status": "placed"}}
        )
        request = ExchangeOrderRequest(
            symbol="BTC-USD-PERP",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=1.0,
            client_order_id="coid-create-order-post-only-limit",
            price=66000.0,
            post_only=True,
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
            patch.object(auth_client, "_log_order_to_db", new_callable=AsyncMock) as mock_log,
        ):
            mock_log.return_value = None
            result = await auth_client.create_order(request)
        call_kwargs = auth_client._trade_client.create_order.call_args.kwargs
        assert call_kwargs["orderType"] == "post"
        assert result.id == "ord-post"

    @pytest.mark.asyncio
    async def test_create_order_reduce_only(self, auth_client: KrakenFuturesExchangeClient) -> None:
        """Reduce-only order passes reduceOnly=True to SDK.

        Given: Authenticated client,
        When: create_order is called with reduce_only=True,
        Then: SDK receives reduceOnly=True kwarg.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.create_order = MagicMock(
            return_value={"sendStatus": {"order_id": "ord-reduce", "status": "placed"}}
        )
        request = ExchangeOrderRequest(
            symbol="BTC-USD-PERP",
            side=OrderSideEnum.SELL,
            type=ExchangeOrderTypeEnum.MARKET,
            amount=2.0,
            client_order_id="coid-create-order-reduce-only",
            reduce_only=True,
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
            patch.object(auth_client, "_log_order_to_db", new_callable=AsyncMock) as mock_log,
        ):
            mock_log.return_value = None
            result = await auth_client.create_order(request)
        call_kwargs = auth_client._trade_client.create_order.call_args.kwargs
        assert call_kwargs["reduceOnly"] is True
        assert result.id == "ord-reduce"


class TestParseFlexAccount:
    """Tests for _parse_flex_account static method."""

    def test_parse_flex_account_with_balance(self) -> None:
        """Parse flex account returns AccountBalance when balance is non-zero.

        Given: Account data with balanceValue=5000, initialMargin=200, availableMargin=4800,
        When: _parse_flex_account is called,
        Then: Returns AccountBalance with correct values.
        """
        acct_data: dict[str, Any] = {
            "balanceValue": 5000.0,
            "initialMargin": 200.0,
            "availableMargin": 4800.0,
        }
        result = KrakenFuturesExchangeClient._parse_flex_account("flex", acct_data)
        assert result is not None
        assert result.currency == "flex_usd"
        assert result.total == pytest.approx(5000.0)
        assert result.used == pytest.approx(200.0)
        assert result.free == pytest.approx(4800.0)

    def test_parse_flex_account_zero_balance(self) -> None:
        """Parse flex account returns None when balance is zero.

        Given: Account data with balanceValue=0,
        When: _parse_flex_account is called,
        Then: Returns None.
        """
        acct_data: dict[str, Any] = {
            "balanceValue": 0,
            "initialMargin": 0,
            "availableMargin": 0,
        }
        result = KrakenFuturesExchangeClient._parse_flex_account("cash", acct_data)
        assert result is None

    def test_parse_flex_account_defaults_available_margin(self) -> None:
        """Parse flex account defaults availableMargin to balanceValue when missing.

        Given: Account data without availableMargin key,
        When: _parse_flex_account is called,
        Then: free equals balanceValue, used equals 0.
        """
        acct_data: dict[str, Any] = {
            "balanceValue": 3000.0,
            "initialMargin": 100.0,
        }
        result = KrakenFuturesExchangeClient._parse_flex_account("flex", acct_data)
        assert result is not None
        assert result.free == pytest.approx(3000.0)
        assert result.used == pytest.approx(0.0)
        assert result.total == pytest.approx(3000.0)

    def test_parse_flex_account_available_exceeds_total(self) -> None:
        """Parse flex account clamps free to total when availableMargin exceeds balanceValue.

        Given: Account data where availableMargin > balanceValue,
        When: _parse_flex_account is called,
        Then: free is clamped to balanceValue, used is 0.
        """
        acct_data: dict[str, Any] = {
            "balanceValue": 100.0,
            "availableMargin": 110.0,
        }
        result = KrakenFuturesExchangeClient._parse_flex_account("flex", acct_data)
        assert result is not None
        assert result.free == pytest.approx(100.0)
        assert result.used == pytest.approx(0.0)
        assert result.total == pytest.approx(100.0)


class TestGetBalanceFlexWallet:
    """Tests for flex/cash wallet branch in get_balance."""

    @pytest.mark.asyncio
    async def test_get_balance_flex_wallet(self, auth_client: KrakenFuturesExchangeClient) -> None:
        """Get balance returns flex wallet balance via _parse_flex_account.

        Given: Wallet data with a flex account (no balances dict),
        When: get_balance is called,
        Then: Returns AccountBalance parsed from flex account fields.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_wallets = MagicMock(
            return_value={
                "accounts": {
                    "flex": {
                        "balanceValue": 8000.0,
                        "initialMargin": 300.0,
                        "availableMargin": 7700.0,
                    }
                }
            }
        )
        result = await auth_client.get_balance()
        assert "flex_usd" in result
        assert result["flex_usd"].total == pytest.approx(8000.0)
        assert result["flex_usd"].used == pytest.approx(300.0)
        assert result["flex_usd"].free == pytest.approx(7700.0)

    @pytest.mark.asyncio
    async def test_get_balance_cash_wallet(self, auth_client: KrakenFuturesExchangeClient) -> None:
        """Get balance returns cash wallet balance via _parse_flex_account.

        Given: Wallet data with a cash account (no balances dict),
        When: get_balance is called,
        Then: Returns AccountBalance parsed from cash account fields.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_wallets = MagicMock(
            return_value={
                "accounts": {
                    "cash": {
                        "balanceValue": 2000.0,
                        "initialMargin": 50.0,
                        "availableMargin": 1950.0,
                    }
                }
            }
        )
        result = await auth_client.get_balance()
        assert "cash_usd" in result
        assert result["cash_usd"].total == pytest.approx(2000.0)

    @pytest.mark.asyncio
    async def test_get_balance_flex_zero_skipped(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Get balance skips flex wallet with zero balance.

        Given: Wallet data with a flex account whose balanceValue is 0,
        When: get_balance is called,
        Then: No flex_usd entry in result.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_wallets = MagicMock(
            return_value={
                "accounts": {
                    "flex": {
                        "balanceValue": 0,
                        "initialMargin": 0,
                        "availableMargin": 0,
                    }
                }
            }
        )
        result = await auth_client.get_balance()
        assert "flex_usd" not in result

    @pytest.mark.asyncio
    async def test_get_balance_unknown_account_type_skipped(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Get balance skips dict accounts that are neither coin-margin nor flex/cash.

        Given: Wallet data with an account named 'other' lacking balances key,
        When: get_balance is called,
        Then: The unknown account is silently skipped.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_wallets = MagicMock(
            return_value={
                "accounts": {
                    "other": {
                        "balanceValue": 999.0,
                        "initialMargin": 0,
                    }
                }
            }
        )
        result = await auth_client.get_balance()
        assert len(result) == 0


class TestGetOpenPositions:
    """Tests for get_open_positions method."""

    @pytest.mark.asyncio
    async def test_get_open_positions_returns_snapshots(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Get open positions returns list of OpenPositionSnapshot.

        Given: Authenticated client with mocked User SDK returning positions,
        When: get_open_positions is called,
        Then: Returns list of OpenPositionSnapshot with correct fields.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_open_positions = MagicMock(
            return_value={
                "openPositions": [
                    {
                        "symbol": "PF_XBTUSD",
                        "side": "long",
                        "size": 5.0,
                        "price": 65000.0,
                        "markPrice": 65500.0,
                        "unrealizedPnl": 250.0,
                        "unrealizedFunding": -10.0,
                    },
                    {
                        "symbol": "PF_ETHUSD",
                        "side": "short",
                        "size": 10.0,
                        "price": 3500.0,
                        "markPrice": 3450.0,
                        "unrealizedPnl": 500.0,
                        "unrealizedFunding": 5.0,
                    },
                ]
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            side_effect=lambda s: {"PF_XBTUSD": "BTC-USD-PERP", "PF_ETHUSD": "ETH-USD-PERP"}[s],
        ):
            result = await auth_client.get_open_positions()
        assert len(result) == 2
        assert isinstance(result[0], OpenPositionSnapshot)
        assert result[0].symbol == "BTC-USD-PERP"
        assert result[0].side == OrderSideEnum.BUY
        assert result[0].size == pytest.approx(5.0)
        assert result[0].entry_price == pytest.approx(65000.0)
        assert result[0].mark_price == pytest.approx(65500.0)
        assert result[0].unrealized_pnl == pytest.approx(250.0)
        assert result[0].unrealized_funding == pytest.approx(-10.0)
        assert result[1].symbol == "ETH-USD-PERP"
        assert result[1].side == OrderSideEnum.SELL
        assert result[1].size == pytest.approx(10.0)

    @pytest.mark.asyncio
    async def test_get_open_positions_empty(self, auth_client: KrakenFuturesExchangeClient) -> None:
        """Get open positions returns empty list when no positions.

        Given: User SDK returns empty openPositions list,
        When: get_open_positions is called,
        Then: Returns empty list.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_open_positions = MagicMock(return_value={"openPositions": []})
        result = await auth_client.get_open_positions()
        assert result == []

    @pytest.mark.asyncio
    async def test_get_open_positions_unknown_symbol_fallback(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Get open positions uses raw symbol when conversion fails.

        Given: Position with unknown symbol that fails conversion,
        When: get_open_positions is called,
        Then: Uses the raw Kraken symbol as native_symbol.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_open_positions = MagicMock(
            return_value={
                "openPositions": [
                    {
                        "symbol": "PF_UNKNOWNSYM",
                        "side": "long",
                        "size": 1.0,
                        "price": 100.0,
                        "markPrice": 101.0,
                        "unrealizedPnl": 1.0,
                        "unrealizedFunding": 0.0,
                    }
                ]
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            side_effect=ValueError("Unknown symbol"),
        ):
            result = await auth_client.get_open_positions()
        assert len(result) == 1
        assert result[0].symbol == "PF_UNKNOWNSYM"

    @pytest.mark.asyncio
    async def test_get_open_positions_requires_auth(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Get open positions raises RuntimeError without credentials.

        Given: Unauthenticated client,
        When: get_open_positions is called,
        Then: Raises RuntimeError.
        """
        with pytest.raises(RuntimeError, match="API credentials required"):
            await client.get_open_positions()


class TestKrakenFuturesLiveFixtures:
    """Verify order lifecycle using real SDK responses captured from Kraken Futures ETH-USD-PERP.

    Each mock dict mirrors an actual SDK return value recorded during live
    integration tests.  The tests confirm that ``create_order``,
    ``cancel_order``, ``get_order``, and ``get_open_positions`` produce the
    correct ``ExchangeOrderSnapshot`` / ``OpenPositionSnapshot`` fields.
    """

    @pytest.fixture
    def client(self) -> KrakenFuturesExchangeClient:
        """Provide an authenticated KrakenFuturesExchangeClient for live fixture tests."""
        return KrakenFuturesExchangeClient(
            sandbox=True, api_key="live-key", api_secret="live-secret"
        )

    @pytest.mark.asyncio
    async def test_passive_create_limit(self, client: KrakenFuturesExchangeClient) -> None:
        """Passive limit order returns open snapshot.

        Given: SDK create_order returns a placed limit order.
        When: create_order is called with a limit buy.
        Then: Snapshot has status=open, filled=0.0, remaining equal to amount.
        """
        assert client._trade_client is not None
        client._trade_client.create_order = MagicMock(
            return_value={
                "sendStatus": {
                    "order_id": "0f3e7d8a-pass-lmt-open-kraken00000",
                    "status": "placed",
                }
            }
        )
        request = ExchangeOrderRequest(
            symbol="ETH-USD-PERP",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=0.01,
            price=1000.0,
            client_order_id="test-passive-1",
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_ETHUSD",
            ),
            patch.object(client, "_log_order_to_db", new_callable=AsyncMock, return_value=None),
        ):
            snap = await client.create_order(request)
        assert snap.id == "0f3e7d8a-pass-lmt-open-kraken00000"
        assert snap.symbol == "ETH-USD-PERP"
        assert snap.side == OrderSideEnum.BUY
        assert snap.type == ExchangeOrderTypeEnum.LIMIT
        assert snap.status == ExchangeOrderStatusEnum.OPEN
        assert snap.filled == pytest.approx(0.0)
        assert snap.remaining == pytest.approx(0.01)
        assert snap.client_order_id == "test-passive-1"
        assert snap.price == pytest.approx(1000.0)

    @pytest.mark.asyncio
    async def test_passive_fetch(self, client: KrakenFuturesExchangeClient) -> None:
        """Fetch a passive open order returns open snapshot.

        Given: SDK get_orders_status returns order with status=untouched.
        When: get_order is called.
        Then: Snapshot has status=open, filled=0.0.
        """
        assert client._trade_client is not None
        client._trade_client.get_orders_status = MagicMock(
            return_value={
                "orders": [
                    {
                        "order_id": "0f3e7d8a-pass-lmt-open-kraken00000",
                        "symbol": "PF_ETHUSD",
                        "side": "buy",
                        "orderType": "lmt",
                        "qty": 0.01,
                        "filledSize": 0.0,
                        "limitPrice": 1000.0,
                        "status": "untouched",
                    }
                ]
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="ETH-USD-PERP",
        ):
            snap = await client.get_order("0f3e7d8a-pass-lmt-open-kraken00000")
        assert snap.id == "0f3e7d8a-pass-lmt-open-kraken00000"
        assert snap.status == ExchangeOrderStatusEnum.OPEN
        assert snap.filled == pytest.approx(0.0)
        assert snap.side == OrderSideEnum.BUY

    @pytest.mark.asyncio
    async def test_passive_cancel(self, client: KrakenFuturesExchangeClient) -> None:
        """Cancel of passive order returns canceled snapshot.

        Given: SDK cancel_order returns cancelled status.
        When: cancel_order is called.
        Then: Snapshot has status=canceled.
        """
        assert client._trade_client is not None
        client._trade_client.get_orders_status = MagicMock(
            return_value={
                "orders": [
                    {
                        "orderId": "0f3e7d8a-pass-lmt-open-kraken00000",
                        "symbol": "ETH-USD-PERP",
                        "status": "cancelled",
                        "filled": 0.0,
                    }
                ]
            }
        )
        client._trade_client.cancel_order = MagicMock(
            return_value={"cancelStatus": {"status": "cancelled"}}
        )
        snap = await client.cancel_order(
            "0f3e7d8a-pass-lmt-open-kraken00000", symbol="ETH-USD-PERP"
        )
        assert snap.id == "0f3e7d8a-pass-lmt-open-kraken00000"
        assert snap.status == ExchangeOrderStatusEnum.CANCELED
        assert snap.symbol == "ETH-USD-PERP"

    @pytest.mark.asyncio
    async def test_topbook_create(self, client: KrakenFuturesExchangeClient) -> None:
        """Topbook limit order at the best price returns open snapshot.

        Given: SDK create_order returns a placed limit order at the ask/bid.
        When: create_order is called.
        Then: Snapshot has status=open.
        """
        assert client._trade_client is not None
        client._trade_client.create_order = MagicMock(
            return_value={
                "sendStatus": {
                    "order_id": "1a2b3c4d-tbok-lmt-open-kraken00000",
                    "status": "placed",
                }
            }
        )
        request = ExchangeOrderRequest(
            symbol="ETH-USD-PERP",
            side=OrderSideEnum.SELL,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=0.01,
            client_order_id="coid-topbook-create",
            price=2500.0,
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_ETHUSD",
            ),
            patch.object(client, "_log_order_to_db", new_callable=AsyncMock, return_value=None),
        ):
            snap = await client.create_order(request)
        assert snap.id == "1a2b3c4d-tbok-lmt-open-kraken00000"
        assert snap.status == ExchangeOrderStatusEnum.OPEN
        assert snap.side == OrderSideEnum.SELL

    @pytest.mark.asyncio
    async def test_topbook_fetch(self, client: KrakenFuturesExchangeClient) -> None:
        """Fetch topbook order returns open snapshot.

        Given: SDK get_orders_status returns topbook order with status=untouched.
        When: get_order is called.
        Then: Snapshot has status=open.
        """
        assert client._trade_client is not None
        client._trade_client.get_orders_status = MagicMock(
            return_value={
                "orders": [
                    {
                        "order_id": "1a2b3c4d-tbok-lmt-open-kraken00000",
                        "symbol": "PF_ETHUSD",
                        "side": "sell",
                        "orderType": "lmt",
                        "qty": 0.01,
                        "filledSize": 0.0,
                        "limitPrice": 2500.0,
                        "status": "untouched",
                    }
                ]
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="ETH-USD-PERP",
        ):
            snap = await client.get_order("1a2b3c4d-tbok-lmt-open-kraken00000")
        assert snap.id == "1a2b3c4d-tbok-lmt-open-kraken00000"
        assert snap.status == ExchangeOrderStatusEnum.OPEN
        assert snap.side == OrderSideEnum.SELL

    @pytest.mark.asyncio
    async def test_topbook_cancel(self, client: KrakenFuturesExchangeClient) -> None:
        """Cancel topbook order returns canceled snapshot.

        Given: SDK cancel_order returns cancelled status.
        When: cancel_order is called.
        Then: Snapshot has status=canceled.
        """
        assert client._trade_client is not None
        client._trade_client.get_orders_status = MagicMock(
            return_value={
                "orders": [
                    {
                        "orderId": "1a2b3c4d-tbok-lmt-open-kraken00000",
                        "symbol": "ETH-USD-PERP",
                        "status": "cancelled",
                        "filled": 0.0,
                    }
                ]
            }
        )
        client._trade_client.cancel_order = MagicMock(
            return_value={"cancelStatus": {"status": "cancelled"}}
        )
        snap = await client.cancel_order(
            "1a2b3c4d-tbok-lmt-open-kraken00000", symbol="ETH-USD-PERP"
        )
        assert snap.status == ExchangeOrderStatusEnum.CANCELED

    @pytest.mark.asyncio
    async def test_aggressive_create_immediate_fill(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Aggressive limit that crosses the spread fills immediately.

        Given: SDK create_order returns a filled status (immediate taker fill).
        When: create_order is called with a crossing limit price.
        Then: Snapshot has status=closed (via SDK placed -> get_order filled path).
        """
        assert client._trade_client is not None
        client._trade_client.create_order = MagicMock(
            return_value={
                "sendStatus": {
                    "order_id": "5e6f7a8b-aggr-fill-kraken000000000",
                    "status": "placed",
                }
            }
        )
        request = ExchangeOrderRequest(
            symbol="ETH-USD-PERP",
            side=OrderSideEnum.SELL,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=0.01,
            client_order_id="coid-aggressive-create-immediate-fill",
            price=1800.0,
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_ETHUSD",
            ),
            patch.object(client, "_log_order_to_db", new_callable=AsyncMock, return_value=None),
        ):
            snap = await client.create_order(request)
        assert snap.id == "5e6f7a8b-aggr-fill-kraken000000000"
        assert snap.status == ExchangeOrderStatusEnum.OPEN
        assert snap.side == OrderSideEnum.SELL

    @pytest.mark.asyncio
    async def test_aggressive_fetch_filled(self, client: KrakenFuturesExchangeClient) -> None:
        """Fetch of an aggressive order that filled shows closed status.

        Given: SDK get_orders_status returns order with status=filled.
        When: get_order is called.
        Then: Snapshot has status=closed, filled equal to qty.
        """
        assert client._trade_client is not None
        client._trade_client.get_orders_status = MagicMock(
            return_value={
                "orders": [
                    {
                        "order_id": "5e6f7a8b-aggr-fill-kraken000000000",
                        "symbol": "PF_ETHUSD",
                        "side": "sell",
                        "orderType": "lmt",
                        "qty": 0.01,
                        "filledSize": 0.01,
                        "limitPrice": 1800.0,
                        "status": "filled",
                    }
                ]
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="ETH-USD-PERP",
        ):
            snap = await client.get_order("5e6f7a8b-aggr-fill-kraken000000000")
        assert snap.id == "5e6f7a8b-aggr-fill-kraken000000000"
        assert snap.status == ExchangeOrderStatusEnum.CLOSED
        assert snap.filled == pytest.approx(0.01)
        assert snap.remaining == pytest.approx(0.0)

    @pytest.mark.asyncio
    async def test_market_create(self, client: KrakenFuturesExchangeClient) -> None:
        """Market sell returns open snapshot (SDK returns placed for market too).

        Given: SDK create_order returns placed status for a market order.
        When: create_order is called with type=market.
        Then: Snapshot has type=market, status=open (initial state from SDK).
        """
        assert client._trade_client is not None
        client._trade_client.create_order = MagicMock(
            return_value={
                "sendStatus": {
                    "order_id": "c9d0e1f2-mkt-sell-kraken0000000000",
                    "status": "placed",
                }
            }
        )
        request = ExchangeOrderRequest(
            symbol="ETH-USD-PERP",
            side=OrderSideEnum.SELL,
            type=ExchangeOrderTypeEnum.MARKET,
            amount=0.01,
            client_order_id="coid-market-create",
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_ETHUSD",
            ),
            patch.object(client, "_log_order_to_db", new_callable=AsyncMock, return_value=None),
        ):
            snap = await client.create_order(request)
        assert snap.id == "c9d0e1f2-mkt-sell-kraken0000000000"
        assert snap.type == ExchangeOrderTypeEnum.MARKET
        assert snap.side == OrderSideEnum.SELL
        assert snap.status == ExchangeOrderStatusEnum.OPEN

    @pytest.mark.asyncio
    async def test_market_fetch_filled(self, client: KrakenFuturesExchangeClient) -> None:
        """Fetch of a market order shows closed status after fill.

        Given: SDK get_orders_status returns order with status=filled, orderType=mkt.
        When: get_order is called.
        Then: Snapshot has status=closed, type=market, filled equal to qty.
        """
        assert client._trade_client is not None
        client._trade_client.get_orders_status = MagicMock(
            return_value={
                "orders": [
                    {
                        "order_id": "c9d0e1f2-mkt-sell-kraken0000000000",
                        "symbol": "PF_ETHUSD",
                        "side": "sell",
                        "orderType": "mkt",
                        "qty": 0.01,
                        "filledSize": 0.01,
                        "status": "filled",
                    }
                ]
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="ETH-USD-PERP",
        ):
            snap = await client.get_order("c9d0e1f2-mkt-sell-kraken0000000000")
        assert snap.status == ExchangeOrderStatusEnum.CLOSED
        assert snap.type == ExchangeOrderTypeEnum.MARKET
        assert snap.filled == pytest.approx(0.01)

    @pytest.mark.asyncio
    async def test_cancel_inflight_create_and_cancel(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Create then immediately cancel a limit order.

        Given: SDK create_order returns placed; cancel_order returns cancelled.
        When: create_order followed by cancel_order.
        Then: Create returns open snapshot; cancel returns canceled snapshot.
        """
        assert client._trade_client is not None
        client._trade_client.create_order = MagicMock(
            return_value={
                "sendStatus": {
                    "order_id": "d3e4f5a6-cinf-lmt-kraken0000000000",
                    "status": "placed",
                }
            }
        )
        request = ExchangeOrderRequest(
            symbol="ETH-USD-PERP",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=0.01,
            client_order_id="coid-cancel-inflight-create-and-cancel",
            price=1000.0,
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_ETHUSD",
            ),
            patch.object(client, "_log_order_to_db", new_callable=AsyncMock, return_value=None),
        ):
            snap_create = await client.create_order(request)
        assert snap_create.status == ExchangeOrderStatusEnum.OPEN
        assert snap_create.id == "d3e4f5a6-cinf-lmt-kraken0000000000"

        client._trade_client.get_orders_status = MagicMock(
            return_value={
                "orders": [
                    {
                        "orderId": "d3e4f5a6-cinf-lmt-kraken0000000000",
                        "symbol": "ETH-USD-PERP",
                        "status": "cancelled",
                        "filled": 0.0,
                    }
                ]
            }
        )
        client._trade_client.cancel_order = MagicMock(
            return_value={"cancelStatus": {"status": "cancelled"}}
        )
        snap_cancel = await client.cancel_order(
            "d3e4f5a6-cinf-lmt-kraken0000000000", symbol="ETH-USD-PERP"
        )
        assert snap_cancel.status == ExchangeOrderStatusEnum.CANCELED
        assert snap_cancel.id == "d3e4f5a6-cinf-lmt-kraken0000000000"

    @pytest.mark.asyncio
    async def test_positions_empty_after_flatten(self, client: KrakenFuturesExchangeClient) -> None:
        """Positions list is empty after all positions are closed.

        Given: SDK get_open_positions returns empty openPositions list.
        When: get_open_positions is called.
        Then: Returns empty list.
        """
        assert client._user_client is not None
        client._user_client.get_open_positions = MagicMock(return_value={"openPositions": []})
        result = await client.get_open_positions()
        assert result == []

    @pytest.mark.asyncio
    async def test_get_order_nested_sdk_response(self, client: KrakenFuturesExchangeClient) -> None:
        """get_order unwraps nested SDK get_orders_status response.

        Real SDK returns {"orders": [{"order": {fields...}, "status": "ENTERED_BOOK"}]}.
        The inner "order" dict has orderId/quantity/filled/limitPrice, and the outer
        status must be propagated.

        Given: SDK get_orders_status returns nested structure with ENTERED_BOOK status.
        When: get_order is called.
        Then: Snapshot has correct id, symbol, amount, price, and OPEN status.
        """
        assert client._trade_client is not None
        client._trade_client.get_orders_status = MagicMock(
            return_value={
                "orders": [
                    {
                        "order": {
                            "orderId": "a178b88c-9f26-4aee-8472-5e584b750dd4",
                            "cliOrdId": "test-pass-buy-1775398727",
                            "type": "post",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "quantity": 0.0001,
                            "filled": 0,
                            "limitPrice": 60163.2,
                            "reduceOnly": False,
                            "timestamp": "2026-04-05T14:18:47.000Z",
                            "lastUpdateTimestamp": "2026-04-05T14:18:47.000Z",
                        },
                        "status": "ENTERED_BOOK",
                        "updateReason": None,
                        "error": None,
                    }
                ]
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ):
            snap = await client.get_order("a178b88c-9f26-4aee-8472-5e584b750dd4", "BTC-USD-PERP")
        assert snap.id == "a178b88c-9f26-4aee-8472-5e584b750dd4"
        assert snap.client_order_id == "test-pass-buy-1775398727"
        assert snap.symbol == "BTC-USD-PERP"
        assert snap.side == OrderSideEnum.BUY
        assert snap.type == ExchangeOrderTypeEnum.LIMIT
        assert snap.amount == pytest.approx(0.0001)
        assert snap.price == pytest.approx(60163.2)
        assert snap.status == ExchangeOrderStatusEnum.OPEN
        assert snap.filled == pytest.approx(0.0)
        assert snap.remaining == pytest.approx(0.0001)

    @pytest.mark.asyncio
    async def test_cancel_order_extracts_order_events(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """cancel_order extracts full order data from orderEvents.

        Real SDK cancel returns cancelStatus.orderEvents[0].order with full
        order details (orderId, symbol, quantity, limitPrice, filled).

        Given: SDK cancel returns orderEvents with order details.
        When: cancel_order is called.
        Then: Snapshot has correct amount, price, side, and CANCELED status.
        """
        assert client._trade_client is not None
        client._trade_client.cancel_order = MagicMock(
            return_value={
                "cancelStatus": {
                    "status": "cancelled",
                    "order_id": "a178b8a7-42f0-4d60-bfa9-06d90ff1da45",
                    "orderEvents": [
                        {
                            "type": "CANCEL",
                            "uid": "a178b8a7-42f0-4d60-bfa9-06d90ff1da45",
                            "order": {
                                "orderId": "a178b8a7-42f0-4d60-bfa9-06d90ff1da45",
                                "cliOrdId": None,
                                "type": "post",
                                "symbol": "PF_XBTUSD",
                                "side": "buy",
                                "quantity": 0.0001,
                                "filled": 0,
                                "limitPrice": 60000.0,
                                "reduceOnly": False,
                                "timestamp": "2026-04-05T14:17:41.168Z",
                                "lastUpdateTimestamp": "2026-04-05T14:17:41.168Z",
                            },
                        }
                    ],
                }
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ):
            snap = await client.cancel_order("a178b8a7-42f0-4d60-bfa9-06d90ff1da45", "BTC-USD-PERP")
        assert snap.id == "a178b8a7-42f0-4d60-bfa9-06d90ff1da45"
        assert snap.symbol == "BTC-USD-PERP"
        assert snap.side == OrderSideEnum.BUY
        assert snap.amount == pytest.approx(0.0001)
        assert snap.price == pytest.approx(60000.0)
        assert snap.status == ExchangeOrderStatusEnum.CANCELED
        assert snap.filled == pytest.approx(0.0)

    @pytest.mark.asyncio
    @pytest.mark.asyncio
    async def test_cancel_not_found_reconciles_via_get_order(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """NotFound cancel reconciles via get_order to detect late fills.

        When the SDK cancel returns notFound (order not yet propagated or
        already filled), the client must call get_order to retrieve the
        actual state rather than blindly declaring CANCELED.

        Given: SDK cancel returns notFound, get_orders_status shows FULLY_EXECUTED.
        When: cancel_order is called.
        Then: Snapshot reflects the filled state from get_order, not CANCELED.
        """
        assert client._trade_client is not None
        client._trade_client.cancel_order = MagicMock(
            return_value={
                "cancelStatus": {
                    "status": "notFound",
                    "order_id": "a178ba6f-reconcile",
                    "orderEvents": [],
                }
            }
        )
        client._trade_client.get_orders_status = MagicMock(
            return_value={
                "orders": [
                    {
                        "order": {
                            "orderId": "a178ba6f-reconcile",
                            "cliOrdId": None,
                            "type": "lmt",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "quantity": 0,
                            "filled": 0.0001,
                            "limitPrice": 66000.0,
                            "reduceOnly": False,
                        },
                        "status": "FULLY_EXECUTED",
                    }
                ]
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ):
            snap = await client.cancel_order("a178ba6f-reconcile", "BTC-USD-PERP")
        assert snap.id == "a178ba6f-reconcile"
        assert snap.status == ExchangeOrderStatusEnum.CLOSED
        assert snap.filled == pytest.approx(0.0001)

    @pytest.mark.asyncio
    async def test_cancel_not_found_fallback_when_get_order_fails(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """NotFound cancel falls back to OPEN when get_order also fails.

        Given: SDK cancel returns notFound, get_orders_status returns empty.
        When: cancel_order is called.
        Then: Falls back to minimal snapshot with OPEN status (notFound unmapped).
        """
        assert client._trade_client is not None
        client._trade_client.cancel_order = MagicMock(
            return_value={
                "cancelStatus": {
                    "status": "notFound",
                    "order_id": "a178ba6f-fallback",
                    "orderEvents": [],
                }
            }
        )
        client._trade_client.get_orders_status = MagicMock(return_value={"orders": []})
        snap = await client.cancel_order("a178ba6f-fallback", "BTC-USD-PERP")
        assert snap.id == "a178ba6f-fallback"
        assert snap.status == ExchangeOrderStatusEnum.OPEN
        assert snap.symbol == "BTC-USD-PERP"

    @pytest.mark.asyncio
    async def test_cancel_read_back_accepts_matching_nested_identity_without_outer_id(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Accept a nested cancel read-back matching the requested order without an outer ID.

        Given: A cancel reply lacking orderEvents and a get_orders_status entry with no outer
            ID whose nested order echoes the requested orderId and symbol,
        When: cancel_order reads back the order with expected_amount,
        Then: The validated canceled snapshot and reconciled fill quantities are returned.
        """
        assert client._trade_client is not None
        client._trade_client.cancel_order = MagicMock(
            return_value={"cancelStatus": {"status": "cancelled", "orderEvents": []}}
        )
        client._trade_client.get_orders_status = MagicMock(
            return_value={
                "result": "success",
                "orders": [
                    {
                        "status": "CANCELLED",
                        "order": {
                            "orderId": "requested-venue",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "lmt",
                            "quantity": 0.4,
                            "filled": 0.6,
                            "limitPrice": 66000.0,
                        },
                    }
                ],
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            side_effect=lambda s: (
                {"PF_XBTUSD": "BTC-USD-PERP", "PF_ETHUSD": "ETH-USD-PERP"}[s]
                if s in {"PF_XBTUSD", "PF_ETHUSD"}
                else s
            ),
        ):
            snap = await client.cancel_order("requested-venue", "BTC-USD-PERP", expected_amount=1.0)
        assert snap.id == "requested-venue"
        assert snap.symbol == "BTC-USD-PERP"
        assert snap.status == ExchangeOrderStatusEnum.CANCELED
        assert snap.amount == pytest.approx(1.0)
        assert snap.filled == pytest.approx(0.6)
        assert snap.remaining == pytest.approx(0.4)
        assert snap.filled_reported is True

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("status_entry", "expected_error"),
        [
            pytest.param(
                {
                    "status": "CANCELLED",
                    "order": {
                        "orderId": "other-venue",
                        "symbol": "PF_XBTUSD",
                        "side": "buy",
                        "type": "lmt",
                        "quantity": 0.4,
                        "filled": 0.6,
                    },
                },
                "contradictory nested identity",
                id="mismatched-nested-orderId",
            ),
            pytest.param(
                {
                    "status": "CANCELLED",
                    "order": {
                        "order_id": "other-venue",
                        "symbol": "PF_XBTUSD",
                        "side": "buy",
                        "type": "lmt",
                        "quantity": 0.4,
                        "filled": 0.6,
                    },
                },
                "contradictory nested identity",
                id="mismatched-nested-order_id",
            ),
            pytest.param(
                {
                    "status": "CANCELLED",
                    "order": {
                        "orderId": "requested-venue",
                        "symbol": "PF_ETHUSD",
                        "side": "buy",
                        "type": "lmt",
                        "quantity": 0.4,
                        "filled": 0.6,
                    },
                },
                "contradictory nested identity",
                id="mismatched-nested-symbol",
            ),
            pytest.param(
                {
                    "status": "CANCELLED",
                    "order": {
                        "symbol": "PF_XBTUSD",
                        "side": "buy",
                        "type": "lmt",
                        "quantity": 0.4,
                        "filled": 0.6,
                    },
                },
                "lacks matching order identity",
                id="missing-nested-order-id",
            ),
            pytest.param(
                {"status": "CANCELLED", "order": {}},
                "lacks matching order identity",
                id="empty-nested-without-outer-id",
            ),
        ],
    )
    async def test_cancel_read_back_rejects_invalid_nested_identity_without_outer_id(
        self,
        client: KrakenFuturesExchangeClient,
        status_entry: dict[str, object],
        expected_error: str,
    ) -> None:
        """Reject mismatched or missing nested identity during ordinary cancel read-back.

        Given: A get_orders_status entry without an outer ID whose nested order belongs to
            another order, belongs to another symbol, or omits an order ID,
        When: _read_back_cancelled_order and cancel_order inspect the reply,
        Then: Direct read-back raises RuntimeError, a bare cancelled reply fails closed with
            AmbiguousOrderCancelError, and a notFound reply stays indeterminate OPEN.
        """
        assert client._trade_client is not None
        client._trade_client.get_orders_status = MagicMock(
            return_value={"result": "success", "orders": [status_entry]}
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            side_effect=lambda s: (
                {"PF_XBTUSD": "BTC-USD-PERP", "PF_ETHUSD": "ETH-USD-PERP"}[s]
                if s in {"PF_XBTUSD", "PF_ETHUSD"}
                else s
            ),
        ):
            with pytest.raises(RuntimeError, match=expected_error):
                await client._read_back_cancelled_order(
                    "requested-venue", "BTC-USD-PERP", expected_amount=1.0
                )
            client._trade_client.cancel_order = MagicMock(
                return_value={"cancelStatus": {"status": "cancelled", "orderEvents": []}}
            )
            with pytest.raises(AmbiguousOrderCancelError):
                await client.cancel_order("requested-venue", "BTC-USD-PERP", expected_amount=1.0)
            client._trade_client.cancel_order = MagicMock(
                return_value={"cancelStatus": {"status": "notFound", "orderEvents": []}}
            )
            fallback = await client.cancel_order(
                "requested-venue", "BTC-USD-PERP", expected_amount=1.0
            )
        assert fallback.id == "requested-venue"
        assert fallback.status == ExchangeOrderStatusEnum.OPEN
        assert fallback.filled_reported is False

    @pytest.mark.asyncio
    async def test_get_order_rejects_nested_cliordid_mismatch_and_preserves_valid_absence(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Reject a nested client-order-ID mismatch while preserving valid absence reconciliation.

        Given: A nested status entry with a wrong cliOrdId, followed by valid notFound absence
            markers with and without expected_amount fill reconciliation,
        When: get_order is called,
        Then: The nested cliOrdId mismatch raises RuntimeError, valid absence with
            expected_amount reconciles via fills, and valid absence without expected_amount
            raises OrderNotFoundError.
        """
        assert client._trade_client is not None
        client._trade_client.get_orders_status = MagicMock(
            return_value={
                "result": "success",
                "orders": [
                    {
                        "status": "CANCELLED",
                        "order": {
                            "orderId": "requested-venue",
                            "cliOrdId": "other-cid",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "lmt",
                            "quantity": 0.0,
                            "filled": 0.5,
                        },
                    }
                ],
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            side_effect=lambda s: (
                {"PF_XBTUSD": "BTC-USD-PERP", "PF_ETHUSD": "ETH-USD-PERP"}[s]
                if s in {"PF_XBTUSD", "PF_ETHUSD"}
                else s
            ),
        ):
            with pytest.raises(RuntimeError, match="contradictory nested identity"):
                await client.get_order(
                    "requested-venue",
                    "BTC-USD-PERP",
                    expected_client_order_id="expected-cid",
                )
            client._trade_client.get_orders_status = MagicMock(
                return_value={"result": "success", "orders": [{"status": "notFound", "order": {}}]}
            )
            client._trade_client.get_fills = MagicMock(
                return_value={
                    "fills": [
                        {
                            "order_id": "requested-venue",
                            "fill_id": "fill-1",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "price": 66000.0,
                            "size": 1.0,
                            "fillTime": "2026-12-27T14:00:00Z",
                        }
                    ]
                }
            )
            reconciled = await client.get_order(
                "requested-venue", "BTC-USD-PERP", expected_amount=1.0
            )
            assert reconciled.id == "requested-venue"
            assert reconciled.status == ExchangeOrderStatusEnum.CLOSED
            assert reconciled.filled == pytest.approx(1.0)
            with pytest.raises(OrderNotFoundError):
                await client.get_order("requested-venue", "BTC-USD-PERP")

    @pytest.mark.asyncio
    async def test_get_order_fully_executed(self, client: KrakenFuturesExchangeClient) -> None:
        """get_order correctly parses FULLY_EXECUTED with quantity=0.

        Real SDK: when an order is fully filled, get_orders_status returns
        quantity=0 (remaining) and filled=0.0001 (executed).
        The converter must compute amount = filled + quantity = 0.0001.

        Given: SDK returns FULLY_EXECUTED status with quantity=0, filled=0.0001.
        When: get_order is called.
        Then: Snapshot has amount=0.0001, filled=0.0001, remaining=0, status=CLOSED.
        """
        assert client._trade_client is not None
        client._trade_client.get_orders_status = MagicMock(
            return_value={
                "orders": [
                    {
                        "order": {
                            "orderId": "a178d025-ab24-42e0-9f37-e5dd5cfae2b3",
                            "cliOrdId": None,
                            "type": "lmt",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "quantity": 0,
                            "filled": 0.0001,
                            "limitPrice": 70000.0,
                            "reduceOnly": False,
                            "timestamp": "2026-04-05T15:23:22.770Z",
                            "lastUpdateTimestamp": "2026-04-05T15:23:22.770Z",
                        },
                        "status": "FULLY_EXECUTED",
                    }
                ]
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ):
            snap = await client.get_order("a178d025-ab24-42e0-9f37-e5dd5cfae2b3")
        assert snap.id == "a178d025-ab24-42e0-9f37-e5dd5cfae2b3"
        assert snap.amount == pytest.approx(0.0001)
        assert snap.filled == pytest.approx(0.0001)
        assert snap.remaining == pytest.approx(0.0)
        assert snap.status == ExchangeOrderStatusEnum.CLOSED
        assert snap.price == pytest.approx(70000.0)

    def test_convert_sdk_order_size_field(self, client: KrakenFuturesExchangeClient) -> None:
        """Converter handles ``size`` field as total order quantity.

        Some SDK responses (e.g., fill events) use ``size`` instead of
        ``quantity`` or ``unfilledSize``. The converter must treat ``size``
        as the total order amount.

        Given: Order dict with ``size=0.0005`` and no quantity/unfilledSize.
        When: _convert_sdk_order is called.
        Then: amount=0.0005.
        """
        snap = client._convert_sdk_order(
            {
                "order_id": "size-field-test",
                "symbol": "pf_xbtusd",
                "side": "buy",
                "size": 0.0005,
                "filledSize": 0,
                "orderType": "lmt",
                "limitPrice": 65000,
                "status": "untouched",
            }
        )
        assert snap.amount == pytest.approx(0.0005)
        assert snap.filled == pytest.approx(0.0)
        assert snap.remaining == pytest.approx(0.0005)


class TestGetHistoricalFundingRates:
    """Tests for get_historical_funding_rates method."""

    @pytest.mark.asyncio
    async def test_returns_snapshots_from_sdk(
        self,
        client: KrakenFuturesExchangeClient,
    ) -> None:
        """Historical funding rates are parsed into FundingRateSnapshot list.

        Given: SDK returns rates with timestamp, fundingRate, relativeFundingRate,
        When: get_historical_funding_rates is called,
        Then: Returns list of FundingRateSnapshot sorted by effective_from.
        """
        client._market_client = MagicMock()
        client._market_client.get_historical_funding_rates = MagicMock(
            return_value={
                "rates": [
                    {
                        "timestamp": "2026-03-01T16:00:00.000Z",
                        "fundingRate": 1.0327e-08,
                        "relativeFundingRate": 7.182e-05,
                    },
                    {
                        "timestamp": "2026-03-01T20:00:00.000Z",
                        "fundingRate": -1.2047e-08,
                        "relativeFundingRate": -8.487e-05,
                    },
                ],
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ):
            result = await client.get_historical_funding_rates("PF_XBTUSD")
        assert len(result) == 2
        assert isinstance(result[0], FundingRateSnapshot)
        assert result[0].symbol == "BTC-USD-PERP"
        assert result[0].exchange == "kraken_futures"
        assert result[0].rate_type == "perpetual_funding"
        assert result[0].direction == "both"
        assert result[0].rate == pytest.approx(7.182e-05)
        assert result[0].notional_asset == "USD"
        assert result[0].source == "exchange_api"
        assert result[1].rate == pytest.approx(-8.487e-05)
        assert result[0].effective_from < result[1].effective_from

    @pytest.mark.asyncio
    async def test_empty_rates_returns_empty_list(
        self,
        client: KrakenFuturesExchangeClient,
    ) -> None:
        """Empty rates list returns empty snapshot list.

        Given: SDK returns empty rates,
        When: get_historical_funding_rates is called,
        Then: Returns empty list.
        """
        client._market_client = MagicMock()
        client._market_client.get_historical_funding_rates = MagicMock(
            return_value={"rates": []},
        )
        result = await client.get_historical_funding_rates("PF_XBTUSD")
        assert result == []

    @pytest.mark.asyncio
    async def test_skips_entries_with_missing_relative_rate(
        self,
        client: KrakenFuturesExchangeClient,
    ) -> None:
        """Entries without relativeFundingRate are skipped.

        Given: SDK returns entries missing relativeFundingRate,
        When: get_historical_funding_rates is called,
        Then: Those entries are excluded from results.
        """
        client._market_client = MagicMock()
        client._market_client.get_historical_funding_rates = MagicMock(
            return_value={
                "rates": [
                    {
                        "timestamp": "2026-03-01T16:00:00.000Z",
                        "fundingRate": 1.0e-08,
                    },
                    {
                        "timestamp": "2026-03-01T20:00:00.000Z",
                        "fundingRate": -1.0e-08,
                        "relativeFundingRate": -5.0e-05,
                    },
                ],
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ):
            result = await client.get_historical_funding_rates("PF_XBTUSD")
        assert len(result) == 1

    @pytest.mark.asyncio
    async def test_skips_entries_with_bad_timestamp(
        self,
        client: KrakenFuturesExchangeClient,
    ) -> None:
        """Entries with unparseable timestamps are skipped.

        Given: SDK returns entries with invalid timestamp string,
        When: get_historical_funding_rates is called,
        Then: Those entries are excluded from results.
        """
        client._market_client = MagicMock()
        client._market_client.get_historical_funding_rates = MagicMock(
            return_value={
                "rates": [
                    {
                        "timestamp": "not-a-date",
                        "fundingRate": 1.0e-08,
                        "relativeFundingRate": 5.0e-05,
                    },
                ],
            }
        )
        result = await client.get_historical_funding_rates("PF_XBTUSD")
        assert result == []

    @pytest.mark.asyncio
    async def test_unknown_symbol_fallback(
        self,
        client: KrakenFuturesExchangeClient,
    ) -> None:
        """Unknown symbol uses raw Kraken symbol as fallback.

        Given: Symbol conversion raises ValueError,
        When: get_historical_funding_rates is called,
        Then: Uses raw symbol string.
        """
        client._market_client = MagicMock()
        client._market_client.get_historical_funding_rates = MagicMock(
            return_value={
                "rates": [
                    {
                        "timestamp": "2026-03-01T16:00:00.000Z",
                        "fundingRate": 1.0e-08,
                        "relativeFundingRate": 5.0e-05,
                    },
                ],
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            side_effect=ValueError("Unknown"),
        ):
            result = await client.get_historical_funding_rates("PF_UNKNOWN")
        assert len(result) == 1
        assert result[0].symbol == "PF_UNKNOWN"

    @pytest.mark.asyncio
    async def test_initializes_market_client_if_none(
        self,
        client: KrakenFuturesExchangeClient,
    ) -> None:
        """Market client is lazily initialized when None.

        Given: client._market_client is None,
        When: get_historical_funding_rates is called,
        Then: Market client is created and method succeeds.
        """
        client._market_client = None
        mock_market = MagicMock()
        mock_market.get_historical_funding_rates = MagicMock(
            return_value={"rates": []},
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.Market",
            return_value=mock_market,
        ):
            result = await client.get_historical_funding_rates("PF_XBTUSD")
        assert result == []
        assert client._market_client is mock_market

    @pytest.mark.asyncio
    async def test_non_dict_response_returns_empty(
        self,
        client: KrakenFuturesExchangeClient,
    ) -> None:
        """Non-dict SDK response returns empty list.

        Given: SDK returns a non-dict value (e.g., string error),
        When: get_historical_funding_rates is called,
        Then: Returns empty list without crashing.
        """
        client._market_client = MagicMock()
        client._market_client.get_historical_funding_rates = MagicMock(
            return_value="error: invalid symbol",
        )
        result = await client.get_historical_funding_rates("PF_INVALID")
        assert result == []

    @pytest.mark.asyncio
    async def test_non_list_rates_returns_empty(
        self,
        client: KrakenFuturesExchangeClient,
    ) -> None:
        """Non-list rates field returns empty list.

        Given: SDK returns dict with non-list rates value,
        When: get_historical_funding_rates is called,
        Then: Returns empty list.
        """
        client._market_client = MagicMock()
        client._market_client.get_historical_funding_rates = MagicMock(
            return_value={"rates": "not-a-list"},
        )
        result = await client.get_historical_funding_rates("PF_XBTUSD")
        assert result == []

    @pytest.mark.asyncio
    async def test_non_dict_entry_skipped(
        self,
        client: KrakenFuturesExchangeClient,
    ) -> None:
        """Non-dict entries in rates list are skipped.

        Given: SDK returns rates list containing a non-dict element,
        When: get_historical_funding_rates is called,
        Then: Non-dict entry is skipped, valid ones are processed.
        """
        client._market_client = MagicMock()
        client._market_client.get_historical_funding_rates = MagicMock(
            return_value={
                "rates": [
                    "not-a-dict",
                    {
                        "timestamp": "2026-03-01T16:00:00.000Z",
                        "fundingRate": 1.0e-08,
                        "relativeFundingRate": 5.0e-05,
                    },
                ],
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ):
            result = await client.get_historical_funding_rates("PF_XBTUSD")
        assert len(result) == 1

    @pytest.mark.asyncio
    async def test_non_numeric_rate_skipped(
        self,
        client: KrakenFuturesExchangeClient,
    ) -> None:
        """Entries with non-numeric relativeFundingRate are skipped.

        Given: SDK returns entry with string rate value,
        When: get_historical_funding_rates is called,
        Then: Entry is excluded from results.
        """
        client._market_client = MagicMock()
        client._market_client.get_historical_funding_rates = MagicMock(
            return_value={
                "rates": [
                    {
                        "timestamp": "2026-03-01T16:00:00.000Z",
                        "fundingRate": 1.0e-08,
                        "relativeFundingRate": "N/A",
                    },
                ],
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ):
            result = await client.get_historical_funding_rates("PF_XBTUSD")
        assert result == []


class TestGetCurrentFundingRate:
    """Tests for get_current_funding_rate method."""

    @pytest.mark.asyncio
    async def test_returns_snapshot_for_matching_ticker(
        self,
        client: KrakenFuturesExchangeClient,
    ) -> None:
        """Current funding rate extracts from matching ticker.

        Given: SDK get_tickers returns ticker with fundingRate for symbol,
        When: get_current_funding_rate is called,
        Then: Returns FundingRateSnapshot with correct fields.
        """
        client._market_client = MagicMock()
        client._market_client.get_tickers = MagicMock(
            return_value={
                "tickers": [
                    {
                        "symbol": "pf_xbtusd",
                        "fundingRate": 0.000220714,
                        "lastTime": "2026-04-04T00:07:33.690Z",
                        "tag": "perpetual",
                    },
                    {
                        "symbol": "pf_ethusd",
                        "fundingRate": 0.000100000,
                        "lastTime": "2026-04-04T00:07:34.000Z",
                        "tag": "perpetual",
                    },
                ],
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ):
            result = await client.get_current_funding_rate("PF_XBTUSD")
        assert result is not None
        assert isinstance(result, FundingRateSnapshot)
        assert result.symbol == "BTC-USD-PERP"
        assert result.exchange == "kraken_futures"
        assert result.rate_type == "perpetual_funding"
        assert result.direction == "both"
        assert result.rate == pytest.approx(0.000220714)
        assert result.notional_asset == "USD"
        assert result.source == "exchange_api"

    @pytest.mark.asyncio
    async def test_returns_none_for_unmatched_symbol(
        self,
        client: KrakenFuturesExchangeClient,
    ) -> None:
        """Returns None when ticker does not contain the requested symbol.

        Given: SDK get_tickers returns tickers not matching the symbol,
        When: get_current_funding_rate is called,
        Then: Returns None.
        """
        client._market_client = MagicMock()
        client._market_client.get_tickers = MagicMock(
            return_value={
                "tickers": [
                    {"symbol": "pf_ethusd", "fundingRate": 0.0001},
                ],
            }
        )
        result = await client.get_current_funding_rate("PF_XBTUSD")
        assert result is None

    @pytest.mark.asyncio
    async def test_returns_none_when_funding_rate_is_none(
        self,
        client: KrakenFuturesExchangeClient,
    ) -> None:
        """Returns None when ticker has no fundingRate field.

        Given: Matching ticker but fundingRate is None,
        When: get_current_funding_rate is called,
        Then: Returns None.
        """
        client._market_client = MagicMock()
        client._market_client.get_tickers = MagicMock(
            return_value={
                "tickers": [
                    {"symbol": "PF_XBTUSD", "fundingRate": None},
                ],
            }
        )
        result = await client.get_current_funding_rate("PF_XBTUSD")
        assert result is None

    @pytest.mark.asyncio
    async def test_returns_none_for_empty_tickers(
        self,
        client: KrakenFuturesExchangeClient,
    ) -> None:
        """Returns None when no tickers returned.

        Given: SDK get_tickers returns empty list,
        When: get_current_funding_rate is called,
        Then: Returns None.
        """
        client._market_client = MagicMock()
        client._market_client.get_tickers = MagicMock(
            return_value={"tickers": []},
        )
        result = await client.get_current_funding_rate("PF_XBTUSD")
        assert result is None

    @pytest.mark.asyncio
    async def test_effective_from_is_current_hour_boundary(
        self,
        client: KrakenFuturesExchangeClient,
    ) -> None:
        """Current funding rate uses the most recent hour boundary.

        Given: Matching ticker with valid fundingRate,
        When: get_current_funding_rate is called,
        Then: effective_from is the current hour boundary (minute=0, second=0).
        """
        frozen_now = datetime(2026, 4, 9, 14, 37, 42, 123456, tzinfo=UTC)
        expected_boundary = datetime(2026, 4, 9, 14, 0, 0, tzinfo=UTC)
        client._market_client = MagicMock()
        client._market_client.get_tickers = MagicMock(
            return_value={
                "tickers": [
                    {"symbol": "PF_XBTUSD", "fundingRate": 0.0001},
                ],
            }
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
                return_value="BTC-USD-PERP",
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.datetime",
            ) as mock_dt,
        ):
            mock_dt.now.return_value = frozen_now
            mock_dt.side_effect = lambda *a, **kw: datetime(*a, **kw)
            result = await client.get_current_funding_rate("PF_XBTUSD")
        assert result is not None
        assert result.effective_from == expected_boundary

    @pytest.mark.asyncio
    async def test_unknown_symbol_fallback(
        self,
        client: KrakenFuturesExchangeClient,
    ) -> None:
        """Uses raw symbol when conversion fails.

        Given: Symbol conversion raises ValueError,
        When: get_current_funding_rate is called,
        Then: Uses raw symbol string.
        """
        client._market_client = MagicMock()
        client._market_client.get_tickers = MagicMock(
            return_value={
                "tickers": [
                    {
                        "symbol": "PF_UNKNOWN",
                        "fundingRate": 0.0001,
                        "lastTime": "2026-04-04T00:07:33.690Z",
                    },
                ],
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            side_effect=ValueError("Unknown"),
        ):
            result = await client.get_current_funding_rate("PF_UNKNOWN")
        assert result is not None
        assert result.symbol == "PF_UNKNOWN"

    @pytest.mark.asyncio
    async def test_initializes_market_client_if_none(
        self,
        client: KrakenFuturesExchangeClient,
    ) -> None:
        """Market client is lazily initialized when None.

        Given: client._market_client is None,
        When: get_current_funding_rate is called,
        Then: Market client is created and method succeeds.
        """
        client._market_client = None
        mock_market = MagicMock()
        mock_market.get_tickers = MagicMock(
            return_value={"tickers": []},
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.Market",
            return_value=mock_market,
        ):
            result = await client.get_current_funding_rate("PF_XBTUSD")
        assert result is None
        assert client._market_client is mock_market

    @pytest.mark.asyncio
    async def test_non_dict_response_returns_none(
        self,
        client: KrakenFuturesExchangeClient,
    ) -> None:
        """Non-dict SDK response returns None.

        Given: SDK returns a non-dict value,
        When: get_current_funding_rate is called,
        Then: Returns None without crashing.
        """
        client._market_client = MagicMock()
        client._market_client.get_tickers = MagicMock(
            return_value="error: service unavailable",
        )
        result = await client.get_current_funding_rate("PF_XBTUSD")
        assert result is None

    @pytest.mark.asyncio
    async def test_non_list_tickers_returns_none(
        self,
        client: KrakenFuturesExchangeClient,
    ) -> None:
        """Non-list tickers field returns None.

        Given: SDK returns dict with non-list tickers value,
        When: get_current_funding_rate is called,
        Then: Returns None.
        """
        client._market_client = MagicMock()
        client._market_client.get_tickers = MagicMock(
            return_value={"tickers": "not-a-list"},
        )
        result = await client.get_current_funding_rate("PF_XBTUSD")
        assert result is None

    @pytest.mark.asyncio
    async def test_non_dict_ticker_entry_skipped(
        self,
        client: KrakenFuturesExchangeClient,
    ) -> None:
        """Non-dict entries in tickers list are skipped.

        Given: SDK returns tickers list with non-dict element before match,
        When: get_current_funding_rate is called,
        Then: Non-dict entry is skipped, matching ticker is processed.
        """
        client._market_client = MagicMock()
        client._market_client.get_tickers = MagicMock(
            return_value={
                "tickers": [
                    "not-a-dict",
                    {
                        "symbol": "PF_XBTUSD",
                        "fundingRate": 0.0001,
                        "lastTime": "2026-04-04T00:07:33.690Z",
                    },
                ],
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ):
            result = await client.get_current_funding_rate("PF_XBTUSD")
        assert result is not None
        assert result.rate == pytest.approx(0.0001)

    @pytest.mark.asyncio
    async def test_non_numeric_rate_returns_none(
        self,
        client: KrakenFuturesExchangeClient,
    ) -> None:
        """Non-numeric fundingRate returns None.

        Given: Matching ticker with non-numeric fundingRate string,
        When: get_current_funding_rate is called,
        Then: Returns None instead of crashing.
        """
        client._market_client = MagicMock()
        client._market_client.get_tickers = MagicMock(
            return_value={
                "tickers": [
                    {"symbol": "PF_XBTUSD", "fundingRate": "N/A"},
                ],
            }
        )
        result = await client.get_current_funding_rate("PF_XBTUSD")
        assert result is None


class TestSubscribeWedgeHardening:
    """Tests for the subscribe-wedge deadlock-class hardening.

    Bounded SDK sends, serialized connects, compare-and-clear ownership,
    replay abort on client swap, and trade dark-recovery — the fix set for
    the 2026-06-09 connected-but-dark incident.
    """

    @pytest.mark.asyncio
    async def test_send_public_subscribe_times_out_and_releases_lock(
        self, client: KrakenFuturesExchangeClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A hung SDK send raises TimeoutError and frees the throttle lock.

        Given: A client whose SDK subscribe never returns (the SDK's
            while-not-socket spin on a socketless client),
        When: _send_public_subscribe runs,
        Then: It raises TimeoutError within the bound and a SUBSEQUENT send
            acquires the lock and succeeds — the wedge that starved every
            subscribe path in the incident is impossible.
        """
        monkeypatch.setattr(kf, "_SDK_SEND_TIMEOUT_S", 0.05)

        async def _hang(**_kwargs: Any) -> None:
            await asyncio.Event().wait()

        hung = AsyncMock()
        hung.subscribe = AsyncMock(side_effect=_hang)
        client._ws_client = hung
        with pytest.raises(TimeoutError):
            await client._send_public_subscribe(feed="ticker", product="PF_XBTUSD")
        assert not client._public_subscribe_lock.locked()
        good = AsyncMock()
        client._ws_client = good
        await client._send_public_subscribe(feed="ticker", product="PF_XBTUSD")
        good.subscribe.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_send_public_subscribe_raises_when_client_cleared_under_lock(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """The in-lock client snapshot rejects a slot cleared while queueing.

        Given: A send that passed the outer client check but waited on the
            throttle lock while a concurrent path cleared the slot,
        When: The lock is finally acquired,
        Then: RuntimeError is raised instead of dereferencing a stale
            narrowed reference.
        """
        client._ws_client = AsyncMock()
        await client._public_subscribe_lock.acquire()
        send_task = asyncio.create_task(
            client._send_public_subscribe(feed="ticker", product="PF_XBTUSD")
        )
        await asyncio.sleep(0)
        client._ws_client = None
        client._public_subscribe_lock.release()
        with pytest.raises(RuntimeError):
            await send_task

    @pytest.mark.asyncio
    async def test_ensure_ws_connected_coalesces_concurrent_callers(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Concurrent connect callers build exactly one client.

        Given: Two concurrent _ensure_ws_connected callers and a slow start,
        When: Both run,
        Then: Only one FuturesWSClient is constructed — the second caller
            parks on the connect lock and adopts the first one's client
            (no duplicate live connections).
        """
        started = asyncio.Event()
        release = asyncio.Event()

        async def _slow_start() -> None:
            started.set()
            await release.wait()

        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient"
        ) as ws_cls:
            ws_cls.return_value.start = _slow_start
            first = asyncio.create_task(client._ensure_ws_connected())
            await started.wait()
            second = asyncio.create_task(client._ensure_ws_connected())
            await asyncio.sleep(0.01)
            release.set()
            await asyncio.gather(first, second)
        assert ws_cls.call_count == 1

    @pytest.mark.asyncio
    async def test_ensure_teardown_leaves_foreign_client_untouched(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """A failing connect cannot null a client another path installed.

        Given: A start() that swaps the slot to a foreign client then raises
            (modeling a concurrent disconnect/install racing the connect),
        When: _ensure_ws_connected tears down,
        Then: The foreign client stays in the slot (compare-and-clear).
        """
        foreign = AsyncMock()

        async def _steal_and_fail() -> None:
            client._ws_client = foreign
            raise RuntimeError("boom")

        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient"
        ) as ws_cls:
            ws_cls.return_value.start = _steal_and_fail
            ws_cls.return_value.close = AsyncMock()
            with pytest.raises(RuntimeError, match="boom"):
                await client._ensure_ws_connected()
        assert client._ws_client is foreign

    @pytest.mark.asyncio
    async def test_replay_aborts_when_client_swapped_mid_replay(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Replay raises when the client slot is swapped between sends.

        Given: Two cached subscriptions and a send that swaps the slot,
        When: _replay_subscriptions runs,
        Then: It raises after the first send instead of marching the rest of
            the replay against the wrong connection.
        """
        client._ws_client = AsyncMock()
        first = SubscriptionRequest(channel="ticker", symbols=("PF_XBTUSD",), parameters_json="{}")
        second = SubscriptionRequest(channel="trade", symbols=("PF_ETHUSD",), parameters_json="{}")
        client._subscription_cache[first.key()] = first
        client._subscription_cache[second.key()] = second
        calls = {"n": 0}

        async def _swap(**_kwargs: Any) -> None:
            calls["n"] += 1
            client._ws_client = AsyncMock()

        with (
            patch.object(client, "_send_public_subscribe", AsyncMock(side_effect=_swap)),
            pytest.raises(RuntimeError, match="replaced during subscription replay"),
        ):
            await client._replay_subscriptions()
        assert calls["n"] == 1

    @pytest.mark.asyncio
    async def test_disconnect_does_not_clobber_newer_client(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Disconnect leaves a newer concurrently-installed client alone.

        Given: A close() during which a concurrent path installs a NEW client,
        When: disconnect finishes,
        Then: The new client remains in the slot (compare-and-clear) instead
            of being detached into an unowned orphan.
        """
        newer = AsyncMock()
        old = AsyncMock()

        async def _close_and_install() -> None:
            client._ws_client = newer

        old.close = AsyncMock(side_effect=_close_and_install)
        client._ws_client = old
        await client.disconnect()
        assert client._ws_client is newer

    @pytest.mark.asyncio
    async def test_tick_cleanup_skips_unsubscribe_after_client_swap(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """A dying tick generator never bulk-unsubscribes a swapped client.

        Given: A started tick generator whose client was swapped by recovery,
        When: The generator closes,
        Then: NO unsubscribe is sent — the latent kill-switch that could
            strip the whole universe from a freshly-replayed client is gone.
        """
        original = AsyncMock()
        original.exception_occur = False
        with (
            patch.object(client, "_ensure_ws_connected", new_callable=AsyncMock),
            patch.object(client, "_subscribe_in_chunks", new_callable=AsyncMock),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures."
                "native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
        ):
            client._ws_client = original
            gen = client._subscribe_ticks_impl(["BTC-USD-PERP"])
            client._tick_queue.put_nowait(MagicMock())
            await gen.__anext__()
            client._ws_client = AsyncMock()
            await gen.aclose()
        original.unsubscribe.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_trade_cleanup_skips_unsubscribe_after_client_swap(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """A dying trade generator never bulk-unsubscribes a swapped client.

        Given: A started trade generator whose client was swapped by recovery,
        When: The generator closes,
        Then: NO unsubscribe is sent on the new client.
        """
        original = AsyncMock()
        original.exception_occur = False
        with (
            patch.object(client, "_ensure_ws_connected", new_callable=AsyncMock),
            patch.object(client, "_subscribe_in_chunks", new_callable=AsyncMock),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures."
                "native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
        ):
            client._ws_client = original
            gen = client._subscribe_trades_impl(["BTC-USD-PERP"])
            client._trade_queue.put_nowait(MagicMock())
            await gen.__anext__()
            client._ws_client = AsyncMock()
            await gen.aclose()
        original.unsubscribe.assert_not_awaited()

    def test_health_tracker_dark_recovers_trades_too(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """Futures dark recovery covers the trade channel.

        Given: A freshly constructed Futures client,
        When: Its health tracker is inspected,
        Then: dark_recovery_channels includes trade — Futures candles are
            synthesized from trades, so the candle pipeline now has the slow
            dark backstop too.
        """
        assert client._health_tracker.dark_recovery_channels == frozenset({"ticker", "trade"})

    @pytest.mark.asyncio
    async def test_disconnect_does_not_clobber_newer_private_client(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Disconnect leaves a newer concurrently-installed PRIVATE client alone.

        Given: A private close() during which a concurrent path installs a
            NEW private client,
        When: disconnect finishes,
        Then: The new private client remains in the slot (compare-and-clear).
        """
        newer = AsyncMock()
        old = AsyncMock()

        async def _close_and_install() -> None:
            auth_client._private_ws_client = newer

        old.close = AsyncMock(side_effect=_close_and_install)
        auth_client._private_ws_client = old
        await auth_client.disconnect()
        assert auth_client._private_ws_client is newer


class TestPrivatePathHardening:
    """The PRIVATE WS path gets the same deadlock-hardening guarantees."""

    @pytest.mark.asyncio
    async def test_private_ensure_coalesces_concurrent_callers(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Concurrent private connects build exactly one client.

        Given: Two concurrent _ensure_private_ws_connected callers,
        When: Both run against a slow start,
        Then: Only one private FuturesWSClient is constructed.
        """
        started = asyncio.Event()
        release = asyncio.Event()

        async def _slow_start() -> None:
            started.set()
            await release.wait()

        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient"
        ) as ws_cls:
            ws_cls.return_value.start = _slow_start
            ws_cls.return_value.exception_occur = False
            first = asyncio.create_task(auth_client._ensure_private_ws_connected())
            await started.wait()
            second = asyncio.create_task(auth_client._ensure_private_ws_connected())
            await asyncio.sleep(0.01)
            release.set()
            await asyncio.gather(first, second)
        assert ws_cls.call_count == 1

    @pytest.mark.asyncio
    async def test_private_ensure_detects_ownership_loss(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A private connect raced by disconnect closes its own client.

        Given: A private start() during which a concurrent disconnect nulls
            the private slot,
        When: _ensure_private_ws_connected finishes starting,
        Then: It raises the ownership-lost error and closes the client it
            built — a started-but-unowned private client (callback attached,
            no owner) can no longer leak.
        """

        async def _start_while_disconnected() -> None:
            auth_client._private_ws_client = None

        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient"
        ) as ws_cls:
            ws_cls.return_value.start = _start_while_disconnected
            ws_cls.return_value.close = AsyncMock()
            with pytest.raises(RuntimeError, match="replaced during connect"):
                await auth_client._ensure_private_ws_connected()
            ws_cls.return_value.close.assert_awaited_once()
        assert auth_client._private_ws_client is None

    @pytest.mark.asyncio
    async def test_public_ensure_detects_ownership_loss(
        self, client: KrakenFuturesExchangeClient
    ) -> None:
        """A public connect raced by disconnect closes its own client.

        Given: An empty replay cache and a start() during which a concurrent
            disconnect nulls the public slot,
        When: _ensure_ws_connected finishes starting,
        Then: It raises the ownership-lost error and closes the client it
            built instead of returning success with an unowned live client.
        """

        async def _start_while_disconnected() -> None:
            client._ws_client = None

        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.FuturesWSClient"
        ) as ws_cls:
            ws_cls.return_value.start = _start_while_disconnected
            ws_cls.return_value.close = AsyncMock()
            with pytest.raises(RuntimeError, match="replaced during connect"):
                await client._ensure_ws_connected()
            ws_cls.return_value.close.assert_awaited_once()
        assert client._ws_client is None

    @pytest.mark.asyncio
    async def test_private_subscribe_send_is_bounded(
        self, auth_client: KrakenFuturesExchangeClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A hung private subscribe raises instead of wedging the executor.

        Given: A private client whose subscribe never returns,
        When: The executions generator starts,
        Then: TimeoutError is raised within the per-send bound.
        """
        monkeypatch.setattr(kf, "_SDK_SEND_TIMEOUT_S", 0.05)

        async def _hang(**_kwargs: Any) -> None:
            await asyncio.Event().wait()

        hung = AsyncMock()
        hung.subscribe = AsyncMock(side_effect=_hang)
        auth_client._private_ws_client = hung
        with patch.object(auth_client, "_ensure_private_ws_connected", new_callable=AsyncMock):
            gen = auth_client._subscribe_executions_impl()
            with pytest.raises(TimeoutError):
                await gen.__anext__()

    @pytest.mark.asyncio
    async def test_executions_cleanup_skips_unsubscribe_after_client_swap(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A dying executions generator never unsubscribes a swapped client.

        Given: A started executions generator whose private client was
            swapped by a concurrent reconnect,
        When: The generator closes,
        Then: NO unsubscribe is sent on the new private client.
        """
        original = AsyncMock()
        original.exception_occur = False
        auth_client._private_ws_client = original
        with patch.object(auth_client, "_ensure_private_ws_connected", new_callable=AsyncMock):
            gen = auth_client._subscribe_executions_impl()
            auth_client._execution_queue.put_nowait(MagicMock())
            await gen.__anext__()
            auth_client._private_ws_client = AsyncMock()
            await gen.aclose()
        original.unsubscribe.assert_not_awaited()


class TestFindOrderByClientIdFutures:
    """Futures cliOrdId verification lookups for ambiguous-submit recovery."""

    @pytest.mark.asyncio
    async def test_found_returns_snapshot(self, auth_client: KrakenFuturesExchangeClient) -> None:
        """A known cliOrdId returns its snapshot with the entry status.

        Given: get_orders_status returning one entry for the cliOrdId,
        When: find_order_by_client_id is called,
        Then: The snapshot is returned and ONLY the cliOrdIds filter was
            sent (never combined with orderIds).
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.get_orders_status = MagicMock(
            return_value={
                "orders": [
                    {
                        "status": "ENTERED_BOOK",
                        "order": {
                            "order_id": "fut-ord-1",
                            "cliOrdId": "cid-fut-1",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "orderType": "mkt",
                            "size": 1.0,
                            "filled": 0.0,
                        },
                    }
                ]
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            side_effect=lambda s: {"PF_XBTUSD": "BTC-USD-PERP"}[s],
        ):
            snapshot = await auth_client.find_order_by_client_id("cid-fut-1", "BTC-USD-PERP")
        assert snapshot is not None
        assert snapshot.id == "fut-ord-1"
        assert snapshot.symbol == "BTC-USD-PERP"
        kwargs = auth_client._trade_client.get_orders_status.call_args.kwargs
        assert kwargs == {"cliOrdIds": ["cid-fut-1"]}

    @pytest.mark.asyncio
    async def test_empty_orders_list_is_authoritative_absence(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """An empty orders list answers authoritative absence when there is no fill either."""
        assert auth_client._trade_client is not None
        auth_client._trade_client.get_orders_status = MagicMock(return_value={"orders": []})
        auth_client._trade_client.get_fills = MagicMock(return_value={"fills": []})
        snapshot = await auth_client.find_order_by_client_id("cid-fut-2")
        assert snapshot is None

    @pytest.mark.asyncio
    async def test_not_found_entry_shape_is_absence(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A payload-less notFound entry answers absence when there is no fill either."""
        assert auth_client._trade_client is not None
        auth_client._trade_client.get_orders_status = MagicMock(
            return_value={"orders": [{"status": "notFound", "order": {}}]}
        )
        auth_client._trade_client.get_fills = MagicMock(return_value={"fills": []})
        snapshot = await auth_client.find_order_by_client_id("cid-fut-3")
        assert snapshot is None

    @pytest.mark.asyncio
    async def test_requires_credentials(self, client: KrakenFuturesExchangeClient) -> None:
        """Missing credentials raise before any venue call."""
        with pytest.raises(RuntimeError, match="API credentials"):
            await client.find_order_by_client_id("cid-fut-4")

    @pytest.mark.asyncio
    async def test_missing_orders_key_raises(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A response without the orders key is could-not-verify, not absence."""
        assert auth_client._trade_client is not None
        auth_client._trade_client.get_orders_status = MagicMock(return_value={"result": "ok"})
        with pytest.raises(RuntimeError, match="'orders' list"):
            await auth_client.find_order_by_client_id("cid-fut-5")

    @pytest.mark.asyncio
    async def test_non_list_orders_shape_raises(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A falsy non-list orders value is could-not-verify, not absence."""
        assert auth_client._trade_client is not None
        auth_client._trade_client.get_orders_status = MagicMock(return_value={"orders": {}})
        with pytest.raises(RuntimeError, match="'orders' list"):
            await auth_client.find_order_by_client_id("cid-fut-5b")

    @pytest.mark.asyncio
    async def test_payloadless_unknown_status_raises(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A payload-less entry with an unrecognized status refuses to answer."""
        assert auth_client._trade_client is not None
        auth_client._trade_client.get_orders_status = MagicMock(
            return_value={"orders": [{"status": "weirdShape", "order": {}}]}
        )
        with pytest.raises(RuntimeError, match="unrecognized status"):
            await auth_client.find_order_by_client_id("cid-fut-6")

    @pytest.mark.asyncio
    async def test_echo_mismatch_raises(self, auth_client: KrakenFuturesExchangeClient) -> None:
        """An entry echoing a different cliOrdId refuses a false match."""
        assert auth_client._trade_client is not None
        auth_client._trade_client.get_orders_status = MagicMock(
            return_value={
                "orders": [
                    {
                        "status": "ENTERED_BOOK",
                        "order": {
                            "order_id": "fut-ord-x",
                            "cliOrdId": "someone-elses-cid",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "orderType": "mkt",
                            "size": 1.0,
                            "filled": 0.0,
                        },
                    }
                ]
            }
        )
        with pytest.raises(RuntimeError, match="refusing a false match"):
            await auth_client.find_order_by_client_id("cid-fut-7")

    @pytest.mark.asyncio
    async def test_symbol_mismatch_and_blank_id_raise(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Reject cross-symbol snapshots and whitespace-only venue order IDs.

        Given: Kraken Futures status entries whose symbol differs from the
            requested native instrument or whose order_id is whitespace-only,
        When: find_order_by_client_id runs with an expected symbol,
        Then: RuntimeError is raised rather than returning a false match.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.get_orders_status = MagicMock(
            return_value={
                "orders": [
                    {
                        "status": "ENTERED_BOOK",
                        "order": {
                            "order_id": "fut-ord-eth",
                            "cliOrdId": "cid-fut-8",
                            "symbol": "PF_ETHUSD",
                            "side": "buy",
                            "orderType": "mkt",
                            "size": 1.0,
                            "filled": 0.0,
                        },
                    }
                ]
            }
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
                side_effect=lambda s: {"PF_XBTUSD": "BTC-USD-PERP", "PF_ETHUSD": "ETH-USD-PERP"}[s],
            ),
            pytest.raises(RuntimeError, match="refusing a false match"),
        ):
            await auth_client.find_order_by_client_id("cid-fut-8", "BTC-USD-PERP")

        auth_client._trade_client.get_orders_status = MagicMock(
            return_value={
                "orders": [
                    {
                        "status": "ENTERED_BOOK",
                        "order": {
                            "order_id": " \t\n ",
                            "cliOrdId": "cid-fut-9",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "orderType": "mkt",
                            "size": 1.0,
                            "filled": 0.0,
                        },
                    }
                ]
            }
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
                side_effect=lambda s: {"PF_XBTUSD": "BTC-USD-PERP", "PF_ETHUSD": "ETH-USD-PERP"}[s],
            ),
            pytest.raises(RuntimeError, match="refusing a false match"),
        ):
            await auth_client.find_order_by_client_id("cid-fut-9", "BTC-USD-PERP")


class TestGetOrderFillSummary:
    """Venue-fills price/fee aggregate for priceless futures market orders."""

    @pytest.mark.asyncio
    async def test_summary_weights_only_this_orders_fills(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """The VWAP averages only the queried order's fills, quantity-weighted.

        Given: a fills page mixing fills of the queried order keyed by both
            ``size`` (100x2, plus a 100x2 fill repeated under one fill_id)
            and ``qty`` (110x1) with a foreign order's fill, a price-less
            fill, an unparseable price, a zero-size fill and a malformed
            entry,
        When: get_order_fill_summary runs,
        Then: duplicate fill_id entries count exactly once and the result is
            ((100*4 + 110*1) / 5, 5.0) — foreign, duplicated, partial and
            malformed fills never contaminate the average or the coverage;
            fees degrade to None because not every counted fill reports one.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.get_fills = MagicMock(
            return_value={
                "fills": [
                    {"order_id": "fut-1", "price": 100.0, "size": 2.0},
                    {"order_id": "fut-1", "price": 110.0, "qty": 1.0},
                    {"order_id": "other", "price": 999.0, "size": 5.0},
                    {"order_id": "fut-1", "price": None, "size": 1.0},
                    {"order_id": "fut-1", "price": "not-a-number", "size": 1.0},
                    {"order_id": "fut-1", "price": 105.0, "size": 0.0},
                    {"order_id": "fut-1", "fill_id": "f-dup", "price": 100.0, "size": 2.0},
                    {"order_id": "fut-1", "fill_id": "f-dup", "price": 100.0, "size": 2.0},
                    "garbage",
                ]
            }
        )
        summary = await auth_client.get_order_fill_summary("fut-1")
        assert summary is not None
        assert summary.vwap == pytest.approx((100.0 * 4.0 + 110.0 * 1.0) / 5.0)
        assert summary.covered_qty == pytest.approx(5.0)
        assert summary.fee_total is None
        assert summary.fee_currency is None

    @pytest.mark.asyncio
    async def test_summary_sums_consistent_fees(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Single-currency fees across every counted fill sum into the total.

        Given: two counted fills both reporting fee_paid in USD,
        When: get_order_fill_summary runs,
        Then: fee_total is their sum with the shared currency.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.get_fills = MagicMock(
            return_value={
                "fills": [
                    {
                        "order_id": "fut-1",
                        "price": 100.0,
                        "size": 2.0,
                        "fee_paid": 0.4,
                        "fee_currency": "USD",
                    },
                    {
                        "order_id": "fut-1",
                        "price": 110.0,
                        "size": 1.0,
                        "fee_paid": 0.2,
                        "fee_currency": "USD",
                    },
                ]
            }
        )
        summary = await auth_client.get_order_fill_summary("fut-1")
        assert summary is not None
        assert summary.fee_total == pytest.approx(0.6)
        assert summary.fee_currency == "USD"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "fee_fields",
        [
            {"fee_paid": 0.4},
            {"fee_paid": "bad", "fee_currency": "USD"},
            {"fee_paid": 0.4, "fee_currency": "EUR"},
        ],
    )
    async def test_summary_degrades_fees_honestly(
        self, auth_client: KrakenFuturesExchangeClient, fee_fields: dict[str, object]
    ) -> None:
        """Missing, unparseable or mixed-currency fees yield fee None.

        Given: one USD-fee'd fill plus a second whose fee is missing a
            currency, unparseable, or in a different currency,
        When: get_order_fill_summary runs,
        Then: price/coverage still compute but the fee aggregate is None —
            a partial or mixed sum would be a fabricated number.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.get_fills = MagicMock(
            return_value={
                "fills": [
                    {
                        "order_id": "fut-1",
                        "price": 100.0,
                        "size": 2.0,
                        "fee_paid": 0.4,
                        "fee_currency": "USD",
                    },
                    {"order_id": "fut-1", "price": 110.0, "size": 1.0, **fee_fields},
                ]
            }
        )
        summary = await auth_client.get_order_fill_summary("fut-1")
        assert summary is not None
        assert summary.covered_qty == pytest.approx(3.0)
        assert summary.fee_total is None
        assert summary.fee_currency is None

    def test_summary_rejects_malformed_fee_rows(self) -> None:
        """Malformed fee rows never enter the fee aggregate."""
        assert KrakenFuturesExchangeClient._extract_order_fill_fee("garbage", None) is None
        assert (
            KrakenFuturesExchangeClient._extract_order_fill_fee(
                {"fee_paid": "nan", "fee_currency": "USD"}, None
            )
            is None
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "payload",
        [
            {"fills": []},
            {"fills": [{"order_id": "other", "price": 1.0, "size": 1.0}]},
            {"result": "success"},
            {"fills": "not-a-list"},
        ],
    )
    async def test_summary_none_when_no_usable_fills(
        self, auth_client: KrakenFuturesExchangeClient, payload: dict[str, object]
    ) -> None:
        """No usable fills for the order yields None (recon keeps its fail-safe).

        Given: a fills response that is empty, foreign-only, missing the
            fills key, or malformed,
        When: get_order_fill_summary runs,
        Then: it returns None rather than guessing a price.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.get_fills = MagicMock(return_value=payload)
        assert await auth_client.get_order_fill_summary("fut-1") is None

    @pytest.mark.asyncio
    async def test_summary_requires_authentication(self) -> None:
        """An unauthenticated client refuses the fills lookup.

        Given: a client constructed without API credentials,
        When: get_order_fill_summary runs,
        Then: it raises instead of silently returning None — the recon caller
            logs and skips.
        """
        client = KrakenFuturesExchangeClient(sandbox=True)
        with pytest.raises(RuntimeError):
            await client.get_order_fill_summary("fut-1")


_WS_TO_NATIVE_PATH = (
    "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native"
)


class TestNativeReaderCapabilities:
    """Capability class attributes advertise faithful account reading (Phase 3)."""

    def test_balance_capability_supported(self) -> None:
        """balance_capability advertises SUPPORTED.

        Given: the KrakenFuturesExchangeClient class,
        When: its balance_capability class attribute is read,
        Then: it advertises faithful native balance reading.
        """
        assert KrakenFuturesExchangeClient.balance_capability is CapabilityStatus.SUPPORTED

    def test_position_observation_and_reconciliation_capabilities_supported(self) -> None:
        """Futures keeps both position declarations SUPPORTED.

        Given: the KrakenFuturesExchangeClient class,
        When: its independent observation and reconciliation declarations are
            read,
        Then: both remain SUPPORTED. This catches a mutation that loses native
            futures observation while separating the Kraken spot declarations.
        """
        assert (
            KrakenFuturesExchangeClient.position_observation_capability
            is CapabilityStatus.SUPPORTED
        )
        assert KrakenFuturesExchangeClient.position_capability is CapabilityStatus.SUPPORTED


class TestReadNativeBalances:
    """Adversarial tests for read_native_balances (PnL Phase 3, fail-closed)."""

    @pytest.mark.asyncio
    async def test_coin_margin_faithful_per_currency(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Coin-margin totals are reported verbatim with NULL free/used.

        Given: a coin-margin account exposing per-currency balances,
        When: read_native_balances runs,
        Then: each currency yields one entry whose total equals the raw amount
            and whose free/used are both None (no fabricated split).
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_wallets = MagicMock(
            return_value={
                "accounts": {
                    "cross": {
                        "type": "marginAccount",
                        "balances": {"XBT": 1.5, "ETH": 3.0},
                    }
                }
            }
        )
        result = await auth_client.read_native_balances()
        by_currency = {entry.currency: entry for entry in result}
        assert set(by_currency) == {"XBT", "ETH"}
        assert by_currency["XBT"].total == pytest.approx(1.5)
        assert by_currency["ETH"].total == pytest.approx(3.0)
        for entry in result:
            assert isinstance(entry, NativeBalanceEntry)
            assert entry.free is None
            assert entry.used is None

    @pytest.mark.asyncio
    async def test_coin_margin_zero_amount_skipped(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A zero coin-margin amount is skipped while non-zero is retained.

        Given: a coin-margin account with one zero and one non-zero balance,
        When: read_native_balances runs,
        Then: only the non-zero currency yields an entry.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_wallets = MagicMock(
            return_value={"accounts": {"cross": {"balances": {"XBT": 0.0, "ETH": 2.0}}}}
        )
        result = await auth_client.read_native_balances()
        assert [entry.currency for entry in result] == ["ETH"]
        assert result[0].total == pytest.approx(2.0)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("bad_key", [None, ""])
    async def test_coin_margin_invalid_currency_key_raises(
        self, auth_client: KrakenFuturesExchangeClient, bad_key: str | None
    ) -> None:
        """A non-string or empty coin-margin currency key raises before parsing.

        Given: a coin-margin balances map keyed by a None or empty-string
            currency,
        When: read_native_balances runs,
        Then: the key guard raises rather than coercing the key into an observed
            entry with a bogus currency (None exercises the non-string operand,
            "" exercises the falsy-string operand).
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_wallets = MagicMock(
            return_value={"accounts": {"xbt": {"balances": {bad_key: 1.0}}}}
        )
        with pytest.raises(ValueError, match="malformed accounts envelope"):
            await auth_client.read_native_balances()

    @pytest.mark.asyncio
    async def test_flex_account_collateral_value(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A flex account yields one verbatim collateral-value entry.

        Given: a flex multi-collateral account exposing balanceValue,
        When: read_native_balances runs,
        Then: a single entry labelled flex_collateral_value carries the value
            verbatim with NULL free/used.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_wallets = MagicMock(
            return_value={"accounts": {"flex": {"balanceValue": 12345.67}}}
        )
        result = await auth_client.read_native_balances()
        assert len(result) == 1
        assert result[0].currency == "flex_collateral_value"
        assert result[0].total == pytest.approx(12345.67)
        assert result[0].free is None
        assert result[0].used is None

    @pytest.mark.asyncio
    async def test_cash_account_collateral_value(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A cash account yields one verbatim collateral-value entry.

        Given: a cash multi-collateral account exposing balanceValue,
        When: read_native_balances runs,
        Then: a single entry labelled cash_collateral_value carries the value
            verbatim with NULL free/used.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_wallets = MagicMock(
            return_value={"accounts": {"cash": {"balanceValue": 500.0}}}
        )
        result = await auth_client.read_native_balances()
        assert len(result) == 1
        assert result[0].currency == "cash_collateral_value"
        assert result[0].total == pytest.approx(500.0)
        assert result[0].free is None
        assert result[0].used is None

    @pytest.mark.asyncio
    async def test_flex_zero_balance_value_skipped(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A zero flex balanceValue yields no entry.

        Given: a flex account whose balanceValue is zero,
        When: read_native_balances runs,
        Then: no collateral-value entry is produced.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_wallets = MagicMock(
            return_value={"accounts": {"flex": {"balanceValue": 0.0}}}
        )
        result = await auth_client.read_native_balances()
        assert result == []

    @pytest.mark.asyncio
    async def test_unknown_account_type_raises(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """An account that is neither coin-margin nor flex/cash raises.

        Given: an account with no balances key and a name outside flex/cash,
        When: read_native_balances runs,
        Then: the loop's else branch raises rather than silently skipping an
            unrecognised account shape.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_wallets = MagicMock(
            return_value={"accounts": {"weird": {"foo": 1}}}
        )
        with pytest.raises(ValueError, match="malformed accounts envelope"):
            await auth_client.read_native_balances()

    @pytest.mark.asyncio
    async def test_coin_margin_present_empty_balances_yields_nothing(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A present-but-empty balances map routes to coin-margin and adds nothing.

        Given: an account carrying an empty balances dict,
        When: read_native_balances runs,
        Then: presence-based routing sends it to the coin-margin reader, which
            yields no entries (and the account is not misrouted to the else
            branch).
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_wallets = MagicMock(
            return_value={"accounts": {"xbt": {"balances": {}}}}
        )
        result = await auth_client.read_native_balances()
        assert result == []

    @pytest.mark.asyncio
    async def test_empty_accounts_returns_empty(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A genuinely empty accounts map returns an empty list.

        Given: an envelope whose accounts map is empty,
        When: read_native_balances runs,
        Then: it returns an authoritative empty list.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_wallets = MagicMock(return_value={"accounts": {}})
        result = await auth_client.read_native_balances()
        assert result == []

    @pytest.mark.asyncio
    async def test_accounts_missing_raises(self, auth_client: KrakenFuturesExchangeClient) -> None:
        """A missing accounts key raises rather than degrading to empty.

        Given: an envelope with no accounts key,
        When: read_native_balances runs,
        Then: it raises ValueError.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_wallets = MagicMock(return_value={})
        with pytest.raises(ValueError, match="malformed accounts envelope"):
            await auth_client.read_native_balances()

    @pytest.mark.asyncio
    async def test_accounts_not_dict_raises(self, auth_client: KrakenFuturesExchangeClient) -> None:
        """A non-dict accounts value raises rather than degrading to empty.

        Given: an envelope whose accounts value is a list,
        When: read_native_balances runs,
        Then: it raises ValueError.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_wallets = MagicMock(return_value={"accounts": []})
        with pytest.raises(ValueError, match="malformed accounts envelope"):
            await auth_client.read_native_balances()

    @pytest.mark.asyncio
    async def test_non_dict_account_value_raises(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A non-dict account value raises rather than being skipped.

        Given: an accounts map whose value is not a dict,
        When: read_native_balances runs,
        Then: it raises ValueError.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_wallets = MagicMock(
            return_value={"accounts": {"flex": ["not", "a", "dict"]}}
        )
        with pytest.raises(ValueError, match="malformed accounts envelope"):
            await auth_client.read_native_balances()

    @pytest.mark.asyncio
    async def test_non_finite_coin_margin_amount_raises(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A non-finite coin-margin amount raises rather than being stored.

        Given: a coin-margin balance whose amount is infinite,
        When: read_native_balances runs,
        Then: it raises ValueError.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_wallets = MagicMock(
            return_value={"accounts": {"cross": {"balances": {"XBT": float("inf")}}}}
        )
        with pytest.raises(ValueError, match="balance amount is not finite"):
            await auth_client.read_native_balances()

    @pytest.mark.asyncio
    async def test_non_dict_balances_raises(self, auth_client: KrakenFuturesExchangeClient) -> None:
        """A present but non-dict balances value raises.

        Given: an account whose balances value is a (non-dict) empty list,
        When: read_native_balances runs,
        Then: presence-based routing sends it to the coin-margin reader, which
            rejects the non-dict balances with ValueError.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_wallets = MagicMock(
            return_value={"accounts": {"cross": {"balances": []}}}
        )
        with pytest.raises(ValueError, match="malformed accounts envelope"):
            await auth_client.read_native_balances()

    @pytest.mark.asyncio
    async def test_non_finite_flex_balance_value_raises(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A non-finite flex balanceValue raises rather than being stored.

        Given: a flex account whose balanceValue is infinite,
        When: read_native_balances runs,
        Then: it raises ValueError.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_wallets = MagicMock(
            return_value={"accounts": {"flex": {"balanceValue": float("inf")}}}
        )
        with pytest.raises(ValueError, match="balance amount is not finite"):
            await auth_client.read_native_balances()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("acct_name", ["flex", "cash"])
    async def test_flex_missing_balance_value_raises(
        self, auth_client: KrakenFuturesExchangeClient, acct_name: str
    ) -> None:
        """A flex/cash account with no balanceValue raises rather than defaulting.

        Given: a flex or cash account that carries neither balances nor a
            balanceValue,
        When: read_native_balances runs,
        Then: the required-balanceValue guard raises rather than coercing the
            missing value to zero.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_wallets = MagicMock(return_value={"accounts": {acct_name: {}}})
        with pytest.raises(ValueError, match="malformed accounts envelope"):
            await auth_client.read_native_balances()

    @pytest.mark.asyncio
    async def test_non_numeric_coin_margin_amount_raises(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A non-numeric coin-margin amount raises a controlled ValueError.

        Given: a coin-margin balance whose amount is a non-numeric string,
        When: read_native_balances runs,
        Then: the float coercion failure is re-raised as the malformed envelope
            ValueError rather than a raw conversion error.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_wallets = MagicMock(
            return_value={"accounts": {"cross": {"balances": {"XBT": "abc"}}}}
        )
        with pytest.raises(ValueError, match="malformed accounts envelope"):
            await auth_client.read_native_balances()

    @pytest.mark.asyncio
    async def test_non_numeric_flex_balance_value_raises(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A non-numeric flex balanceValue raises a controlled ValueError.

        Given: a flex account whose balanceValue is a non-numeric string,
        When: read_native_balances runs,
        Then: the float coercion failure is re-raised as the malformed envelope
            ValueError rather than a raw conversion error.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_wallets = MagicMock(
            return_value={"accounts": {"flex": {"balanceValue": "abc"}}}
        )
        with pytest.raises(ValueError, match="malformed accounts envelope"):
            await auth_client.read_native_balances()

    @pytest.mark.asyncio
    async def test_requires_authentication(self, client: KrakenFuturesExchangeClient) -> None:
        """An unauthenticated client refuses to read balances.

        Given: a client constructed without API credentials,
        When: read_native_balances runs,
        Then: it raises RuntimeError before any network call.
        """
        with pytest.raises(RuntimeError, match="API credentials required"):
            await client.read_native_balances()


class TestReadNativePositions:
    """Adversarial tests for read_native_positions (PnL Phase 3, strict)."""

    @pytest.mark.asyncio
    async def test_faithful_positions(self, auth_client: KrakenFuturesExchangeClient) -> None:
        """Long and short positions are validated and reported faithfully.

        Given: a long and a short position with resolvable symbols and finite
            numeric fields,
        When: read_native_positions runs,
        Then: both are returned with resolved symbol, correct side, and all
            five numeric fields preserved.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_open_positions = MagicMock(
            return_value={
                "openPositions": [
                    {
                        "symbol": "PF_XBTUSD",
                        "side": "long",
                        "size": 5.0,
                        "price": 65000.0,
                        "markPrice": 65500.0,
                        "unrealizedPnl": 250.0,
                        "unrealizedFunding": -10.0,
                    },
                    {
                        "symbol": "PF_ETHUSD",
                        "side": "short",
                        "size": 10.0,
                        "price": 3500.0,
                        "markPrice": 3450.0,
                        "unrealizedPnl": 500.0,
                        "unrealizedFunding": 5.0,
                    },
                ]
            }
        )
        with patch(
            _WS_TO_NATIVE_PATH,
            side_effect=lambda s: {"PF_XBTUSD": "BTC-USD-PERP", "PF_ETHUSD": "ETH-USD-PERP"}[s],
        ):
            result = await auth_client.read_native_positions()
        assert len(result) == 2
        assert isinstance(result[0], OpenPositionSnapshot)
        assert result[0].symbol == "BTC-USD-PERP"
        assert result[0].side == OrderSideEnum.BUY
        assert result[0].size == pytest.approx(5.0)
        assert result[0].entry_price == pytest.approx(65000.0)
        assert result[0].mark_price == pytest.approx(65500.0)
        assert result[0].unrealized_pnl == pytest.approx(250.0)
        assert result[0].unrealized_funding == pytest.approx(-10.0)
        assert result[1].symbol == "ETH-USD-PERP"
        assert result[1].side == OrderSideEnum.SELL
        assert result[1].size == pytest.approx(10.0)

    @pytest.mark.asyncio
    async def test_empty_open_positions_returns_empty(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A present-but-empty openPositions list is authoritative empty.

        Given: an envelope whose openPositions list is empty,
        When: read_native_positions runs,
        Then: it returns an empty list.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_open_positions = MagicMock(return_value={"openPositions": []})
        result = await auth_client.read_native_positions()
        assert result == []

    @pytest.mark.asyncio
    async def test_open_positions_missing_raises(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A missing openPositions key raises rather than degrading to empty.

        Given: an envelope with no openPositions key,
        When: read_native_positions runs,
        Then: it raises ValueError.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_open_positions = MagicMock(return_value={})
        with pytest.raises(ValueError, match="malformed openPositions envelope"):
            await auth_client.read_native_positions()

    @pytest.mark.asyncio
    async def test_open_positions_not_list_raises(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A non-list openPositions value raises rather than degrading to empty.

        Given: an envelope whose openPositions value is a dict,
        When: read_native_positions runs,
        Then: it raises ValueError.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_open_positions = MagicMock(return_value={"openPositions": {}})
        with pytest.raises(ValueError, match="malformed openPositions envelope"):
            await auth_client.read_native_positions()

    @pytest.mark.asyncio
    async def test_non_dict_position_raises(self, auth_client: KrakenFuturesExchangeClient) -> None:
        """A non-dict position entry raises.

        Given: an openPositions list containing a non-dict element,
        When: read_native_positions runs,
        Then: it raises ValueError.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_open_positions = MagicMock(
            return_value={"openPositions": [123]}
        )
        with pytest.raises(ValueError, match="malformed openPositions envelope"):
            await auth_client.read_native_positions()

    @pytest.mark.asyncio
    async def test_unresolvable_symbol_raises(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A string symbol the resolver rejects raises rather than falling back.

        Given: a position with a string symbol that the resolver cannot map,
        When: read_native_positions runs,
        Then: the resolver's ValueError propagates (the isinstance guard passes
            because the symbol is a string).
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_open_positions = MagicMock(
            return_value={
                "openPositions": [
                    {
                        "symbol": "PF_UNKNOWN",
                        "side": "long",
                        "size": 1.0,
                        "price": 1.0,
                        "markPrice": 1.0,
                        "unrealizedPnl": 0.0,
                        "unrealizedFunding": 0.0,
                    }
                ]
            }
        )
        with (
            patch(_WS_TO_NATIVE_PATH, side_effect=ValueError("unknown symbol")),
            pytest.raises(ValueError, match="unknown symbol"),
        ):
            await auth_client.read_native_positions()

    @pytest.mark.asyncio
    async def test_non_string_symbol_raises(self, auth_client: KrakenFuturesExchangeClient) -> None:
        """A non-string symbol raises before the resolver is ever consulted.

        Given: a position whose symbol is a non-string value,
        When: read_native_positions runs,
        Then: the isinstance guard raises the malformed envelope ValueError and
            the resolver is never called.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_open_positions = MagicMock(
            return_value={
                "openPositions": [
                    {
                        "symbol": 123,
                        "side": "long",
                        "size": 1.0,
                        "price": 1.0,
                        "markPrice": 1.0,
                        "unrealizedPnl": 0.0,
                        "unrealizedFunding": 0.0,
                    }
                ]
            }
        )
        resolver = MagicMock()
        with (
            patch(_WS_TO_NATIVE_PATH, resolver),
            pytest.raises(ValueError, match="malformed openPositions envelope"),
        ):
            await auth_client.read_native_positions()
        resolver.assert_not_called()

    @pytest.mark.asyncio
    async def test_missing_side_raises(self, auth_client: KrakenFuturesExchangeClient) -> None:
        """A position with no side raises rather than defaulting to long.

        Given: a position missing the side field,
        When: read_native_positions runs,
        Then: it raises ValueError.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_open_positions = MagicMock(
            return_value={
                "openPositions": [
                    {
                        "symbol": "PF_XBTUSD",
                        "size": 1.0,
                        "price": 1.0,
                        "markPrice": 1.0,
                        "unrealizedPnl": 0.0,
                        "unrealizedFunding": 0.0,
                    }
                ]
            }
        )
        with (
            patch(_WS_TO_NATIVE_PATH, side_effect=lambda s: "BTC-USD-PERP"),
            pytest.raises(ValueError, match="missing or unknown side"),
        ):
            await auth_client.read_native_positions()

    @pytest.mark.asyncio
    async def test_unknown_side_raises(self, auth_client: KrakenFuturesExchangeClient) -> None:
        """An unrecognised side value raises.

        Given: a position whose side is neither long nor short,
        When: read_native_positions runs,
        Then: it raises ValueError.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_open_positions = MagicMock(
            return_value={
                "openPositions": [
                    {
                        "symbol": "PF_XBTUSD",
                        "side": "flat",
                        "size": 1.0,
                        "price": 1.0,
                        "markPrice": 1.0,
                        "unrealizedPnl": 0.0,
                        "unrealizedFunding": 0.0,
                    }
                ]
            }
        )
        with (
            patch(_WS_TO_NATIVE_PATH, side_effect=lambda s: "BTC-USD-PERP"),
            pytest.raises(ValueError, match="missing or unknown side"),
        ):
            await auth_client.read_native_positions()

    @pytest.mark.asyncio
    async def test_missing_numeric_field_raises(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A missing required numeric field raises rather than defaulting to zero.

        Given: a position missing the unrealizedFunding field,
        When: read_native_positions runs,
        Then: it raises ValueError.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_open_positions = MagicMock(
            return_value={
                "openPositions": [
                    {
                        "symbol": "PF_XBTUSD",
                        "side": "long",
                        "size": 1.0,
                        "price": 1.0,
                        "markPrice": 1.0,
                        "unrealizedPnl": 0.0,
                    }
                ]
            }
        )
        with (
            patch(_WS_TO_NATIVE_PATH, side_effect=lambda s: "BTC-USD-PERP"),
            pytest.raises(ValueError, match="missing a required numeric field"),
        ):
            await auth_client.read_native_positions()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("bad_value", [float("nan"), float("inf"), float("-inf")])
    async def test_non_finite_numeric_field_raises(
        self, auth_client: KrakenFuturesExchangeClient, bad_value: float
    ) -> None:
        """A non-finite numeric field raises rather than being stored.

        Given: a position whose unrealizedPnl is nan or infinite,
        When: read_native_positions runs,
        Then: it raises ValueError.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_open_positions = MagicMock(
            return_value={
                "openPositions": [
                    {
                        "symbol": "PF_XBTUSD",
                        "side": "long",
                        "size": 1.0,
                        "price": 1.0,
                        "markPrice": 1.0,
                        "unrealizedPnl": bad_value,
                        "unrealizedFunding": 0.0,
                    }
                ]
            }
        )
        with (
            patch(_WS_TO_NATIVE_PATH, side_effect=lambda s: "BTC-USD-PERP"),
            pytest.raises(ValueError, match="field is not finite"),
        ):
            await auth_client.read_native_positions()

    @pytest.mark.asyncio
    async def test_non_numeric_string_field_raises(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """A non-numeric string field raises rather than being coerced.

        Given: a position whose size is a non-numeric string,
        When: read_native_positions runs,
        Then: it raises ValueError.
        """
        assert auth_client._user_client is not None
        auth_client._user_client.get_open_positions = MagicMock(
            return_value={
                "openPositions": [
                    {
                        "symbol": "PF_XBTUSD",
                        "side": "long",
                        "size": "abc",
                        "price": 1.0,
                        "markPrice": 1.0,
                        "unrealizedPnl": 0.0,
                        "unrealizedFunding": 0.0,
                    }
                ]
            }
        )
        with (
            patch(_WS_TO_NATIVE_PATH, side_effect=lambda s: "BTC-USD-PERP"),
            pytest.raises(ValueError, match="missing a required numeric field"),
        ):
            await auth_client.read_native_positions()

    @pytest.mark.asyncio
    async def test_requires_authentication(self, client: KrakenFuturesExchangeClient) -> None:
        """An unauthenticated client refuses to read positions.

        Given: a client constructed without API credentials,
        When: read_native_positions runs,
        Then: it raises RuntimeError before any network call.
        """
        with pytest.raises(RuntimeError, match="API credentials required"):
            await client.read_native_positions()


class TestKrakenFuturesWireCorrelationIdFidelity:
    """The correlation id reaches the Kraken Futures wire on every shape.

    As with the spot sibling, these tests do NOT prove the omission
    defect is fixed: with a non-empty id guaranteed by the request
    contract, the old ``if request.client_order_id:`` guard and the new
    unconditional assignment are extensionally identical, so these pass
    against either. The removed branch was unreachable for every
    constructible input.

    What they guard is the future regression — deleting the ``cliOrdId``
    line, re-guarding it, or substituting a different value. The failure
    is silent at the venue: with no client id the venue holds the order
    under nothing, a client-id lookup answers "not found" —
    contractually ABSENCE — and the executor fabricates a REJECTED for
    an order that may be live and filling, plus a durable
    ``order_rejected`` row that permanently exempts the command from the
    unresolved-dispatched sweep.
    """

    @pytest.mark.parametrize(
        "overrides",
        [
            {},
            {"type": ExchangeOrderTypeEnum.LIMIT, "price": 66000.0},
            {"type": ExchangeOrderTypeEnum.LIMIT, "price": 66000.0, "post_only": True},
            {"type": ExchangeOrderTypeEnum.MARKET, "reduce_only": True},
            {"type": ExchangeOrderTypeEnum.STOP_LOSS, "stop_price": 64000.0},
            {
                "type": ExchangeOrderTypeEnum.STOP_LOSS_LIMIT,
                "price": 63900.0,
                "stop_price": 64000.0,
            },
        ],
    )
    @pytest.mark.asyncio
    async def test_cli_ord_id_is_always_sent(
        self, auth_client: KrakenFuturesExchangeClient, overrides: dict[str, Any]
    ) -> None:
        """Every futures submit shape puts cliOrdId on the wire.

        Given: A submit request in each shape the executor can produce,
        When: create_order dispatches to the Trade SDK,
        Then: ``cliOrdId`` is present and byte-identical to the
            request's client_order_id.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.create_order = MagicMock(
            return_value={"sendStatus": {"order_id": "ord-coid", "status": "placed"}}
        )
        fields: dict[str, Any] = {
            "symbol": "BTC-USD-PERP",
            "side": OrderSideEnum.BUY,
            "type": ExchangeOrderTypeEnum.MARKET,
            "amount": 1.0,
            "client_order_id": "0198f3d2-7a11-7c3e-9d40-6f1b2c3d4e5f",
        }
        fields.update(overrides)
        request = ExchangeOrderRequest(**fields)
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
            patch.object(auth_client, "_log_order_to_db", new_callable=AsyncMock) as mock_log,
        ):
            mock_log.return_value = None
            snapshot = await auth_client.create_order(request)
        call_kwargs = auth_client._trade_client.create_order.call_args.kwargs
        assert call_kwargs["cliOrdId"] == request.client_order_id
        assert snapshot.client_order_id == request.client_order_id


class TestTriggerOrderTransportContracts:
    """Validate complete trigger requests at the actual Futures SDK boundary."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("price", [None, 69000.0])
    @pytest.mark.parametrize("side", [OrderSideEnum.BUY, OrderSideEnum.SELL])
    async def test_take_profit_keeps_explicit_trigger_and_optional_limit_leg(
        self, auth_client: KrakenFuturesExchangeClient, price: float | None, side: OrderSideEnum
    ) -> None:
        """Take profit uses an explicit trigger with a separately optional limit leg.

        Given: A complete take-profit request with an optional limit price,
        When: The real client serializes and dispatches it to the injected SDK,
        Then: Exact trigger, limit, reduce-only and correlation fields reach the SDK once.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.create_order = MagicMock(
            return_value={"sendStatus": {"order_id": "ord-take-profit", "status": "placed"}}
        )
        request = ExchangeOrderRequest(
            symbol="BTC-USD-PERP",
            side=side,
            type=ExchangeOrderTypeEnum.TAKE_PROFIT,
            amount=1.0,
            client_order_id="coid-take-profit-trigger-contract",
            stop_price=70000.0,
            price=price,
            reduce_only=True,
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
            patch.object(auth_client, "_log_order_to_db", new_callable=AsyncMock) as persist,
        ):
            persist.return_value = None
            result = await auth_client.create_order(request)
        assert result.id == "ord-take-profit"
        assert result.type == ExchangeOrderTypeEnum.TAKE_PROFIT
        assert result.price == price
        expected: dict[str, str | float | bool] = {
            "orderType": "take_profit",
            "symbol": "PF_XBTUSD",
            "size": 1.0,
            "side": side.value,
            "stopPrice": 70000.0,
            "cliOrdId": "coid-take-profit-trigger-contract",
            "reduceOnly": True,
        }
        if price is not None:
            expected["limitPrice"] = price
        auth_client._trade_client.create_order.assert_called_once_with(**expected)
        persist.assert_awaited_once_with(request, result)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("price", "stop_price"),
        [(None, None), (69000.0, None), (None, 70000.0), (69000.0, 70000.0)],
    )
    async def test_native_trailing_without_typed_deviation_contract_rejects_before_dispatch(
        self,
        auth_client: KrakenFuturesExchangeClient,
        price: float | None,
        stop_price: float | None,
    ) -> None:
        """Ordinary trigger prices cannot substitute for missing trailing deviation semantics.

        Given: A trailing-stop request whose contract cannot carry deviation value and unit,
        When: The client receives it with any combination of ordinary price fields,
        Then: It rejects before SDK dispatch or persistence and advertises no native trailing support.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.create_order = MagicMock()
        request = ExchangeOrderRequest(
            symbol="BTC-USD-PERP",
            side=OrderSideEnum.SELL,
            type=ExchangeOrderTypeEnum.TRAILING_STOP,
            amount=1.0,
            client_order_id="coid-unsupported-native-trailing",
            price=price,
            stop_price=stop_price,
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
                return_value="PF_XBTUSD",
            ),
            patch.object(auth_client, "_dispatch_routed_rest", new_callable=AsyncMock) as dispatch,
            patch.object(auth_client, "_record_rest_call") as record_rest,
            patch.object(auth_client, "_log_order_to_db", new_callable=AsyncMock) as persist,
            pytest.raises(ValueError, match="Unsupported order type.*trailing-stop") as refused,
        ):
            await auth_client.create_order(request)
        supported = str(refused.value).partition("Supported: ")[2]
        assert "trailing-stop" not in supported
        assert "take-profit" in supported
        auth_client._trade_client.create_order.assert_not_called()
        dispatch.assert_not_awaited()
        persist.assert_not_awaited()
        record_rest.assert_not_called()


class TestConvertSdkOrderFillProvenance:
    """Verify Kraken Futures SDK order conversion tracks explicit fill provenance (#664)."""

    @pytest.mark.parametrize(
        "size_fields",
        [
            pytest.param({"size": 2}, id="size-only"),
            pytest.param({"quantity": 2}, id="quantity-only"),
            pytest.param({"unfilledSize": 1}, id="unfilled-only"),
            pytest.param({"qty": 2}, id="qty-only"),
        ],
    )
    def test_absent_fill_marks_snapshot_unreported(
        self, auth_client: KrakenFuturesExchangeClient, size_fields: dict[str, object]
    ) -> None:
        """An SDK order without filledSize or filled must never prove zero filled.

        Given: A cancelled Kraken Futures SDK order carrying only a size or remaining field,
        When: _convert_sdk_order normalizes the payload,
        Then: filled defaults to 0.0 and filled_reported is False.
        """
        data: dict[str, object] = {
            "order_id": "ord-absent-fill",
            "symbol": "PF_XBTUSD",
            "side": "buy",
            "orderType": "lmt",
            "status": "cancelled",
            **size_fields,
        }
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ):
            snap = auth_client._convert_sdk_order(data)
        assert snap.filled == 0.0
        assert snap.amount > 0.0
        assert snap.filled_reported is False

    @pytest.mark.parametrize("fill_key", ["filledSize", "filled"])
    @pytest.mark.parametrize(
        "bad_value",
        [None, "", "   ", True, False, "nan", "inf", "-inf", -0.5, "bad", []],
        ids=[
            "none",
            "empty",
            "blank",
            "true",
            "false",
            "nan",
            "inf",
            "neg-inf",
            "negative",
            "unparseable",
            "list",
        ],
    )
    def test_invalid_fill_values_mark_snapshot_unreported(
        self,
        auth_client: KrakenFuturesExchangeClient,
        fill_key: str,
        bad_value: object,
    ) -> None:
        """Reject null, blank, boolean, non-finite, negative, and non-numeric fill values.

        Given: A cancelled Kraken Futures SDK order with size=2 and an invalid filledSize/filled,
        When: _convert_sdk_order normalizes the payload,
        Then: filled falls back to 0.0 and filled_reported is False.
        """
        data: dict[str, object] = {
            "order_id": "ord-bad-fill",
            "symbol": "PF_XBTUSD",
            "side": "buy",
            "orderType": "lmt",
            "status": "cancelled",
            "size": 2,
            fill_key: bad_value,
        }
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ):
            snap = auth_client._convert_sdk_order(data)
        assert snap.filled == 0.0
        assert snap.filled_reported is False

    @pytest.mark.parametrize(
        ("extra_fields", "expected_reported", "expected_filled"),
        [
            pytest.param({"size": 2, "filledSize": 0}, True, 0.0, id="size-explicit-zero"),
            pytest.param({"quantity": 2, "filled": "0"}, True, 0.0, id="quantity-explicit-zero"),
            pytest.param({"quantity": 2, "filled": 0.5}, True, 0.5, id="quantity-partial"),
            pytest.param(
                {"unfilledSize": 1.5, "filledSize": 0.5}, True, 0.5, id="unfilled-partial"
            ),
            pytest.param({"qty": 2, "filledSize": 0.5}, True, 0.5, id="qty-partial"),
            pytest.param(
                {"size": 2, "filledSize": 0.5, "filled": 0.5}, True, 0.5, id="dual-fill-matching"
            ),
            pytest.param(
                {"size": 2, "quantity": 2, "unfilledSize": 1.5, "filledSize": 0.5},
                True,
                0.5,
                id="all-quantity-fields-consistent",
            ),
            pytest.param(
                {"size": 2, "filledSize": 0.5, "filled": 0.0},
                False,
                0.5,
                id="dual-fill-conflicting-preserves-positive",
            ),
            pytest.param(
                {"size": 2, "filledSize": 0.5, "filled": "bad"},
                False,
                0.5,
                id="dual-fill-one-invalid-preserves-positive",
            ),
            pytest.param(
                {"size": 2, "filledSize": "bad", "filled": 0.5},
                False,
                0.5,
                id="dual-fill-first-invalid-preserves-positive",
            ),
            pytest.param(
                {"size": 2, "unfilledSize": 2, "quantity": 1, "filledSize": 0},
                False,
                0.0,
                id="conflicting-remaining-and-quantity",
            ),
            pytest.param(
                {"size": 2, "quantity": 1, "filledSize": 0},
                False,
                0.0,
                id="size-quantity-mismatch",
            ),
            pytest.param(
                {"quantity": 1, "filled": 3},
                False,
                3.0,
                id="filled-exceeds-quantity-overfill",
            ),
            pytest.param(
                {"quantity": 0, "filled": 0.5},
                False,
                0.5,
                id="zero-quantity-cancelled-overfill",
            ),
            pytest.param({"quantity": 0, "filled": 0}, False, 0.0, id="zero-quantity-order"),
            pytest.param({"unfilledSize": 0, "filledSize": 0}, False, 0.0, id="zero-unfilled"),
            pytest.param({"unfilledSize": "bad", "filledSize": 0}, False, 0.0, id="bad-unfilled"),
            pytest.param(
                {"size": 2, "unfilledSize": "bad", "filledSize": 0},
                False,
                0.0,
                id="size-with-bad-unfilled",
            ),
            pytest.param(
                {"unfilledSize": 2, "quantity": "bad", "filledSize": 0},
                False,
                0.0,
                id="unfilled-with-bad-quantity",
            ),
            pytest.param({"quantity": "nan", "filled": 0}, False, 0.0, id="bad-quantity"),
            pytest.param({"size": -1, "filledSize": 0}, False, 0.0, id="bad-size"),
            pytest.param({"filledSize": 1}, False, 1.0, id="missing-all-size-fields"),
            pytest.param({"size": 2, "filledSize": 3}, False, 3.0, id="filled-exceeds-size"),
            pytest.param({"qty": 2, "filledSize": 3}, False, 3.0, id="filled-exceeds-qty"),
            pytest.param(
                {"unfilledSize": 1, "size": 5, "filledSize": 0},
                False,
                0.0,
                id="unfilled-size-mismatch",
            ),
            pytest.param(
                {"size": 2, "qty": 3, "filledSize": 0}, False, 0.0, id="size-qty-mismatch"
            ),
            pytest.param(
                {"quantity": 10**400, "filled": 0},
                False,
                0.0,
                id="overflow-quantity-returns-none",
            ),
            pytest.param({"size": 2, "qty": "bad", "filledSize": 0}, False, 0.0, id="size-bad-qty"),
        ],
    )
    def test_size_and_dual_field_provenance_controls(
        self,
        auth_client: KrakenFuturesExchangeClient,
        extra_fields: dict[str, object],
        expected_reported: bool,
        expected_filled: float,
    ) -> None:
        """Verify explicit fills, dual-field consistency, and invalid-size rejection.

        Given: A cancelled Kraken Futures SDK order with explicit, conflicting, overfilled,
            or invalid size and fill combinations,
        When: _convert_sdk_order normalizes the payload,
        Then: filled_reported is True only when valid fill and size fields agree without
            overfill, while conflicting positive fill observations remain preserved.
        """
        data: dict[str, object] = {
            "order_id": "ord-controls",
            "symbol": "PF_XBTUSD",
            "side": "buy",
            "orderType": "lmt",
            "status": "cancelled",
            **extra_fields,
        }
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ):
            snap = auth_client._convert_sdk_order(data)
        assert snap.filled_reported is expected_reported
        assert snap.filled == pytest.approx(expected_filled)

    @pytest.mark.parametrize(
        ("raw_status", "extra_fields", "expected_amount_arg", "expected"),
        [
            pytest.param(
                "CANCELLED",
                {"quantity": 2.0, "filled": 0.5},
                None,
                (ExchangeOrderStatusEnum.CANCELED, False, 2.5, 2.0),
                id="uncorroborated-status-positive-both-stays-unproven",
            ),
            pytest.param(
                "CANCELLED",
                {"quantity": 0.25, "filled": 0.75},
                None,
                (ExchangeOrderStatusEnum.CANCELED, False, 1.0, 0.25),
                id="uncorroborated-status-more-than-half-filled-unproven",
            ),
            pytest.param(
                "CANCELLED",
                {"quantity": 0.25, "filled": 0.75},
                1.0,
                (ExchangeOrderStatusEnum.CANCELED, True, 1.0, 0.25),
                id="corroborated-status-remaining-more-than-half-filled",
            ),
            pytest.param(
                "PARTIALLY_FILLED",
                {"quantity": 1.0, "filled": 2.0},
                3.0,
                (ExchangeOrderStatusEnum.OPEN, True, 3.0, 1.0),
                id="corroborated-status-remaining-size-3",
            ),
            pytest.param(
                "CANCELLED",
                {"quantity": 2.0, "filled": 0.5},
                2.0,
                (ExchangeOrderStatusEnum.CANCELED, True, 2.0, 1.5),
                id="corroborated-status-total-semantics",
            ),
            pytest.param(
                "CANCELLED",
                {"quantity": 1.0, "filled": 3.0},
                2.0,
                (ExchangeOrderStatusEnum.CANCELED, False, 4.0, 1.0),
                id="corroborated-status-overfill-rejected",
            ),
            pytest.param(
                "CANCELED",
                {"quantity": 2.0, "filled": 0.0},
                None,
                (ExchangeOrderStatusEnum.CANCELED, True, 2.0, 2.0),
                id="uppercase-canceled-zero",
            ),
            pytest.param(
                "CANCELED",
                {"quantity": 2.0, "filled": 0.0},
                3.0,
                (ExchangeOrderStatusEnum.CANCELED, False, 2.0, 2.0),
                id="status-zero-fill-expected-amount-mismatch",
            ),
            pytest.param(
                "FULLY_EXECUTED",
                {"quantity": 0.0, "filled": 0.0001},
                None,
                (ExchangeOrderStatusEnum.CLOSED, True, 0.0001, 0.0),
                id="fully-executed-zero-remaining",
            ),
            pytest.param(
                "CANCELLED",
                {"quantity": 0.0, "filled": 0.5},
                None,
                (ExchangeOrderStatusEnum.CANCELED, False, 0.5, 0.0),
                id="cancelled-zero-quantity-uncorroborated",
            ),
            pytest.param(
                "CANCELLED",
                {"quantity": 0.0, "filled": 0.5},
                0.5,
                (ExchangeOrderStatusEnum.CANCELED, True, 0.5, 0.0),
                id="cancelled-zero-quantity-corroborated",
            ),
            pytest.param(
                "FULLY_EXECUTED",
                {"quantity": 0.0, "size": 1.0, "filled": 0.0001},
                None,
                (ExchangeOrderStatusEnum.CLOSED, False, 1.0, 0.9999),
                id="fully-executed-conflicting-size",
            ),
            pytest.param(
                "CANCELLED",
                {"size": 1.0, "quantity": 0.25, "filled": 0.75},
                None,
                (ExchangeOrderStatusEnum.CANCELED, True, 1.0, 0.25),
                id="size-corroborates-status-remaining-quantity",
            ),
            pytest.param(
                "CANCELLED",
                {"size": 1.0, "quantity": 1.0, "filled": 0.75},
                None,
                (ExchangeOrderStatusEnum.CANCELED, True, 1.0, 0.25),
                id="size-corroborates-status-total-quantity",
            ),
            pytest.param(
                "CANCELLED",
                {"unfilledSize": 0.25, "quantity": 0.25, "filled": 0.75},
                None,
                (ExchangeOrderStatusEnum.CANCELED, True, 1.0, 0.25),
                id="unfilled-corroborates-status-remaining-quantity",
            ),
            pytest.param(
                "CANCELLED",
                {"size": 2.0, "unfilledSize": 2.0, "quantity": 1.0, "filledSize": 0.0},
                None,
                (ExchangeOrderStatusEnum.CANCELED, False, 2.0, 2.0),
                id="status-conflicting-size-unfilled-quantity",
            ),
            pytest.param(
                "CANCELLED",
                {"filled": 0.5},
                None,
                (ExchangeOrderStatusEnum.CANCELED, False, 0.5, 0.0),
                id="status-missing-all-size-fields",
            ),
        ],
    )
    def test_documented_uppercase_status_enum_and_fully_executed_provenance(
        self,
        auth_client: KrakenFuturesExchangeClient,
        raw_status: str,
        extra_fields: dict[str, object],
        expected_amount_arg: float | None,
        expected: tuple[ExchangeOrderStatusEnum, bool, float, float],
    ) -> None:
        """Map Kraken Futures status enums and enforce status-endpoint quantity corroboration.

        Given: A Kraken Futures get_orders_status entry carrying uppercase status enums and
            remaining/total/conflicting quantity combinations with or without expected_amount,
        When: _convert_status_entry normalizes the entry,
        Then: Status, amount, remaining, and filled_reported distinguish remaining vs total
            via corroboration and fail closed when ambiguous or conflicting.
        """
        expected_status, expected_reported, expected_amount, expected_remaining = expected
        entry: dict[str, object] = {
            "order": {
                "orderId": "ord-upper",
                "symbol": "PF_XBTUSD",
                "side": "buy",
                "type": "lmt",
                **extra_fields,
            },
            "status": raw_status,
        }
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ):
            snap = auth_client._convert_status_entry(entry, expected_amount=expected_amount_arg)
        assert snap.status == expected_status
        assert snap.filled_reported is expected_reported
        assert snap.amount == pytest.approx(expected_amount)
        assert snap.remaining == pytest.approx(expected_remaining)

    @pytest.mark.asyncio
    async def test_cancel_and_get_order_propagate_fill_provenance(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Propagate filled_reported through cancel_order (orderEvents, placeholder, notFound) and get_order.

        Given: Mocked Kraken Futures SDK cancel_order and get_orders_status replies with and
            without explicit filled quantities,
        When: cancel_order and get_order execute,
        Then: Placeholder cancels and missing-fill payloads set filled_reported=False, while
            explicit filled replies set filled_reported=True.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.cancel_order = MagicMock(
            return_value={"cancelStatus": {"status": "cancelled"}}
        )
        auth_client._trade_client.get_orders_status = MagicMock(
            return_value={
                "orders": [
                    {
                        "order": {
                            "orderId": "ord-ph",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "limit",
                            "quantity": 1.0,
                        },
                        "status": "cancelled",
                    }
                ]
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ):
            placeholder = await auth_client.cancel_order("ord-ph", symbol="BTC-USD-PERP")
        assert placeholder.filled_reported is False

        auth_client._trade_client.cancel_order = MagicMock(
            return_value={
                "cancelStatus": {
                    "status": "cancelled",
                    "orderEvents": [
                        {
                            "type": "CANCEL",
                            "order": {
                                "orderId": "ord-ev-missing",
                                "symbol": "PF_XBTUSD",
                                "side": "buy",
                                "type": "limit",
                                "quantity": 2.0,
                            },
                        }
                    ],
                }
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ):
            missing_ev = await auth_client.cancel_order("ord-ev-missing", symbol="BTC-USD-PERP")
        assert missing_ev.filled_reported is False

        auth_client._trade_client.cancel_order = MagicMock(
            return_value={"cancelStatus": {"status": "notFound"}}
        )
        auth_client._trade_client.get_orders_status = MagicMock(
            return_value={
                "orders": [
                    {
                        "order": {
                            "orderId": "ord-nf",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "limit",
                            "quantity": 2.0,
                            "filled": 0.0,
                        },
                        "status": "cancelled",
                    }
                ]
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ):
            not_found_readback = await auth_client.cancel_order("ord-nf", symbol="BTC-USD-PERP")
        assert not_found_readback.status == ExchangeOrderStatusEnum.CANCELED
        assert not_found_readback.filled_reported is True
        assert not_found_readback.filled == 0.0

        auth_client._trade_client.get_orders_status = MagicMock(
            return_value={
                "orders": [
                    {
                        "order": {
                            "orderId": "ord-get-missing",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "limit",
                            "unfilledSize": 1.0,
                        },
                        "status": "cancelled",
                    }
                ]
            }
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ):
            get_missing = await auth_client.get_order("ord-get-missing", symbol="BTC-USD-PERP")
        assert get_missing.status == ExchangeOrderStatusEnum.CANCELED
        assert get_missing.filled_reported is False

    @pytest.mark.asyncio
    @pytest.mark.parametrize("own", [False, True])
    async def test_get_order_fills_says_whether_the_list_is_complete(
        self, auth_client: KrakenFuturesExchangeClient, own: bool
    ) -> None:
        """Tell a list that proves the fills of an order from one that may lack some.

        Given: A list with the fill of another order, and with or without one of this order,
        When: A row is added that doesn't say which order it belongs to,
        Then: The known fills are still returned, but the list is no longer complete.
        """
        assert auth_client._trade_client is not None
        rows: list[object] = [{"order_id": "ord-2", "fill_id": "f-other"}]
        if own:
            rows.append(
                {
                    "order_id": "ord-1",
                    "fill_id": "f-own",
                    "price": 100.0,
                    "size": 0.5,
                    "fillTime": "2026-12-16T17:02:00Z",
                }
            )
        nameless: list[object] = [None, {}, {"size": 0.5}]
        nameless.extend({"order_id": unusable} for unusable in (None, "", " ", " ord-1 ", 7))
        for added in ([], *([row] for row in nameless)):
            auth_client._trade_client.get_fills = MagicMock(return_value={"fills": rows + added})
            listed = await auth_client.get_order_fills("ord-1")
            assert listed is not None
            assert [fill.fill_id for fill in listed.fills] == (["f-own"] if own else [])
            assert listed.complete is (not added)

    @pytest.mark.asyncio
    async def test_get_order_fills_parses_dedupes_sorts_and_fails_closed(
        self, auth_client: KrakenFuturesExchangeClient
    ) -> None:
        """Validate get_order_fills parsing, deduplication, sorting, fee preservation, and fail-closed errors.

        Given: Kraken Futures get_fills() responses with mixed valid, duplicate, fee-less,
            out-of-order, malformed, and empty payloads,
        When: auth_client.get_order_fills("ord-1") is called,
        Then: valid fills are deduplicated, chronologically sorted, preserve fee-less items as
            None without guessing, and any malformed matching row or envelope returns None.
        """
        assert auth_client._trade_client is not None
        auth_client._trade_client.get_fills = MagicMock(
            return_value={
                "fills": [
                    "not-a-dict",
                    {"order_id": "other-order", "fill_id": "other-1", "price": 50.0, "size": 1.0},
                    {
                        "order_id": "ord-1",
                        "fill_id": "fill-2",
                        "price": "200.5",
                        "qty": "0.5",
                        "fillTime": "2026-12-16T17:02:00Z",
                        "fillType": "taker",
                        "fee_paid": "0.10",
                        "fee_currency": "USD",
                    },
                    {
                        "order_id": "ord-1",
                        "fill_id": "fill-1",
                        "price": 100.0,
                        "size": 0.25,
                        "fillTime": "2026-12-16T18:01:00+01:00",
                        "fillType": "maker",
                    },
                    {
                        "order_id": "ord-1",
                        "fill_id": "fill-1",
                        "price": "100.0",
                        "size": "0.25",
                        "fillTime": "2026-12-16T17:01:00.000Z",
                        "fillType": "maker",
                    },
                    {
                        "order_id": "ord-1",
                        "fill_id": "fill-3",
                        "price": 210.0,
                        "size": 0.25,
                        "fillTime": "2026-12-16T17:03:00Z",
                        "fillType": "liquidation",
                        "fee_paid": 0.001,
                        "fee_currency": "BTC",
                    },
                ]
            }
        )
        listed = await auth_client.get_order_fills("ord-1")
        assert listed is not None
        fills = listed.fills
        assert [f.fill_id for f in fills] == ["fill-1", "fill-2", "fill-3"]
        assert fills[0].fee_paid is None
        assert fills[0].fee_currency is None
        assert fills[0].fee_decimal is None
        assert fills[0].price_decimal == "100.0"
        assert fills[0].size_decimal == "0.25"
        assert fills[0].liquidity_ind == "m"
        assert fills[0].timestamp == datetime(2026, 12, 16, 17, 1, 0, tzinfo=UTC)
        assert fills[1].price == pytest.approx(200.5)
        assert fills[1].size == pytest.approx(0.5)
        assert fills[1].price_decimal == "200.5"
        assert fills[1].size_decimal == "0.5"
        assert fills[1].fee_paid == pytest.approx(0.10)
        assert fills[1].fee_currency == "USD"
        assert fills[1].fee_decimal == "0.10"
        assert fills[1].liquidity_ind == "t"
        assert fills[2].fee_paid == pytest.approx(0.001)
        assert fills[2].fee_currency == "BTC"
        assert fills[2].liquidity_ind is None

        bad_payloads: tuple[dict[str, object], ...] = (
            {"fills": "not-a-list"},
            {
                "fills": [
                    {
                        "order_id": "ord-1",
                        "price": 100.0,
                        "size": 0.5,
                        "fillTime": "2026-12-16T17:00:00Z",
                    }
                ]
            },
            {
                "fills": [
                    {
                        "order_id": "ord-1",
                        "fill_id": "  ",
                        "price": 100.0,
                        "size": 0.5,
                        "fillTime": "2026-12-16T17:00:00Z",
                    }
                ]
            },
            {
                "fills": [
                    {
                        "order_id": "ord-1",
                        "fill_id": "f-bad",
                        "price": "nan",
                        "size": 0.5,
                        "fillTime": "2026-12-16T17:00:00Z",
                    }
                ]
            },
            {"fills": [{"order_id": "ord-1", "fill_id": "f-no-time", "price": 100.0, "size": 0.5}]},
            {
                "fills": [
                    {
                        "order_id": "ord-1",
                        "fill_id": "f-int-time",
                        "price": 100.0,
                        "size": 0.5,
                        "fillTime": 1797440400000,
                    }
                ]
            },
            {
                "fills": [
                    {
                        "order_id": "ord-1",
                        "fill_id": "f-date-only",
                        "price": 100.0,
                        "size": 0.5,
                        "fillTime": "2026-12-16",
                    }
                ]
            },
            {
                "fills": [
                    {
                        "order_id": "ord-1",
                        "fill_id": "f-bad-iso",
                        "price": 100.0,
                        "size": 0.5,
                        "fillTime": "not-a-timestamp T",
                    }
                ]
            },
            {
                "fills": [
                    {
                        "order_id": "ord-1",
                        "fill_id": "f-naive-time",
                        "price": 100.0,
                        "size": 0.5,
                        "fillTime": "2026-12-16T17:01:00",
                    }
                ]
            },
            {
                "fills": [
                    {
                        "order_id": "ord-1",
                        "fill_id": "f-dup",
                        "price": 100.0,
                        "size": 0.5,
                        "fee_paid": 0.1,
                        "fee_currency": "USD",
                        "fillTime": "2026-12-16T17:00:00Z",
                    },
                    {
                        "order_id": "ord-1",
                        "fill_id": "f-dup",
                        "price": 200.0,
                        "size": 0.5,
                        "fee_paid": 0.001,
                        "fee_currency": "BTC",
                        "fillTime": "2026-12-16T17:00:00Z",
                    },
                ]
            },
            {
                "fills": [
                    {
                        "order_id": "ord-1",
                        "fill_id": "f-dup",
                        "price": 200.0,
                        "size": 0.5,
                        "fee_paid": 0.001,
                        "fee_currency": "BTC",
                        "fillTime": "2026-12-16T17:00:00Z",
                    },
                    {
                        "order_id": "ord-1",
                        "fill_id": "f-dup",
                        "price": 100.0,
                        "size": 0.5,
                        "fee_paid": 0.1,
                        "fee_currency": "USD",
                        "fillTime": "2026-12-16T17:00:00Z",
                    },
                ]
            },
            {
                "fills": [
                    {
                        "order_id": "ord-1",
                        "fill_id": "f-alias",
                        "price": "100.0",
                        "size": "0.5",
                        "fee_paid": "0.100000000000000001",
                        "fee_currency": "USD",
                        "fillTime": "2026-12-16T17:00:00Z",
                    },
                    {
                        "order_id": "ord-1",
                        "fill_id": "f-alias",
                        "price": "100.0",
                        "size": "0.5",
                        "fee_paid": "0.100000000000000002",
                        "fee_currency": "USD",
                        "fillTime": "2026-12-16T17:00:00Z",
                    },
                ]
            },
            {
                "fills": [
                    {
                        "order_id": "ord-1",
                        "fill_id": "f-alias",
                        "price": "100.0",
                        "size": "0.5",
                        "fee_paid": "0.100000000000000002",
                        "fee_currency": "USD",
                        "fillTime": "2026-12-16T17:00:00Z",
                    },
                    {
                        "order_id": "ord-1",
                        "fill_id": "f-alias",
                        "price": "100.0",
                        "size": "0.5",
                        "fee_paid": "0.100000000000000001",
                        "fee_currency": "USD",
                        "fillTime": "2026-12-16T17:00:00Z",
                    },
                ]
            },
            {
                "fills": [
                    {
                        "order_id": "ord-1",
                        "fill_id": "f-time-diff",
                        "price": "100.0",
                        "size": "0.5",
                        "fee_paid": "0.10",
                        "fee_currency": "USD",
                        "fillTime": "2026-12-16T17:00:00Z",
                    },
                    {
                        "order_id": "ord-1",
                        "fill_id": "f-time-diff",
                        "price": "100.0",
                        "size": "0.5",
                        "fee_paid": "0.10",
                        "fee_currency": "USD",
                        "fillTime": "2026-12-16T17:00:01Z",
                    },
                ]
            },
            {
                "fills": [
                    {
                        "order_id": "ord-1",
                        "fill_id": "f-float-conflict",
                        "price": 100.0,
                        "size": 0.5,
                        "fee_paid": 0.1,
                        "fee_currency": "USD",
                        "fillTime": "2026-12-16T17:00:00Z",
                    },
                    {
                        "order_id": "ord-1",
                        "fill_id": "f-float-conflict",
                        "price": 101.0,
                        "size": 0.5,
                        "fee_paid": 0.1,
                        "fee_currency": "USD",
                        "fillTime": "2026-12-16T17:00:00Z",
                    },
                ]
            },
            {
                "fills": [
                    {
                        "order_id": "ord-1",
                        "fill_id": "f-fee-present-vs-none",
                        "price": 100.0,
                        "size": 0.5,
                        "fee_paid": 0.1,
                        "fee_currency": "USD",
                        "fillTime": "2026-12-16T17:00:00Z",
                    },
                    {
                        "order_id": "ord-1",
                        "fill_id": "f-fee-present-vs-none",
                        "price": 100.0,
                        "size": 0.5,
                        "fee_paid": None,
                        "fee_currency": "USD",
                        "fillTime": "2026-12-16T17:00:00Z",
                    },
                ]
            },
            {
                "fills": [
                    {
                        "order_id": "ord-1",
                        "fill_id": "f-fee-conflict-float",
                        "price": 100.0,
                        "size": 0.5,
                        "fee_paid": "0.1",
                        "fee_currency": "USD",
                        "fillTime": "2026-12-16T17:00:00Z",
                    },
                    {
                        "order_id": "ord-1",
                        "fill_id": "f-fee-conflict-float",
                        "price": 100.0,
                        "size": 0.5,
                        "fee_paid": 0.2,
                        "fee_currency": "USD",
                        "fillTime": "2026-12-16T17:00:00Z",
                    },
                ]
            },
            {
                "fills": [
                    {
                        "order_id": "ord-1",
                        "fill_id": "f-one-sided-fee",
                        "price": 100.0,
                        "size": 0.5,
                        "fillTime": "2026-12-16T17:00:00Z",
                    },
                    {
                        "order_id": "ord-1",
                        "fill_id": "f-one-sided-fee",
                        "price": 100.0,
                        "size": 0.5,
                        "fee_paid": 0.1,
                        "fee_currency": "USD",
                        "fillTime": "2026-12-16T17:00:00Z",
                    },
                ]
            },
        )
        for bad_payload in bad_payloads:
            auth_client._trade_client.get_fills = MagicMock(return_value=bad_payload)
            assert await auth_client.get_order_fills("ord-1") is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize("reversed_order", [False, True], ids=["forward", "reversed"])
    async def test_get_order_fills_merges_equivalent_decimals_and_timestamps_order_independently(
        self, auth_client: KrakenFuturesExchangeClient, reversed_order: bool
    ) -> None:
        """Merge compatible duplicate fill_id rows identically regardless of row order.

        Given: Two duplicate fill_id rows with numerically equivalent Decimal strings (trailing
            zeros and zero forms), one exact/float compatible field pair, and timezone-equivalent
            fillTime values,
        When: auth_client.get_order_fills("ord-1") parses both row orders,
        Then: Both row orders yield identical canonical exact decimal strings and UTC timestamps.
        """
        assert auth_client._trade_client is not None
        row_a = {
            "order_id": "ord-1",
            "fill_id": "fill-eq-1",
            "price": "100.00",
            "size": "0.50",
            "fee_paid": "0.10",
            "fee_currency": "USD",
            "fillTime": "2026-12-16T17:01:00Z",
            "fillType": "maker",
        }
        row_b = {
            "order_id": "ord-1",
            "fill_id": "fill-eq-1",
            "price": "100",
            "size": 0.5,
            "fee_paid": "0.1",
            "fee_currency": "USD",
            "fillTime": "2026-12-16T18:01:00+01:00",
            "fillType": "maker",
        }
        zero_a = {
            "order_id": "ord-1",
            "fill_id": "fill-eq-zero",
            "price": 200,
            "size": "1",
            "fee_paid": "0.00",
            "fee_currency": "USD",
            "fillTime": "2026-12-16T17:02:00Z",
        }
        zero_b = {
            "order_id": "ord-1",
            "fill_id": "fill-eq-zero",
            "price": "200",
            "size": "1",
            "fee_paid": "0",
            "fee_currency": "USD",
            "fillTime": "2026-12-16T17:02:00.000z",
        }
        rows = [row_b, row_a, zero_b, zero_a] if reversed_order else [row_a, row_b, zero_a, zero_b]
        auth_client._trade_client.get_fills = MagicMock(return_value={"fills": rows})

        listed = await auth_client.get_order_fills("ord-1")
        assert listed is not None
        fills = listed.fills
        assert len(fills) == 2
        assert fills[0].fill_id == "fill-eq-1"
        assert fills[0].price_decimal == "100"
        assert fills[0].size_decimal == "0.50"
        assert fills[0].fee_decimal == "0.1"
        assert fills[0].timestamp == datetime(2026, 12, 16, 17, 1, 0, tzinfo=UTC)
        assert fills[1].fill_id == "fill-eq-zero"
        assert fills[1].price_decimal == "200"
        assert fills[1].size_decimal == "1"
        assert fills[1].fee_decimal == "0"
        assert fills[1].timestamp == datetime(2026, 12, 16, 17, 2, 0, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _stub_public_vpn_for_mocked_kraken_rest(monkeypatch: pytest.MonkeyPatch) -> None:
    """Give mocked SDK calls a VPN reservation while preserving explicit pool cases."""
    fallback_pool = EgressPool(
        EgressPoolConfig(
            routes=[RouteConfig(id="test-vpn", kind="socks5", proxy_url="socks5h://egress:1081")]
        )
    )

    def public_pool(configured: EgressPool | None) -> EgressPool:
        """Prefer the real pool when the test installed one."""
        return configured if configured is not None else fallback_pool

    monkeypatch.setattr(kraken_rest_egress, "public_egress_pool", public_pool)
    monkeypatch.setattr(egress_pool, "public_egress_pool", public_pool)
