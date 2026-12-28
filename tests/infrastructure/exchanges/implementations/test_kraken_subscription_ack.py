"""Tests for Kraken Spot subscription ACK health tracking."""

from datetime import datetime
from datetime import tzinfo
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import call
from unittest.mock import patch

import pytest
from kraken.spot import SpotWSClient

from snapper.infrastructure.exchanges._subscription_health import SubscriptionHealthTracker
from snapper.infrastructure.exchanges._subscription_request import SubscriptionRequest
from snapper.infrastructure.exchanges.contracts import CandleUpdate
from snapper.infrastructure.exchanges.contracts import TickerUpdate
from snapper.infrastructure.exchanges.contracts import TradeUpdate
from snapper.infrastructure.exchanges.implementations import kraken as kraken_module
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.messaging.publishers.minute_completion import MinuteCompletionEmitter
from snapper.messaging.publishers.minute_completion import confirmed_trade_symbols


def _ws_mock(client: KrakenExchangeClient) -> AsyncMock:
    """Return the mocked Spot websocket.

    Args:
        client: Spot exchange client under test.

    Returns:
        Mocked Spot websocket assigned to the client.

    Raises:
        AssertionError: If the test fixture did not install an AsyncMock.
    """
    ws_client = client._ws_client
    assert isinstance(ws_client, AsyncMock)
    return ws_client


class TestKrakenSpotSubscriptionAck:
    """Tests for Spot subscribe ACK routing."""

    @pytest.fixture
    def client(self) -> KrakenExchangeClient:
        """Create a Spot client with tracker spy."""
        client = KrakenExchangeClient(api_key="k", api_secret="s")
        client._health_tracker = MagicMock()
        return client

    @pytest.mark.asyncio
    async def test_ticker_success_ack_marks_confirmed(self, client: KrakenExchangeClient) -> None:
        """Ticker ACK confirms ticker subscription.

        Given: A successful ticker subscribe ACK,
        When: _on_message receives it,
        Then: The tracker marks the wire symbol confirmed.
        """
        await client._on_message(
            {
                "method": "subscribe",
                "success": True,
                "result": {"channel": "ticker", "symbol": "BTC/USD"},
            }
        )
        client._health_tracker.mark_confirmed.assert_called_once_with("ticker", "BTC/USD")

    @pytest.mark.asyncio
    async def test_ticker_failure_ack_marks_failed(self, client: KrakenExchangeClient) -> None:
        """Ticker ACK failure marks ticker subscription failed.

        Given: A failed ticker subscribe ACK,
        When: _on_message receives it,
        Then: The tracker records the failure.
        """
        await client._on_message(
            {
                "method": "subscribe",
                "success": False,
                "error": "bad symbol",
                "result": {"channel": "ticker", "symbol": "BAD/USD"},
            }
        )
        client._health_tracker.mark_failed.assert_called_once_with(
            "ticker", "BAD/USD", "bad symbol"
        )

    @pytest.mark.asyncio
    async def test_trade_already_subscribed_marks_confirmed(
        self, client: KrakenExchangeClient
    ) -> None:
        """Idempotent trade ACK confirms trade subscription.

        Given: A trade ACK with Already subscribed,
        When: _on_message receives it,
        Then: The tracker treats it as confirmed.
        """
        await client._on_message(
            {
                "method": "subscribe",
                "success": False,
                "error": "Already subscribed",
                "result": {"channel": "trade", "symbol": "ETH/USD"},
            }
        )
        client._health_tracker.mark_confirmed.assert_called_once_with(
            "trade", "ETH/USD", venue_time=None
        )

    @pytest.mark.asyncio
    async def test_trade_failure_ack_marks_failed(self, client: KrakenExchangeClient) -> None:
        """Trade ACK failure marks trade subscription failed.

        Given: A failed trade subscribe ACK,
        When: _on_message receives it,
        Then: The tracker records the failure.
        """
        await client._on_message(
            {
                "method": "subscribe",
                "success": False,
                "error": "denied",
                "result": {"channel": "trade", "symbol": "ETH/USD"},
            }
        )
        client._health_tracker.mark_failed.assert_called_once_with("trade", "ETH/USD", "denied")

    @pytest.mark.asyncio
    async def test_ohlc_success_ack_uses_interval_channel_key(
        self, client: KrakenExchangeClient
    ) -> None:
        """OHLC ACK confirms parameterized channel key.

        Given: A successful 5m OHLC subscribe ACK,
        When: _on_message receives it,
        Then: The tracker confirms ohlc:5m for the wire symbol.
        """
        await client._on_message(
            {
                "method": "subscribe",
                "success": True,
                "result": {"channel": "ohlc", "symbol": "BTC/USD", "interval": 5},
            }
        )
        client._health_tracker.mark_confirmed.assert_called_once_with("ohlc:5m", "BTC/USD")

    @pytest.mark.asyncio
    async def test_ohlc_failure_ack_marks_failed(self, client: KrakenExchangeClient) -> None:
        """OHLC ACK failure marks parameterized channel failed.

        Given: A failed 1h OHLC subscribe ACK,
        When: _on_message receives it,
        Then: The tracker records failure under ohlc:1h.
        """
        await client._on_message(
            {
                "method": "subscribe",
                "success": False,
                "error": "bad interval",
                "result": {"channel": "ohlc", "symbol": "BTC/USD", "interval": 60},
            }
        )
        client._health_tracker.mark_failed.assert_called_once_with(
            "ohlc:1h", "BTC/USD", "bad interval"
        )

    @pytest.mark.asyncio
    async def test_execution_ack_does_not_touch_tracker(self, client: KrakenExchangeClient) -> None:
        """Execution ACK is account-wide and excluded.

        Given: A successful executions subscribe ACK,
        When: _on_message receives it,
        Then: No tracker method is called.
        """
        await client._on_message(
            {
                "method": "subscribe",
                "success": True,
                "result": {"channel": "executions", "snap_orders": True, "snap_trades": True},
            }
        )
        client._health_tracker.assert_not_called()
        client._health_tracker.mark_confirmed.assert_not_called()
        client._health_tracker.mark_failed.assert_not_called()

    def test_trade_ack_without_symbol_does_not_touch_tracker(
        self, client: KrakenExchangeClient
    ) -> None:
        """Malformed trade ACK is ignored.

        Given: A trade ACK result without symbol,
        When: _handle_trade_subscription_ack receives it,
        Then: No tracker method is called.
        """
        message = {
            "method": "subscribe",
            "success": True,
            "result": {"channel": "trade"},
        }
        client._handle_trade_subscription_ack(message, {"channel": "trade"})
        client._health_tracker.mark_confirmed.assert_not_called()

    def test_ticker_ack_with_mismatched_result_dict_does_not_touch_tracker(
        self, client: KrakenExchangeClient
    ) -> None:
        """Ticker handler validates dispatcher result attribution.

        Given: A valid ticker ACK message but a result dict without symbol,
        When: _handle_ticker_subscription_ack is called directly,
        Then: No tracker method is called.
        """
        message = {
            "method": "subscribe",
            "success": True,
            "result": {"channel": "ticker", "symbol": "BTC/USD"},
        }
        client._handle_ticker_subscription_ack(message, {"channel": "ticker"})
        client._health_tracker.mark_confirmed.assert_not_called()

    def test_ticker_ack_ignores_literal_wildcard_symbol(self, client: KrakenExchangeClient) -> None:
        """A literal '*' ticker ACK never creates a tracker entry.

        Given: A ticker subscribe ACK whose result symbol is the wildcard
            sentinel '*',
        When: _handle_ticker_subscription_ack is called,
        Then: Neither mark_confirmed nor mark_failed is called, so no
            dark-recoverable ('ticker', '*') row is created (wildcard health
            is owned by _seed_ticker_health).
        """
        message = {
            "method": "subscribe",
            "success": True,
            "result": {"channel": "ticker", "symbol": "*"},
        }
        client._handle_ticker_subscription_ack(message, {"channel": "ticker", "symbol": "*"})
        client._health_tracker.mark_confirmed.assert_not_called()
        client._health_tracker.mark_failed.assert_not_called()

    def test_ticker_ack_failed_wildcard_warns_without_tracker_mutation(
        self, client: KrakenExchangeClient
    ) -> None:
        """A failing wildcard ticker ACK warns but creates no tracker row.

        Given: A non-confirming ticker subscribe ACK with the wildcard
            sentinel '*' (e.g. an Exceeded msg rate throttle),
        When: _handle_ticker_subscription_ack is called,
        Then: It surfaces the failure (so a dead wildcard subscribe is
            visible) but does NOT mark the literal '*' confirmed or failed.
        """
        message = {
            "method": "subscribe",
            "success": False,
            "error": "Exceeded msg rate",
            "result": {"channel": "ticker", "symbol": "*"},
        }
        client._handle_ticker_subscription_ack(message, {"channel": "ticker", "symbol": "*"})
        client._health_tracker.mark_confirmed.assert_not_called()
        client._health_tracker.mark_failed.assert_not_called()

    def test_ticker_ack_validation_error_does_not_touch_tracker(
        self, client: KrakenExchangeClient
    ) -> None:
        """Malformed ticker ACK schema is ignored.

        Given: A ticker ACK message with an invalid result symbol,
        When: _handle_ticker_subscription_ack validates it,
        Then: No tracker method is called.
        """
        message = {
            "method": "subscribe",
            "success": True,
            "result": {"channel": "ticker", "symbol": 3},
        }
        client._handle_ticker_subscription_ack(
            message,
            {"channel": "ticker", "symbol": "BTC/USD"},
        )
        client._health_tracker.mark_confirmed.assert_not_called()

    def test_ohlc_ack_without_interval_does_not_touch_tracker(
        self, client: KrakenExchangeClient
    ) -> None:
        """OHLC ACK without interval is ignored.

        Given: A successful OHLC ACK missing interval,
        When: _handle_ohlc_subscription_ack receives it,
        Then: No tracker method is called.
        """
        client._handle_ohlc_subscription_ack(
            {
                "method": "subscribe",
                "success": True,
                "result": {"channel": "ohlc", "symbol": "BTC/USD"},
            }
        )
        client._health_tracker.mark_confirmed.assert_not_called()

    @pytest.mark.asyncio
    async def test_unknown_ack_channel_is_ignored(self, client: KrakenExchangeClient) -> None:
        """Unknown ACK channel is ignored.

        Given: A subscribe ACK for an unsupported channel,
        When: _on_message receives it,
        Then: No tracker method is called.
        """
        await client._on_message(
            {
                "method": "subscribe",
                "success": True,
                "result": {"channel": "book", "symbol": "BTC/USD"},
            }
        )
        client._health_tracker.mark_confirmed.assert_not_called()


class TestKrakenSpotSubscriptionRetry:
    """Tests for Spot one-symbol retry subscribes."""

    @pytest.fixture
    def client(self) -> KrakenExchangeClient:
        """Create a Spot client with mocked websocket."""
        client = KrakenExchangeClient(api_key="k", api_secret="s")
        client._ws_client = AsyncMock(spec=SpotWSClient)
        return client

    @pytest.mark.asyncio
    async def test_retry_ticker_uses_single_symbol_params(
        self, client: KrakenExchangeClient
    ) -> None:
        """Ticker retry subscribes exactly one symbol.

        Given: A connected Spot websocket,
        When: _retry_subscribe retries ticker,
        Then: The SDK subscribe call receives one ticker symbol.
        """
        await client._retry_subscribe("ticker", "BTC/USD")
        assert _ws_mock(client).subscribe.await_args.kwargs["params"] == {
            "channel": "ticker",
            "symbol": ["BTC/USD"],
            "snapshot": True,
        }

    @pytest.mark.asyncio
    async def test_retry_trade_uses_trade_channel(self, client: KrakenExchangeClient) -> None:
        """Trade retry subscribes the trade channel.

        Given: A connected Spot websocket,
        When: _retry_subscribe retries trade,
        Then: The SDK subscribe call receives trade params.
        """
        await client._retry_subscribe("trade", "ETH/USD")
        assert _ws_mock(client).subscribe.await_args.kwargs["params"]["channel"] == "trade"

    @pytest.mark.asyncio
    async def test_retry_ohlc_parses_interval_label(self, client: KrakenExchangeClient) -> None:
        """OHLC retry recovers interval from channel key.

        Given: A connected Spot websocket,
        When: _retry_subscribe retries ohlc:4h,
        Then: The SDK subscribe call uses interval 240.
        """
        await client._retry_subscribe("ohlc:4h", "BTC/USD")
        assert _ws_mock(client).subscribe.await_args.kwargs["params"]["interval"] == 240

    @pytest.mark.asyncio
    async def test_retry_rejects_wildcard_ticker(self, client: KrakenExchangeClient) -> None:
        """Ticker retry rejects wildcard symbol.

        Given: A connected Spot websocket,
        When: _retry_subscribe retries ticker wildcard,
        Then: ValueError is raised.
        """
        with pytest.raises(ValueError, match="wildcard"):
            await client._retry_subscribe("ticker", "*")

    @pytest.mark.asyncio
    async def test_retry_rejects_unknown_channel(self, client: KrakenExchangeClient) -> None:
        """Retry rejects unsupported channel keys.

        Given: A connected Spot websocket,
        When: _retry_subscribe receives an unknown key,
        Then: ValueError is raised.
        """
        with pytest.raises(ValueError, match="Unsupported"):
            await client._retry_subscribe("book", "BTC/USD")

    @pytest.mark.asyncio
    async def test_retry_requires_ws_client(self) -> None:
        """Retry requires connected websocket.

        Given: A Spot client without websocket,
        When: _retry_subscribe is called,
        Then: RuntimeError is raised.
        """
        client = KrakenExchangeClient(api_key="k", api_secret="s")
        client._ws_client = None
        with pytest.raises(RuntimeError, match="connected"):
            await client._retry_subscribe("ticker", "BTC/USD")


class TestKrakenSpotSubscribeHealthMarks:
    """Tests for Spot subscribe and data health marks."""

    @pytest.mark.asyncio
    async def test_wildcard_ticker_subscribe_seeds_confirmed_universe(self) -> None:
        """Wildcard ticker subscribe seeds confirmed for the resolved universe.

        Given: A wildcard ticker subscription and a known market-data
            universe,
        When: The iterator starts,
        Then: Each resolved wire symbol is seeded confirmed (the single
            ``["*"]`` subscribe IS the subscription, so there is no per-symbol
            ACK to wait for) and the literal ``"*"`` never enters the tracker.
        """
        client = KrakenExchangeClient(api_key="k", api_secret="s")
        client._health_tracker = SubscriptionHealthTracker()
        client._ws_client = AsyncMock()
        client._ws_client.__aenter__.return_value = client._ws_client
        client._ws_client.exception_occur = False
        await client._tick_queue.put(
            TickerUpdate(
                symbol="BTC-USD",
                bid=1.0,
                bid_qty=1.0,
                ask=2.0,
                ask_qty=1.0,
                last=1.5,
                volume=1.0,
                vwap=1.5,
                low=1.0,
                high=2.0,
                change=0.0,
                change_pct=0.0,
            )
        )

        async def noop() -> None:
            return None

        client._ensure_ws_connected = noop
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken."
                "get_available_kraken_symbols",
                return_value=["BTC-USD", "ETH-USD"],
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken."
                "native_to_kraken_websocket",
                side_effect=lambda s: s.replace("-", "/"),
            ),
        ):
            iterator = client.subscribe_ticks(["*"])
            await anext(iterator)
            await iterator.aclose()
        snapshot = client._health_tracker.snapshot()
        assert snapshot[("ticker", "BTC/USD")].status == "confirmed"
        assert snapshot[("ticker", "ETH/USD")].status == "confirmed"
        assert ("ticker", "*") not in snapshot

    @pytest.mark.asyncio
    async def test_explicit_ticker_subscribe_seeds_pending_universe(self) -> None:
        """Explicit ticker subscribe seeds pending for the requested symbols.

        Given: An explicit two-symbol ticker subscription,
        When: The iterator starts,
        Then: Each requested wire symbol is seeded pending (real per-symbol
            subscribes confirmed later by per-symbol ACKs).
        """
        client = KrakenExchangeClient(api_key="k", api_secret="s")
        client._health_tracker = SubscriptionHealthTracker()
        client._ws_client = AsyncMock()
        client._ws_client.__aenter__.return_value = client._ws_client
        client._ws_client.exception_occur = False
        await client._tick_queue.put(
            TickerUpdate(
                symbol="BTC-USD",
                bid=1.0,
                bid_qty=1.0,
                ask=2.0,
                ask_qty=1.0,
                last=1.5,
                volume=1.0,
                vwap=1.5,
                low=1.0,
                high=2.0,
                change=0.0,
                change_pct=0.0,
            )
        )

        async def noop() -> None:
            return None

        client._ensure_ws_connected = noop
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken.native_to_kraken_websocket",
            side_effect=lambda s: s.replace("-", "/"),
        ):
            iterator = client.subscribe_ticks(["BTC-USD", "ETH-USD"])
            await anext(iterator)
            await iterator.aclose()
        snapshot = client._health_tracker.snapshot()
        assert snapshot[("ticker", "BTC/USD")].status == "pending"
        assert snapshot[("ticker", "ETH/USD")].status == "pending"

    def test_wildcard_seeded_symbol_is_stale_not_overdue_without_data(self) -> None:
        """A dark wildcard ticker symbol ages into stale, never into retry.

        Given: A wildcard ticker universe seeded confirmed with no data,
        When: The stale threshold elapses,
        Then: The symbol is absent from list_overdue_pending (never retried)
            but present in list_stale_data (dark detection).
        """
        client = KrakenExchangeClient(api_key="k", api_secret="s")
        client._health_tracker = SubscriptionHealthTracker(data_stale_threshold_s=300.0)
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken."
                "get_available_kraken_symbols",
                return_value=["BTC-USD"],
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken."
                "native_to_kraken_websocket",
                side_effect=lambda s: s.replace("-", "/"),
            ),
        ):
            client._seed_ticker_health(["*"])
        entry = client._health_tracker.snapshot()[("ticker", "BTC/USD")]
        future = (entry.confirmed_at or 0.0) + 301.0
        assert client._health_tracker.list_overdue_pending(now=future) == []
        stale = client._health_tracker.list_stale_data(now=future)
        assert [e.symbol for e in stale] == ["BTC/USD"]

    def test_data_seen_uses_wire_symbols_after_parse(self) -> None:
        """Data observer marks raw wire symbols only after each frame parses.

        Given: Raw ticker, trade, and OHLC frames that decode cleanly,
        When: Handlers process them,
        Then: mark_data_seen receives WS-format symbols for decoded rows.
        """
        client = KrakenExchangeClient(api_key="k", api_secret="s")
        client._health_tracker = MagicMock()
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.parse_kraken_ticker_list",
                return_value=[MagicMock(spec=TickerUpdate, venue_timestamp=None)],
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.parse_kraken_trade_list",
                return_value=[MagicMock(spec=TradeUpdate)],
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.parse_kraken_candle_list",
                return_value=[MagicMock(spec=CandleUpdate, interval=1)],
            ),
        ):
            client._handle_ticker_data(["malformed", {"symbol": ""}, {"symbol": "BTC/USD"}])
            client._handle_trade_data([{"symbol": "ETH/USD"}])
            client._handle_ohlc_data(
                [
                    "malformed",
                    {"symbol": "", "interval": 1},
                    {"symbol": "BTC/USD", "interval": "1"},
                    {"symbol": "SOL/USD", "interval": 1},
                ]
            )
        assert client._health_tracker.mark_data_seen.call_args_list == [
            call("ticker", "BTC/USD"),
            call("trade", "ETH/USD"),
            call("ohlc:1m", "SOL/USD"),
        ]

    def test_unreadable_spot_ticker_leaves_symbol_stale(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Unreadable Spot ticker frame does not refresh subscription freshness.

        Given: A confirmed Spot ticker subscription at t=100,
        When: An unparseable ticker frame arrives at t=250 and staleness is checked at t=401,
        Then: The symbol goes stale instead of counting as fresh data.
        """
        clock = 100.0
        monkeypatch.setattr(
            "snapper.infrastructure.exchanges._subscription_health.time.monotonic",
            lambda: clock,
        )
        client = KrakenExchangeClient(api_key="k", api_secret="s")
        client._health_tracker = SubscriptionHealthTracker(data_stale_threshold_s=300.0)
        client._health_tracker.mark_confirmed("ticker", "BTC/USD")
        clock = 250.0
        client._handle_ticker_data([{"symbol": "BTC/USD", "last": "not-a-number"}])
        stale = client._health_tracker.list_stale_data(now=401.0)
        assert [entry.symbol for entry in stale] == ["BTC/USD"]

    def test_unreadable_spot_candle_leaves_symbol_stale(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Unreadable Spot OHLC frame does not refresh subscription freshness.

        Given: A confirmed Spot 1m OHLC subscription at t=100,
        When: An unparseable OHLC frame arrives at t=250 and staleness is checked at t=401,
        Then: The symbol goes stale instead of counting as fresh data.
        """
        clock = 100.0
        monkeypatch.setattr(
            "snapper.infrastructure.exchanges._subscription_health.time.monotonic",
            lambda: clock,
        )
        client = KrakenExchangeClient(api_key="k", api_secret="s")
        client._health_tracker = SubscriptionHealthTracker(data_stale_threshold_s=300.0)
        client._health_tracker.mark_confirmed("ohlc:1m", "SOL/USD")
        clock = 250.0
        client._handle_ohlc_data([{"symbol": "SOL/USD", "interval": 1, "open": "bad"}])
        stale = client._health_tracker.list_stale_data(now=401.0)
        assert [entry.symbol for entry in stale] == ["SOL/USD"]

    def test_ohlc_data_health_mark_is_non_fatal_for_unknown_interval(self) -> None:
        """Unsupported OHLC health interval does not block parsing.

        Given: OHLC data with a non-tracker interval and a malformed item,
        When: _handle_ohlc_data processes it,
        Then: Parsing runs for the dict frame and no data-seen mark is recorded.
        """
        client = KrakenExchangeClient(api_key="k", api_secret="s")
        client._health_tracker = MagicMock()
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken.parse_kraken_candle_list",
            return_value=[MagicMock(spec=CandleUpdate, interval=99)],
        ) as parse_candles:
            client._handle_ohlc_data(["malformed", {"symbol": "BTC/USD", "interval": 99}])
        parse_candles.assert_called_once_with([{"symbol": "BTC/USD", "interval": 99}])
        client._health_tracker.mark_data_seen.assert_not_called()

    def test_trade_data_with_non_list_and_malformed_items_still_parses(self) -> None:
        """Trade data without a trade row is ignored.

        Given: Non-list trade data and a list with a malformed item,
        When: _handle_trade_data processes them,
        Then: Nothing is parsed and no data is marked seen.
        """
        client = KrakenExchangeClient(api_key="k", api_secret="s")
        client._health_tracker = MagicMock()
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken.parse_kraken_trade_list",
            return_value=[],
        ) as parse_trades:
            client._handle_trade_data({"symbol": "BTC/USD"})
            client._handle_trade_data(["malformed"])
        parse_trades.assert_not_called()
        client._health_tracker.mark_data_seen.assert_not_called()

    @pytest.mark.asyncio
    async def test_replay_marks_ohlc_pending_with_interval_channel(self) -> None:
        """Replay re-arms OHLC subscriptions under interval channel key.

        Given: A cached 5m OHLC subscription,
        When: _replay_subscriptions runs,
        Then: mark_pending preserves retry count under ohlc:5m.
        """
        client = KrakenExchangeClient(api_key="k", api_secret="s")
        client._health_tracker = MagicMock()
        client._ws_client = AsyncMock(spec=SpotWSClient)
        req = SubscriptionRequest(
            channel="ohlc",
            symbols=("BTC/USD",),
            parameters_json='{"interval":5}',
        )
        client._subscription_cache[req.key()] = req
        await client._replay_subscriptions()
        client._health_tracker.mark_pending.assert_called_once_with(
            "ohlc:5m",
            "BTC/USD",
            preserve_retry_count=True,
        )

    @pytest.mark.asyncio
    async def test_replay_uses_plain_ohlc_for_non_integer_cached_interval(self) -> None:
        """Replay keeps malformed cached OHLC interval non-fatal.

        Given: A cached OHLC subscription with a non-integer interval,
        When: _replay_subscriptions runs,
        Then: mark_pending falls back to the plain channel key.
        """
        client = KrakenExchangeClient(api_key="k", api_secret="s")
        client._health_tracker = MagicMock()
        client._ws_client = AsyncMock(spec=SpotWSClient)
        req = SubscriptionRequest(
            channel="ohlc",
            symbols=("BTC/USD",),
            parameters_json='{"interval":"5"}',
        )
        client._subscription_cache[req.key()] = req
        await client._replay_subscriptions()
        client._health_tracker.mark_pending.assert_called_once_with(
            "ohlc",
            "BTC/USD",
            preserve_retry_count=True,
        )

    @pytest.mark.asyncio
    async def test_replay_reseeds_wildcard_ticker_universe_confirmed(self) -> None:
        """Replay re-arms the wildcard ticker universe as confirmed.

        Given: A cached wildcard ticker subscription,
        When: _replay_subscriptions runs after reconnect,
        Then: Each resolved wire symbol is re-seeded confirmed, the literal
            ``"*"`` never enters the tracker, and no pending entry is created
            (the wildcard universe must never be pending-retried).
        """
        client = KrakenExchangeClient(api_key="k", api_secret="s")
        client._health_tracker = SubscriptionHealthTracker()
        client._ws_client = AsyncMock(spec=SpotWSClient)
        req = SubscriptionRequest(
            channel="ticker",
            symbols=("*",),
            parameters_json='{"snapshot":true}',
        )
        client._subscription_cache[req.key()] = req
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken."
                "get_available_kraken_symbols",
                return_value=["BTC-USD", "ETH-USD"],
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken."
                "native_to_kraken_websocket",
                side_effect=lambda s: s.replace("-", "/"),
            ),
        ):
            await client._replay_subscriptions()
        snapshot = client._health_tracker.snapshot()
        assert snapshot[("ticker", "BTC/USD")].status == "confirmed"
        assert snapshot[("ticker", "ETH/USD")].status == "confirmed"
        assert ("ticker", "*") not in snapshot
        assert client._health_tracker.list_overdue_pending(now=1e12) == []


def test_await_trade_replay_flags_only_the_named_trade_streams() -> None:
    """The client forwards a broken connection's trade symbols to its tracker.

    Given: A Spot client with BTC/EUR and ETH/EUR trade streams confirmed.
    When: ETH/EUR's connection breaks and its stream awaits the replay.
    Then: One entry is flagged and BTC/EUR keeps counting as live.
    """
    client = KrakenExchangeClient(api_key="k", api_secret="s")
    client._health_tracker.mark_confirmed("trade", "BTC/EUR")
    client._health_tracker.mark_confirmed("trade", "ETH/EUR")
    assert client.await_trade_replay(["ETH/EUR"]) == 1
    snapshot = client._health_tracker.snapshot()
    assert snapshot[("trade", "ETH/EUR")].awaiting_replay
    assert not snapshot[("trade", "BTC/EUR")].awaiting_replay


def test_trade_live_since_reads_the_tracker() -> None:
    """The client exposes a trade stream's live start from its tracker.

    Given: A Spot client with BTC/EUR confirmed and ETH/EUR unknown.
    When: Their live starts are read.
    Then: BTC/EUR has one and ETH/EUR has none.
    """
    client = KrakenExchangeClient(api_key="k", api_secret="s")
    client._health_tracker.mark_confirmed("trade", "BTC/EUR")
    assert client.trade_live_since("BTC/EUR") is not None
    assert client.trade_live_since("ETH/EUR") is None


def test_await_trade_replay_forgets_each_symbols_trade_history() -> None:
    """A broken connection's streams get the trade builder's cold-start guard back.

    Given: A Spot client whose trade builder is observed.
    When: Two of its trade streams await the replay.
    Then: The builder forgets both native symbols' histories.
    """
    client = KrakenExchangeClient(api_key="k", api_secret="s")
    forget = MagicMock()
    with (
        patch.object(client._trade_built_candle_builder, "forget_symbol_history", forget),
        patch(
            "snapper.infrastructure.exchanges.implementations.kraken.kraken_websocket_to_native",
            lambda symbol: symbol.replace("/", "-"),
        ),
    ):
        client.await_trade_replay(["BTC/EUR", "ETH/EUR"])
    assert [call.args[0] for call in forget.call_args_list] == ["BTC-EUR", "ETH-EUR"]


def test_a_failed_trade_parse_ends_the_streams_live_stretch() -> None:
    """A row whose trade is lost cannot certify its minute as tradeless.

    Given: A Spot client with live ETH/EUR and BTC/EUR trade streams.
    When: A frame holds a valid BTC/EUR trade and an ETH/EUR row the real
        adapter cannot parse.
    Then: Only ETH/EUR awaits its next frame and has its history forgotten,
        and the BTC/EUR trade is still delivered.
    """
    client = KrakenExchangeClient(api_key="k", api_secret="s")
    client._health_tracker.mark_confirmed("trade", "ETH/EUR")
    client._health_tracker.mark_confirmed("trade", "BTC/EUR")
    forget = MagicMock()
    valid = {
        "symbol": "BTC/EUR",
        "side": "buy",
        "price": 90000.0,
        "qty": 0.01,
        "ord_type": "market",
        "trade_id": 7,
        "timestamp": "2026-12-16T11:48:30.000000Z",
    }
    with (
        patch.object(client._trade_built_candle_builder, "forget_symbol_history", forget),
        patch(
            "snapper.infrastructure.exchanges.implementations.kraken.kraken_websocket_to_native",
            lambda symbol: symbol.replace("/", "-"),
        ),
    ):
        client._handle_trade_data([valid, {"symbol": "ETH/EUR", "side": "sideways"}])
    snapshot = client._health_tracker.snapshot()
    assert snapshot[("trade", "ETH/EUR")].awaiting_replay
    assert not snapshot[("trade", "BTC/EUR")].awaiting_replay
    forget.assert_called_once_with("ETH-EUR")
    assert client._trade_queue.qsize() == 1


@pytest.mark.parametrize(
    ("rows", "affected"),
    [
        pytest.param(["eth_bad", "eth_good"], ["ETH-EUR"], id="eth-bad-with-eth-good"),
        pytest.param(["eth_bad"], ["ETH-EUR"], id="only-bad-rows"),
        pytest.param(["btc_good"], [], id="only-good-rows"),
        pytest.param(["no_symbol", "btc_good"], ["BTC-EUR", "ETH-EUR"], id="row-without-symbol"),
        pytest.param(["blank_symbol", "btc_good"], ["BTC-EUR", "ETH-EUR"], id="blank-symbol"),
        pytest.param(["space_symbol", "btc_good"], ["BTC-EUR", "ETH-EUR"], id="space-symbol"),
        pytest.param(["untracked_bad", "btc_good"], ["BTC-EUR", "ETH-EUR"], id="untracked-bad"),
        pytest.param(["null_row", "btc_good"], ["BTC-EUR", "ETH-EUR"], id="null-row"),
        pytest.param(["string_row", "btc_good"], ["BTC-EUR", "ETH-EUR"], id="string-row"),
        pytest.param(["number_row", "btc_good"], ["BTC-EUR", "ETH-EUR"], id="number-row"),
    ],
)
def test_a_lost_trade_row_ends_its_symbols_stretch_through_the_real_adapter(
    rows: list[str], affected: list[str]
) -> None:
    """One undecodable row ends its symbol's live stretch, even beside valid rows.

    Given: A Spot client with live ETH/EUR and BTC/EUR trade streams.
    When: A frame of the given rows is handled by the real adapter.
    Then: Exactly the affected symbols await their next frame and lose their history.
    """
    good = {
        "side": "buy",
        "price": 100.0,
        "qty": 0.5,
        "ord_type": "market",
        "trade_id": 9,
        "timestamp": "2026-12-16T11:48:30.000000Z",
    }
    frames: dict[str, object] = {
        "null_row": None,
        "string_row": "noise",
        "number_row": 7,
        "eth_bad": {"symbol": "ETH/EUR", "side": "sideways"},
        "eth_good": {**good, "symbol": "ETH/EUR"},
        "btc_good": {**good, "symbol": "BTC/EUR", "trade_id": 10},
        "no_symbol": {"side": "buy"},
        "blank_symbol": {"symbol": "", "side": "buy"},
        "space_symbol": {"symbol": "   ", "side": "buy"},
        "untracked_bad": {"symbol": "ETH/BAD", "side": "sideways"},
    }
    client = KrakenExchangeClient(api_key="k", api_secret="s")
    client._health_tracker.mark_confirmed("trade", "BTC/EUR")
    client._health_tracker.mark_confirmed("trade", "ETH/EUR")
    forget = MagicMock()
    with (
        patch.object(client._trade_built_candle_builder, "forget_symbol_history", forget),
        patch(
            "snapper.infrastructure.exchanges.implementations.kraken.kraken_websocket_to_native",
            lambda symbol: symbol.replace("/", "-"),
        ),
    ):
        client._handle_trade_data([frames[row] for row in rows])
    snapshot = client._health_tracker.snapshot()
    waiting = sorted(
        symbol.replace("/", "-")
        for (_ch, symbol), entry in snapshot.items()
        if entry.awaiting_replay
    )
    assert waiting == affected
    assert sorted(call.args[0] for call in forget.call_args_list) == affected
    assert {symbol for _channel, symbol in snapshot} == {"BTC/EUR", "ETH/EUR"}


def test_a_trade_payload_that_is_not_a_list_ends_every_trade_stream() -> None:
    """A malformed trade payload could have carried any stream's trades.

    Given: A Spot client with live ETH/EUR and BTC/EUR trade streams.
    When: The trade handler receives a payload that is a single object, not a list.
    Then: Both streams await their next frame.
    """
    client = KrakenExchangeClient(api_key="k", api_secret="s")
    client._health_tracker.mark_confirmed("trade", "BTC/EUR")
    client._health_tracker.mark_confirmed("trade", "ETH/EUR")
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken.kraken_websocket_to_native",
        lambda symbol: symbol.replace("/", "-"),
    ):
        client._handle_trade_data({"symbol": "ETH/EUR"})
    snapshot = client._health_tracker.snapshot()
    assert all(entry.awaiting_replay for entry in snapshot.values())


@pytest.mark.asyncio
@pytest.mark.parametrize("data", [None, {"symbol": "ETH/EUR"}], ids=["null", "object"])
async def test_a_routed_trade_update_whose_data_is_not_a_list_ends_every_stream(
    data: object,
) -> None:
    """A trade update routed from the socket with malformed data fails closed.

    Given: A Spot client with live ETH/EUR and BTC/EUR trade streams.
    When: The channel router receives a trade update whose data is null or an object.
    Then: Both streams await their next frame.
    """
    client = KrakenExchangeClient(api_key="k", api_secret="s")
    client._health_tracker.mark_confirmed("trade", "BTC/EUR")
    client._health_tracker.mark_confirmed("trade", "ETH/EUR")
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken.kraken_websocket_to_native",
        lambda symbol: symbol.replace("/", "-"),
    ):
        await client._handle_channel_data({"channel": "trade", "type": "update", "data": data})
    snapshot = client._health_tracker.snapshot()
    assert all(entry.awaiting_replay for entry in snapshot.values())


def test_fast_trade_dark_recovery_maps_known_symbols_and_skips_unknown() -> None:
    """Native symbols become wire names for early trade recovery; unknown ones are skipped.

    Given: A Spot client and one known and one unknown native symbol,
    When: Early trade dark recovery is set for both,
    Then: The tracker lists only the known symbol's wire name for the trade channel.
    """
    client = KrakenExchangeClient(api_key="k", api_secret="s")
    known = {"BTC-EUR": "BTC/EUR"}

    def to_wire(native: str) -> str:
        """Map the test's known symbol and reject any other."""
        if native not in known:
            raise ValueError(native)
        return known[native]

    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken.native_to_kraken_websocket",
        to_wire,
    ):
        client.set_fast_trade_dark_recovery(frozenset({"BTC-EUR", "NOPE-EUR"}))
    assert client._health_tracker._fast_dark_symbols == {"trade": frozenset({"BTC/EUR"})}


def _raw_trade(at: datetime, trade_id: int) -> dict[str, object]:
    """Build one BTC/EUR trade as Kraken sends it."""
    return {
        "symbol": "BTC/EUR",
        "side": "buy",
        "price": 90000.0,
        "qty": 0.01,
        "ord_type": "market",
        "trade_id": trade_id,
        "timestamp": at.isoformat().replace("+00:00", "Z"),
    }


def _answer(symbol: str, time_out: str | None) -> dict[str, object]:
    """Build Kraken's answer to a trade subscription."""
    answer: dict[str, object] = {
        "method": "subscribe",
        "success": True,
        "result": {"channel": "trade", "symbol": symbol},
    }
    return answer if time_out is None else {**answer, "time_out": time_out}


def _at(text: str) -> datetime:
    """Read a time of the day of the example."""
    return datetime.fromisoformat(f"2026-12-23T{text}+00:00")


class _LocalClock(datetime):
    """A local clock that shows the time of the first trade."""

    @classmethod
    def now(cls, tz: tzinfo | None = None) -> datetime:
        """Return the fixed time, which only the older rule reads."""
        return _at("21:19:18").astimezone(tz)


@pytest.fixture
def local_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    """Let the client receive every trade on the day of the example."""
    monkeypatch.setattr(kraken_module, "datetime", _LocalClock)


def _quiet_client(clock: MagicMock) -> KrakenExchangeClient:
    """Return a client whose BTC/EUR stream was quiet and was claimed for recovery."""
    client = KrakenExchangeClient(api_key="k", api_secret="s")
    client._trade_built_candles_enabled = True
    client._trade_candle_fold_since = 0.0
    clock.time.return_value = clock.monotonic.return_value = 1000.0
    client._health_tracker.mark_confirmed("trade", "BTC/EUR", venue_time=_at("18:00:00"))
    clock.time.return_value = clock.monotonic.return_value = 11000.0
    assert client._health_tracker.mark_dark_recovery("trade", "BTC/EUR")
    client._on_dark_recovery_claimed("trade", "BTC/EUR")
    return client


def _minutes(client: KrakenExchangeClient) -> list[int]:
    """Return the minutes of the hour that get a candle."""
    bars = client._trade_built_candle_builder.pop_completed(_at("21:30:00"))
    return [bar.interval_begin.minute for bar in bars]


@pytest.mark.usefixtures("local_clock")
@pytest.mark.parametrize(
    ("time_out", "expected"),
    [
        pytest.param("2026-12-23T21:14:52.123456789Z", [19, 20], id="live-before-the-minute"),
        pytest.param("2026-12-23T21:18:59.999999Z", [19, 20], id="live-just-before-the-minute"),
        pytest.param("2026-12-23T21:19:00.350000Z", [20], id="live-within-the-minute"),
        pytest.param("2026-12-23T23:14:52+02:00", [19, 20], id="another-zone"),
        pytest.param("2026-12-23T21:14:52", [20], id="time-without-a-zone"),
        pytest.param("soon", [20], id="unreadable-time"),
        pytest.param(None, [20], id="no-time"),
    ],
)
async def test_first_trade_after_a_quiet_stretch_gets_its_candle(
    time_out: str | None, expected: list[int]
) -> None:
    """Kraken's own time of the answer decides whether the first traded minute is complete.

    Given: A quiet stream that was claimed for recovery, and a tracker whose clock is years off.
    When: Kraken answers, and trades arrive at 21:19:18 and 21:20:18.
    Then: 21:19 gets a candle only if Kraken's answer is from an earlier minute.
    """
    with patch("snapper.infrastructure.exchanges._subscription_health.time") as clock:
        client = _quiet_client(clock)
        await client._on_message(_answer("BTC/EUR", time_out))
        client._handle_trade_data([_raw_trade(_at("21:19:18"), 2)])
        client._handle_trade_data([_raw_trade(_at("21:20:18"), 3)])
    assert _minutes(client) == expected


@pytest.mark.usefixtures("local_clock")
async def test_a_trade_before_the_answer_starts_an_unproven_stretch() -> None:
    """A stream that came back with a trade can't vouch for that trade's minute.

    Given: A quiet stream that was claimed for recovery.
    When: A trade arrives at 21:19:18 before Kraken's answer, and another at 21:20:18.
    Then: Only 21:20 gets a candle.
    """
    with patch("snapper.infrastructure.exchanges._subscription_health.time") as clock:
        client = _quiet_client(clock)
        client._handle_trade_data([_raw_trade(_at("21:19:18"), 2)])
        await client._on_message(_answer("BTC/EUR", "2026-12-23T21:19:18.5Z"))
        client._handle_trade_data([_raw_trade(_at("21:20:18"), 3)])
    assert _minutes(client) == [20]


@pytest.mark.usefixtures("local_clock")
@pytest.mark.parametrize(
    ("time_out", "expected"),
    [
        pytest.param("2026-12-23T21:19:05Z", [20], id="answer-within-the-minute"),
        pytest.param("2026-12-23T21:18:05Z", [19, 20], id="answer-before-the-minute"),
        pytest.param(None, [20], id="answer-from-before-the-break"),
    ],
)
async def test_after_a_reconnect_only_a_new_answer_proves_a_minute(
    time_out: str | None, expected: list[int]
) -> None:
    """The builder is replaced when a connection breaks, so an older answer is void.

    Given: A stream that Kraken confirmed at 21:14:52, and then a broken connection.
    When: The builder is replaced, Kraken answers again or not, and trades arrive.
    Then: The first traded minute gets a candle only after a new answer from before it.
    """
    with patch("snapper.infrastructure.exchanges._subscription_health.time") as clock:
        client = _quiet_client(clock)
        await client._on_message(_answer("BTC/EUR", "2026-12-23T21:14:52Z"))
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken.time.monotonic",
            return_value=11100.0,
        ):
            client.reset_trade_candle_epoch()
        clock.monotonic.return_value = 11200.0
        if time_out is not None:
            client.await_trade_replay(["BTC/EUR"])
            await client._on_message(_answer("BTC/EUR", time_out))
        client._handle_trade_data([_raw_trade(_at("21:19:18"), 2)])
        client._handle_trade_data([_raw_trade(_at("21:20:18"), 3)])
    assert _minutes(client) == expected


@pytest.mark.usefixtures("local_clock")
async def test_a_lost_trade_voids_the_answer() -> None:
    """After a trade that couldn't be read, the minute of the next one isn't complete.

    Given: A stream that Kraken confirmed at 21:14:52.
    When: A trade at 21:19:05 can't be parsed, and good ones follow at 21:19:18 and 21:20:18.
    Then: Only 21:20 gets a candle.
    """
    with patch("snapper.infrastructure.exchanges._subscription_health.time") as clock:
        client = _quiet_client(clock)
        await client._on_message(_answer("BTC/EUR", "2026-12-23T21:14:52Z"))
        client._handle_trade_data([{**_raw_trade(_at("21:19:05"), 1), "price": None}])
        client._handle_trade_data([_raw_trade(_at("21:19:18"), 2)])
        client._handle_trade_data([_raw_trade(_at("21:20:18"), 3)])
    assert _minutes(client) == [20]


def _spot_stream(clock: MagicMock) -> KrakenExchangeClient:
    """Start a Spot trade stream with both an ACK and a trade on this connection."""
    client = KrakenExchangeClient()
    client._ws_client = AsyncMock(spec=SpotWSClient)
    client._health_tracker = SubscriptionHealthTracker(
        dark_recovery_channels=frozenset({"trade"}), retry_subscribe_spacing_s=0.0
    )
    clock.time.return_value = clock.monotonic.return_value = _at("18:00:00").timestamp()
    client._health_tracker.mark_confirmed("trade", "BTC/EUR", venue_time=_at("18:00:00"))
    client._health_tracker.mark_data_seen("trade", "BTC/EUR")
    return client


def _duplicate(client: KrakenExchangeClient) -> dict[str, object]:
    """Use the Kraken v2 public reply observed on 28 December 2026, without a result."""
    request_id = _ws_mock(client).subscribe.await_args.kwargs["req_id"]
    assert isinstance(request_id, int)
    return {
        "method": "subscribe",
        "success": False,
        "req_id": request_id,
        "symbol": "BTC/EUR",
        "error": "Already subscribed",
        "time_in": "2026-12-28T15:49:36.649889Z",
        "time_out": "2026-12-28T15:49:36.649934Z",
    }


async def _probe(clock: MagicMock) -> KrakenExchangeClient:
    """Send a single dark-recovery request, leaving its reply pending."""
    client = _spot_stream(clock)
    clock.time.return_value = clock.monotonic.return_value = _at("21:19:00").timestamp()
    await client._recover_dark_subscriptions(client._health_tracker)
    assert client.trade_live_since("BTC/EUR") is None
    return client


@pytest.mark.parametrize("sweep_pending", [False, True])
async def test_two_quiet_hours_across_real_duplicate_replies(sweep_pending: bool) -> None:
    """A stream still subscribed on its original connection keeps the same close and proof.

    Given: One real bar and two hours of a witnessed, quiet Spot trade stream.
    When: The health loop periodically asks Kraken to resubscribe and gets a duplicate.
    Then: Every minute except a sweep while unconfirmed has its flat candle, and proof survives.
    """
    with patch("snapper.infrastructure.exchanges._subscription_health.time") as clock:
        client = _spot_stream(clock)
        tracker = client._health_tracker
        answer = tracker.live_answer("trade", "BTC/EUR")
        emitter = MinuteCompletionEmitter(
            roster=lambda: confirmed_trade_symbols(
                client.subscription_health_snapshot(), lambda name: name.replace("/", "-")
            ),
            enabled=lambda: True,
            settle_seconds=12.0,
        )
        emitter.observe_real_bar(
            CandleUpdate(
                symbol="BTC-EUR",
                interval_begin=_at("18:01:00"),
                interval=60,
                complete=True,
                open=10.0,
                high=10.0,
                low=10.0,
                close=10.0,
                vwap=10.0,
                trades=1,
                volume=1.0,
            )
        )
        start = int(_at("18:02:00").timestamp())
        assert emitter.due_flat_bars(start + 12) == []
        confirmed_ids: set[object] = set()
        skipped: list[int] = []
        with patch.object(client._trade_built_candle_builder, "forget_symbol_history") as forget:
            for minute in range(start, start + 120 * 60, 60):
                for stamp in range(minute - 5, minute + 61, 5):
                    emitter.observe_feed_frame(stamp)
                clock.time.return_value = clock.monotonic.return_value = float(minute + 71)
                await client._recover_dark_subscriptions(tracker)
                if client.trade_live_since("BTC/EUR") is None:
                    reply = _duplicate(client)
                    assert reply["req_id"] not in confirmed_ids
                    if sweep_pending and not confirmed_ids:
                        assert emitter.due_flat_bars(minute + 72) == []
                        skipped.append(minute)
                        clock.time.return_value = clock.monotonic.return_value = float(minute + 73)
                    confirmed_ids.add(reply["req_id"])
                    await client._on_message(reply)
                if minute in skipped:
                    continue
                bars = emitter.due_flat_bars(minute + 72)
                assert [
                    (bar.interval_begin.timestamp(), bar.close, bar.trades) for bar in bars
                ] == [(minute, 10.0, 0)]
            forget.assert_not_called()
        assert len(skipped) == int(sweep_pending)
        assert len(confirmed_ids) >= 2
        assert client.trade_live_since("BTC/EUR") == _at("18:00:00").timestamp()
        assert tracker.live_answer("trade", "BTC/EUR") == answer


@pytest.mark.parametrize(
    "change",
    [
        {"req_id": None},
        {"req_id": 12},
        {**_answer("BTC/EUR", "2026-12-23T18:00:00Z"), "req_id": 12},
        {"req_id": True},
        {"symbol": None},
        {"symbol": "ETH/EUR"},
        {"channel": "ticker"},
        {"result": {"channel": "ticker", "symbol": "BTC/EUR"}},
        {"symbol": "ETH/EUR", "result": {"channel": "trade", "symbol": "BTC/EUR"}},
        {"result": None},
        {"result": {"symbol": "BTC/EUR"}},
        {"success": True},
        {"error": "denied"},
    ],
)
async def test_a_duplicate_must_identify_the_pending_trade_request(
    change: dict[str, object],
) -> None:
    """A top-level symbol on its own cannot identify the channel or the attempt.

    Given: A trade probe for a symbol that also has a pending ticker.
    When: A malformed or unrelated reply arrives.
    Then: Neither stream is confirmed and the correlated reply still works.
    """
    with patch("snapper.infrastructure.exchanges._subscription_health.time") as clock:
        client = await _probe(clock)
        client._health_tracker.mark_pending("ticker", "BTC/EUR")
        reply = _duplicate(client)
        await client._on_message({**reply, **change})
        assert client.trade_live_since("BTC/EUR") is None
        assert client.trade_live_since("ETH/EUR") is None
        await client._on_message(reply)
        assert client.trade_live_since("BTC/EUR") == _at("18:00:00").timestamp()
        assert client._health_tracker.live_since("ticker", "BTC/EUR") is None


@pytest.mark.parametrize(
    "event", ["socket", "replay", "reset", "replacement", "expiry", "failed", "renewed"]
)
async def test_an_old_duplicate_cannot_confirm_a_later_attempt(event: str) -> None:
    """Only the live request on the original connection can certify continuity.

    Given: A pending dark recovery.
    When: A feed break, replacement, elapsed ACK window or failure precedes the duplicate.
    Then: The old answer cannot restore the live start or the venue answer.
    """
    with patch("snapper.infrastructure.exchanges._subscription_health.time") as clock:
        client = await _probe(clock)
        reply = _duplicate(client)
        match event:
            case "socket":
                client._ws_client = AsyncMock(spec=SpotWSClient)
            case "replay":
                client.await_trade_replay(["BTC/EUR"])
            case "reset":
                client.reset_trade_candle_epoch()
            case "replacement":
                client._health_tracker.mark_pending("trade", "BTC/EUR", preserve_retry_count=True)
            case "expiry":
                clock.monotonic.return_value += client._health_tracker.ack_timeout_s
            case "renewed":
                clock.monotonic.return_value += client._health_tracker.ack_timeout_s
                assert client._health_tracker.mark_retry_attempt("trade", "BTC/EUR")
            case "failed":
                client._health_tracker.mark_failed("trade", "BTC/EUR", "denied")
        await client._on_message(reply)
        assert client.trade_live_since("BTC/EUR") is None
        assert client._health_tracker.live_answer("trade", "BTC/EUR") is None


async def test_a_duplicate_after_a_lost_reply_starts_a_fresh_stretch() -> None:
    """The first probe might already have re-established a lost subscription.

    Given: A dark trade probe whose answer timed out.
    When: A delayed answer to the first attempt arrives followed by a duplicate to the retry.
    Then: The first reply is ignored and the second confirms only from now.
    """
    with patch("snapper.infrastructure.exchanges._subscription_health.time") as clock:
        client = await _probe(clock)
        first = _duplicate(client)
        clock.time.return_value = clock.monotonic.return_value = _at("21:20:00").timestamp()
        assert client._health_tracker.mark_retry_attempt("trade", "BTC/EUR")
        await client._retry_subscribe("trade", "BTC/EUR")
        second = _duplicate(client)
        assert first["req_id"] != second["req_id"]
        await client._on_message(first)
        assert client.trade_live_since("BTC/EUR") is None
        await client._on_message(second)
        assert client.trade_live_since("BTC/EUR") == clock.time.return_value
        assert client._health_tracker.live_answer("trade", "BTC/EUR") is None


@pytest.mark.usefixtures("local_clock")
@pytest.mark.parametrize("trade_first", [False, True])
async def test_new_subscription_or_data_before_proof_withholds_the_first_minute(
    trade_first: bool,
) -> None:
    """The original history cannot establish a full minute after a genuine gap.

    Given: A dark stream with a previously warm candle builder.
    When: A new subscription is accepted, or a trade arrives before the duplicate.
    Then: The old history is discarded before that first trade is folded.
    """
    with patch("snapper.infrastructure.exchanges._subscription_health.time") as clock:
        client = _spot_stream(clock)
        client._trade_built_candles_enabled = True
        client._trade_candle_fold_since = 0.0
        client._handle_trade_data([_raw_trade(_at("18:01:00"), 1)])
        clock.time.return_value = clock.monotonic.return_value = _at("21:19:00").timestamp()
        await client._recover_dark_subscriptions(client._health_tracker)
        reply = _duplicate(client)
        if not trade_first:
            await client._on_message(
                {**_answer("BTC/EUR", "2026-12-23T21:19:01Z"), "req_id": reply["req_id"]}
            )
            assert client.trade_live_since("BTC/EUR") == clock.time.return_value
        await client._on_message(
            {"channel": "trade", "type": "update", "data": [_raw_trade(_at("21:19:18"), 2)]}
        )
        await client._on_message(reply)
        client._handle_trade_data([_raw_trade(_at("21:20:18"), 3)])
        assert _minutes(client) == [20]


@pytest.mark.parametrize("replay", [False, True])
async def test_an_explicit_subscribe_retires_the_dark_probe(replay: bool) -> None:
    """A later subscription owns the next ACK.

    Given: A Spot trade probe still awaiting its answer.
    When: A fresh subscribe or a reconnect replay replaces it before the duplicate arrives.
    Then: The duplicate has no effect, and a fresh ACK starts a new stretch.
    """
    with patch("snapper.infrastructure.exchanges._subscription_health.time") as clock:
        client = await _probe(clock)
        duplicate = _duplicate(client)
        ws = _ws_mock(client)
        if replay:
            await client._replay_one_subscription(
                ws, SubscriptionRequest(channel="trade", symbols=("BTC/EUR",), parameters_json="{}")
            )
        else:
            await client._subscribe_trade_chunks(ws, ["BTC/EUR"], None)
        await client._on_message(duplicate)
        assert client.trade_live_since("BTC/EUR") is None
        await client._on_message(_answer("BTC/EUR", "2026-12-23T21:19:01Z"))
        assert client.trade_live_since("BTC/EUR") == _at("21:19:00").timestamp()


async def test_a_caller_id_never_reclassifies_a_stale_trade_reply() -> None:
    """A late trade result cannot become a fresh ACK after a ticker request.

    Given: The caller named the next automatic retry ID on an OHLC request.
    When: A ticker request names the eventual retry ID before an answer arrives.
    Then: The client skips the first ID and refuses reuse of a retry ID, even after replay.
    """
    with patch("snapper.infrastructure.exchanges._subscription_health.time") as clock:
        client = _spot_stream(clock)
        ws = _ws_mock(client)
        first = client._last_trade_retry_id + 1
        clock.time.return_value = clock.monotonic.return_value = _at("21:19:00").timestamp()
        await client._subscribe_candle_chunks(ws, ["BTC/EUR"], 1, "ohlc:1m", first)
        await client._recover_dark_subscriptions(client._health_tracker)
        request_id = _duplicate(client)["req_id"]
        assert isinstance(request_id, int) and request_id != first
        ws.__aenter__.return_value = ws
        with patch.object(client, "_ensure_ws_connected", AsyncMock()):
            ticks = client.subscribe_ticks(["BTC-EUR"], req_id=request_id)
            with pytest.raises(ValueError, match="already used by a Spot trade retry"):
                await anext(ticks)
        client.await_trade_replay(["BTC/EUR"])
        await client._subscribe_trade_chunks(ws, ["BTC/EUR"], first)
        await client._on_message(
            {**_answer("BTC/EUR", "2026-12-23T21:19:01Z"), "req_id": request_id}
        )
        assert client.trade_live_since("BTC/EUR") is None
        await client._on_message({**_answer("BTC/EUR", "2026-12-23T21:19:02Z"), "req_id": first})
        assert client.trade_live_since("BTC/EUR") == _at("21:19:00").timestamp()


async def test_correlated_duplicate_with_a_nested_result_keeps_trade_history() -> None:
    """An attributed duplicate has the same meaning in both Kraken response forms.

    Given: An established stream with a pending trade probe.
    When: Its exact duplicate ACK names the symbol inside a trade result.
    Then: Its timed answer and original live start survive without a cold start.
    """
    with patch("snapper.infrastructure.exchanges._subscription_health.time") as clock:
        client = await _probe(clock)
        reply = _duplicate(client)
        reply["result"] = {"channel": "trade", "symbol": reply.pop("symbol")}
        with patch.object(client._trade_built_candle_builder, "forget_symbol_history") as forget:
            await client._on_message(reply)
            forget.assert_not_called()
        assert client.trade_live_since("BTC/EUR") == _at("18:00:00").timestamp()
        answer = client._health_tracker.live_answer("trade", "BTC/EUR")
        assert answer is not None and answer.sent_at == _at("18:00:00")
