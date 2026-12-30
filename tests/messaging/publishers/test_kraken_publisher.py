"""Unit tests for KrakenMarketDataPublisher."""

import asyncio
import contextlib
from collections import deque
from collections.abc import AsyncIterator
from collections.abc import Callable
from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch
from uuid import uuid7

import pytest
from loguru import logger
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.market_data_watchdog.feed_lag import FeedLagTracker
from snapper.application.process_manager.registry import get_registered_processes
from snapper.config.app import AppSettings
from snapper.core.types import ExchangeEnum
from snapper.core.types import ProcessRestartPolicyEnum
from snapper.data.models import Instrument
from snapper.data.models import Symbol
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import CandleUpsertRow
from snapper.data.repository_types import ShadowCandleUpsertRow
from snapper.infrastructure.exchanges._trade_candle_builder import TradeCandleBuilder
from snapper.infrastructure.exchanges.contracts import CandleUpdate
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.kraken_sdk_patches import _RECONNECT_LIMIT
from snapper.infrastructure.exchanges.trade_candle_stream import TradeCandleBreak
from snapper.infrastructure.exchanges.trade_candle_stream import TradeCandleBreakReason
from snapper.infrastructure.exchanges.trade_candle_stream import TradeCandleItem
from snapper.infrastructure.exchanges.trade_candle_stream import TradeCandleMark
from snapper.infrastructure.network import egress_pool
from snapper.infrastructure.network.egress_context import _CURRENT_PUBLISHER
from snapper.infrastructure.network.egress_models import EgressPoolConfig
from snapper.infrastructure.network.egress_models import RouteConfig
from snapper.infrastructure.network.egress_pool import EgressPool
from snapper.infrastructure.network.egress_pool import reset_egress_pool
from snapper.messaging.publishers import base as base_module
from snapper.messaging.publishers import kraken as kraken_module
from snapper.messaging.publishers.base import _PARKED_REPAIR_SLOW_RETRY_S
from snapper.messaging.publishers.base import _RECOVERED_CANDLE_RETRY_S
from snapper.messaging.publishers.base import CompletionClock
from snapper.messaging.publishers.base import MarketDataPublisherService
from snapper.messaging.publishers.base import _CandleRepairKey
from snapper.messaging.publishers.candle_aggregator import SUPPORTED_SYNTHESIS_TIMEFRAMES
from snapper.messaging.publishers.candle_aggregator import CandleAggregator
from snapper.messaging.publishers.kraken import KrakenMarketDataPublisher
from snapper.messaging.publishers.minute_completion import MINUTE_SWEEP_MARGIN_S
from snapper.messaging.publishers.minute_completion import MinuteCompletionEmitter
from snapper.messaging.schemas.data import CandleData


@pytest.fixture(autouse=True)
def _isolate_egress_state() -> Iterator[None]:
    """Keep process-wide VPN wait episodes out of unrelated watchdog tests.

    Yields:
        Control with a fresh egress policy and no configured pool.
    """
    reset_egress_pool()
    yield
    reset_egress_pool()


class _ShadowSettings:
    """Minimal settings object for the shadow hook tests."""

    def __init__(self, enabled: bool, source: str = "native") -> None:
        """Store the shadow setting value.

        Args:
            enabled: Value returned by spot_trade_built_shadow_enabled.
            source: Value returned by spot_candle_source.
        """
        self.spot_trade_built_shadow_enabled = enabled
        self.spot_candle_source = source
        self.kraken_quote_funding_capture_enabled = False
        self.candle_identity_window_snapshot = False
        self.spot_completion_follows_consumer = False
        self.trade_built_max_consumer_lag_seconds = 0
        self.trade_built_finalize_grace_seconds = 12
        self.candle_identity_deterministic_from = None


class _ShadowRepository:
    """Repository fake that records live and shadow candle writes separately."""

    def __init__(self) -> None:
        """Initialize recorded write batches."""
        self.shadow_rows: list[list[ShadowCandleUpsertRow]] = []
        self.live_rows: list[list[CandleUpsertRow]] = []

    async def upsert_shadow_candles(
        self, rows: list[ShadowCandleUpsertRow], session: AsyncSession | None = None
    ) -> int:
        """Record shadow candle rows.

        Args:
            rows: Shadow rows written by the publisher.
            session: Optional repository session.

        Returns:
            Number of rows recorded.
        """
        del session
        self.shadow_rows.append(rows)
        return len(rows)

    async def upsert_candles(
        self, rows: list[CandleUpsertRow], session: AsyncSession | None = None
    ) -> int:
        """Record live candle rows.

        Args:
            rows: Live rows written by the publisher.
            session: Optional repository session.

        Returns:
            Number of rows recorded.
        """
        del session
        self.live_rows.append(rows)
        return len(rows)


class _ShadowClient:
    """Exchange client fake yielding trade-built candles."""

    def __init__(self, candles: list[CandleUpdate]) -> None:
        """Store candles for the subscription iterator.

        Args:
            candles: Candle updates to yield.
        """
        self.candles = candles
        self.items: list[TradeCandleItem] = list(candles)
        self.calls: list[tuple[list[str], str]] = []
        self.stream_calls: list[list[str]] = []
        self.listener: Callable[[TradeCandleBreak], None] | None = None
        self.native_calls: list[tuple[list[str], str]] = []
        self.native_stream = self._iter_candles()

    def subscribe_candles(self, symbols: list[str], timeframe: str) -> AsyncIterator[CandleUpdate]:
        """Return an async iterator of native candles.

        Args:
            symbols: Symbols passed by the publisher.
            timeframe: Requested timeframe.

        Returns:
            Async iterator over configured candles.
        """
        self.native_calls.append((symbols, timeframe))
        return self.native_stream

    def subscribe_trade_built_candles(
        self, symbols: list[str], timeframe: str
    ) -> AsyncIterator[CandleUpdate]:
        """Return an async iterator of trade-built candles.

        Args:
            symbols: Symbols passed by the publisher.
            timeframe: Requested timeframe.

        Returns:
            Async iterator over configured candles.
        """
        self.calls.append((symbols, timeframe))
        return self._iter_candles()

    def set_trade_candle_reset_listener(
        self, listener: Callable[[TradeCandleBreak], None] | None
    ) -> None:
        """Record the registered reset listener.

        Args:
            listener: Listener registered by the publisher.
        """
        self.listener = listener

    def subscribe_trade_built_stream(self, symbols: list[str]) -> AsyncIterator[TradeCandleItem]:
        """Return an async iterator of the live trade-built stream.

        Args:
            symbols: Symbols passed by the publisher.

        Returns:
            Async iterator over the configured stream items.
        """
        self.stream_calls.append(symbols)
        return self._iter_items()

    async def _iter_candles(self) -> AsyncIterator[CandleUpdate]:
        """Yield configured candles.

        Yields:
            Candle updates in configured order.
        """
        for candle in self.candles:
            yield candle

    async def _iter_items(self) -> AsyncIterator[TradeCandleItem]:
        """Yield configured stream items.

        Yields:
            Bars, marks and breaks in configured order.
        """
        for item in self.items:
            yield item


def _arm_liveness(publisher: KrakenMarketDataPublisher) -> None:
    """Represent a publisher whose live consumers run and whose guard is armed."""
    publisher._tick_consumer_task = cast(asyncio.Task[None], MagicMock())
    publisher._startup_liveness_armed = True


def _shadow_candle(symbol: str = "BTC-USD") -> CandleUpdate:
    """Build one completed trade-built candle update.

    Args:
        symbol: Native symbol for the candle.

    Returns:
        Candle update suitable for the shadow publisher path.
    """
    return CandleUpdate(
        symbol=symbol,
        open=100.0,
        high=101.0,
        low=99.0,
        close=100.5,
        vwap=100.2,
        trades=8,
        volume=12.0,
        interval_begin=datetime(2026, 6, 20, 12, 0, tzinfo=UTC),
        interval=60,
        complete=True,
    )


class TestKrakenMarketDataPublisher:
    """Tests for KrakenMarketDataPublisher functionality."""

    def test_minute_sweep_waits_for_finalize_grace_and_scheduling_margin(self) -> None:
        """Prevent minute completion from racing a genuine trade-built candle.

        Given: A publisher whose trade builder finalizes twelve seconds after close.
        When: The minute sweep computes its settle delay.
        Then: It waits for the finalize grace plus the shared scheduling margin.
        """
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        settings = MagicMock(spec=AppSettings)
        settings.trade_built_finalize_grace_seconds = 12
        publisher.settings = settings
        assert publisher._minute_sweep_settle_seconds() == 12 + MINUTE_SWEEP_MARGIN_S

    def test_confirmed_trade_roster_requires_client_subscription_health(self) -> None:
        """A subscribed symbol cannot be treated as confirmed before tracker evidence.

        Given: A publisher without a client, then a client with no confirmed entries.
        When: The minute completion roster is requested in each state.
        Then: Both rosters are empty and the existing client is queried for evidence.
        """
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        assert publisher._confirmed_trade_roster() == {}
        client = MagicMock(spec=KrakenExchangeClient)
        client.subscription_health_snapshot.return_value = {}
        publisher._exchange_client = client
        assert publisher._confirmed_trade_roster() == {}
        client.subscription_health_snapshot.assert_called_once_with()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("inserted_new_row", [False, True])
    async def test_catchup_insert_returns_repository_inserted_rows(
        self, inserted_new_row: bool
    ) -> None:
        """Expose the acknowledged insertion result to the catchup worker.

        Given: A missing-only repository returning either no rows or a normalized row.
        When: The publisher commits a native catchup candidate.
        Then: The callback returns exactly the repository result after releasing its gate.

        Args:
            inserted_new_row: Whether the repository acknowledges a newly inserted row.
        """
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        row: CandleUpsertRow = {
            "instrument_public_id": "instrument",
            "timeframe": "1m",
            "open_at": _shadow_candle().interval_begin,
        }
        normalized: CandleUpsertRow = {**row, "public_id": "committed-id"}
        inserted = [normalized] if inserted_new_row else []
        repository = MagicMock(spec=Repository)
        repository.insert_missing_candles = AsyncMock(return_value=inserted)
        publisher.repository = repository

        result = await publisher._insert_catchup_candle_rows([row])

        assert result is inserted
        repository.insert_missing_candles.assert_awaited_once_with([row])
        assert not publisher._candle_identity_gate.locked()

    def test_registered_restart_policy_is_always(self) -> None:
        """The kraken publisher restarts on any exit (live venue must never stop).

        Given: The kraken feed publisher registered via @register_process,
        When: Its registry entry is inspected,
        Then: restart_policy is ALWAYS.
        """
        entry = get_registered_processes()["kraken_feed_publisher"]
        assert entry.restart_policy == ProcessRestartPolicyEnum.ALWAYS

    def test_create_exchange_client_returns_kraken_client(self) -> None:
        """Verify factory method creates KrakenExchangeClient.

        Given a KrakenMarketDataPublisher instance,
        When _create_exchange_client is called,
        Then it returns a KrakenExchangeClient instance.
        """
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        client = publisher._create_exchange_client()
        assert isinstance(client, KrakenExchangeClient)

    def test_create_exchange_client_wires_db_backed_settings_into_client(self) -> None:
        """The exchange client must receive the publisher's DB-backed settings.

        Given a KrakenMarketDataPublisher whose settings expose a live
            SettingsService (start() replaces the bootstrap settings),
        When _create_exchange_client builds the client,
        Then the client carries those settings — not its own serviceless
            get_settings() bootstrap — so the trade-built candle aggregator can
            read trade_built_finalize_grace_seconds without raising RuntimeError
            and silently killing the unsupervised aggregator task (the 2026-06-23
            Spot trade-built candle stall), and quote funding capture stays off.
        """
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        settings = cast(AppSettings, _ShadowSettings(False, "trade_built"))
        publisher.settings = settings
        client = publisher._create_exchange_client()
        assert client.settings is settings
        assert client._quote_funding_capture_enabled is False

    def test_get_exchange_name_returns_kraken(self) -> None:
        """Verify exchange name returns 'kraken'.

        Given a KrakenMarketDataPublisher instance,
        When _get_exchange_name is called,
        Then it returns the literal string 'kraken'.
        """
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        assert publisher._get_exchange_name() == "kraken"

    def test_candle_synthesis_hooks_for_spot(self) -> None:
        """Kraken spot exposes its full native OHLC set and permits forward-fill.

        Given a KrakenMarketDataPublisher,
        When the candle-synthesis hooks are inspected,
        Then it reports every native OHLC timeframe (so synthesis-replaces-native
        warns) and permits forward-fill (continuous 24/7 crypto corpus).
        """
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        assert publisher._supports_forward_fill() is True
        assert publisher._native_candle_timeframes() == frozenset({"1m"}) | (
            SUPPORTED_SYNTHESIS_TIMEFRAMES
        )
        assert publisher._candle_stream_timeframes() == frozenset({"1m"}) | (
            SUPPORTED_SYNTHESIS_TIMEFRAMES
        )

    def test_trade_built_mode_keeps_1m_stream_without_native_claim(self) -> None:
        """Trade-built mode starts the 1m loop without claiming venue OHLC.

        Given a Kraken Spot publisher in trade-built mode,
        When its candle timeframe hooks are inspected,
        Then 1m remains stream-consumed but no timeframe is reported native.

        Returns:
            None.
        """
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher.settings = cast(AppSettings, _ShadowSettings(False, "trade_built"))
        assert publisher._native_candle_timeframes() == frozenset()
        assert publisher._candle_stream_timeframes() == frozenset({"1m"})
        assert publisher._candle_liveness_threshold_s() == 0

    def test_subscribe_candle_stream_native_mode_uses_native_ohlc(self) -> None:
        """Native mode delegates the live candle stream to subscribe_candles.

        Given a Kraken Spot publisher in default native mode,
        When the candle stream hook is called,
        Then the exchange client's native candle subscription is used.

        Returns:
            None.
        """
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        client = _ShadowClient([])
        publisher.settings = cast(AppSettings, _ShadowSettings(False, "native"))
        publisher._exchange_client = cast(KrakenExchangeClient, client)
        stream = publisher._subscribe_candle_stream(["BTC-USD"], "1m")
        assert stream is client.native_stream
        assert client.native_calls == [(["BTC-USD"], "1m")]
        assert client.calls == []

    @pytest.mark.asyncio
    async def test_subscribe_candle_stream_trade_built_mode_uses_trade_built(self) -> None:
        """Trade-built mode delegates the live candle stream to trades.

        Given a Kraken Spot publisher in trade-built mode and a stream holding a
            completion mark before a bar,
        When the candle stream hook is called,
        Then the exchange client's trade-built stream is used, the mark and the
            bar pass through in order, and only the bar marks candle liveness.

        Returns:
            None.
        """
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        candle = _shadow_candle()
        mark = TradeCandleMark(
            through=candle.interval_begin, generation=0, produced_at=candle.interval_begin
        )
        client = _ShadowClient([candle])
        client.items = [mark]
        publisher.settings = cast(AppSettings, _ShadowSettings(False, "trade_built"))
        publisher._exchange_client = cast(KrakenExchangeClient, client)
        publisher._last_candle_msg_at = -1.0
        observed = [item async for item in publisher._subscribe_candle_stream(["BTC-USD"], "1m")]
        assert observed == [mark]
        assert publisher._last_candle_msg_at == -1.0
        client.items = [mark, candle]
        observed = [item async for item in publisher._subscribe_candle_stream(["BTC-USD"], "1m")]
        assert observed == [mark, candle]
        assert publisher._last_candle_msg_at > 0
        assert client.stream_calls == [["BTC-USD"], ["BTC-USD"]]
        assert client.calls == []
        assert client.native_calls == []
        assert client.listener == publisher._handle_trade_candle_break

    @pytest.mark.asyncio
    async def test_trade_built_liveness_watchdog_stays_quiet_when_candles_flow(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Fresh calculated Spot candles prevent spurious liveness recovery.

        Given a Kraken Spot publisher in trade-built mode with trades still
        flowing after the last calculated candle,
        When the candle liveness guard runs inside the threshold,
        Then no recovery is spawned.

        Args:
            monkeypatch: Pytest monkeypatch fixture.

        Returns:
            None.
        """
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher.settings = cast(AppSettings, _ShadowSettings(False, "trade_built"))
        publisher._exchange_client = cast(KrakenExchangeClient, _ShadowClient([_shadow_candle()]))
        publisher._consumes_native_candles = True
        publisher._get_liveness_recovery_threshold_s = MagicMock(return_value=60)
        publisher._spawn_recovery = MagicMock()
        monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 700.0)
        observed = [item async for item in publisher._subscribe_candle_stream(["BTC-USD"], "1m")]
        assert observed == [_shadow_candle()]
        assert publisher._last_candle_msg_at == 700.0
        publisher._last_message_at = 999.0
        monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 999.0)
        _arm_liveness(publisher)
        publisher._check_feed_liveness()
        publisher._spawn_recovery.assert_not_called()

    def test_trade_built_liveness_watchdog_does_not_restart_ws_for_candle_gap(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A calculated-candle gap does not restart the Spot WS by itself.

        Given a Kraken Spot publisher in trade-built mode with market messages
        still fresh but no calculated candles beyond the native threshold,
        When the candle liveness guard runs,
        Then no candle-only recovery is spawned because calculated candles are
        downstream of the trade feed rather than an independent OHLC channel.

        Args:
            monkeypatch: Pytest monkeypatch fixture.

        Returns:
            None.
        """
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher.settings = cast(AppSettings, _ShadowSettings(False, "trade_built"))
        publisher._consumes_native_candles = True
        publisher._get_liveness_recovery_threshold_s = MagicMock(return_value=60)
        publisher._spawn_recovery = MagicMock()
        publisher._last_message_at = 1000.0
        publisher._last_candle_msg_at = 699.0
        monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 1000.0)
        _arm_liveness(publisher)
        publisher._check_feed_liveness()
        publisher._spawn_recovery.assert_not_called()

    def test_trade_built_warmup_does_not_trip_before_first_finalized_minute(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Trade-built warmup does not trigger the native OHLC watchdog.

        Given a Kraken Spot publisher in trade-built mode shortly after startup,
        When trades or ticks have kept the shared message watermark fresh but no
        calculated minute has finalized yet,
        Then no recovery is spawned.

        Args:
            monkeypatch: Pytest monkeypatch fixture.

        Returns:
            None.
        """
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher.settings = cast(AppSettings, _ShadowSettings(False, "trade_built"))
        publisher._consumes_native_candles = True
        publisher._get_liveness_recovery_threshold_s = MagicMock(return_value=60)
        publisher._spawn_recovery = MagicMock()
        publisher._last_message_at = 1072.0
        publisher._last_candle_msg_at = 1000.0
        monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 1072.0)
        _arm_liveness(publisher)
        publisher._check_feed_liveness()
        publisher._spawn_recovery.assert_not_called()

    def test_trade_built_full_feed_dark_still_recovers(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A genuinely dark trade-built feed still uses message recovery.

        Given a Kraken Spot publisher in trade-built mode whose shared message
        watermark is stale,
        When the liveness guard runs,
        Then recovery is spawned through the normal message-dark path.

        Args:
            monkeypatch: Pytest monkeypatch fixture.

        Returns:
            None.
        """
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher.settings = cast(AppSettings, _ShadowSettings(False, "trade_built"))
        publisher._consumes_native_candles = True
        publisher._get_liveness_recovery_threshold_s = MagicMock(return_value=60)
        publisher._spawn_recovery = MagicMock()
        publisher._last_message_at = 900.0
        publisher._last_candle_msg_at = 900.0
        monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 1000.0)
        _arm_liveness(publisher)
        publisher._check_feed_liveness()
        publisher._spawn_recovery.assert_called_once()
        assert publisher._spawn_recovery.call_args.kwargs["reason"] == "no_messages_for_100s"
        assert publisher._spawn_recovery.call_args.kwargs["require_candle_progress"] is False

    def test_native_liveness_watchdog_recovers_when_native_candles_stop(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Native Spot candle liveness behavior stays unchanged.

        Given a Kraken Spot publisher in native mode with fresh non-candle
        messages but stale native candles,
        When the candle liveness guard runs,
        Then recovery is still spawned for the native candle gap.

        Args:
            monkeypatch: Pytest monkeypatch fixture.

        Returns:
            None.
        """
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher.settings = cast(AppSettings, _ShadowSettings(False, "native"))
        publisher._consumes_native_candles = True
        publisher._get_liveness_recovery_threshold_s = MagicMock(return_value=60)
        publisher._spawn_recovery = MagicMock()
        publisher._last_message_at = 1000.0
        publisher._last_candle_msg_at = 699.0
        monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 1000.0)
        _arm_liveness(publisher)
        publisher._check_feed_liveness()
        publisher._spawn_recovery.assert_called_once()
        assert publisher._spawn_recovery.call_args.kwargs["reason"] == "no_candles_for_301s"
        assert publisher._spawn_recovery.call_args.kwargs["require_candle_progress"] is True

    def test_candle_source_for_tracks_spot_source_setting(self) -> None:
        """The live Spot candle provenance follows the selected source.

        Given Kraken Spot publishers in native and trade-built modes,
        When the candle source hook is read,
        Then native mode stays native and trade-built mode is calculated.

        Returns:
            None.
        """
        native = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        native.settings = cast(AppSettings, _ShadowSettings(False, "native"))
        trade_built = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        trade_built.settings = cast(AppSettings, _ShadowSettings(False, "trade_built"))
        assert native._candle_source_for("1m") == "native"
        assert trade_built._candle_source_for("1m") == "calculated"

    @pytest.mark.asyncio
    async def test_trade_built_live_candle_updates_liveness_watermark(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Trade-built live candles still refresh the candle watchdog.

        Given a Kraken Spot publisher in trade-built mode,
        When a live 1m candle flows through the normal candle processor,
        Then the row is calculated and the candle liveness watermark advances.

        Args:
            monkeypatch: Pytest monkeypatch fixture.

        Returns:
            None.
        """
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher.settings = cast(AppSettings, _ShadowSettings(False, "trade_built"))
        publisher._ensure_instrument = AsyncMock(
            return_value="00000000-0000-7000-8000-000000000501"
        )
        publisher._publish_message = AsyncMock()
        repository = MagicMock(spec=Repository)
        repository.get_canonical_candle_public_id = AsyncMock(return_value=None)
        publisher.repository = repository
        publisher._last_candle_msg_at = 0.0
        monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 700.0)
        row = await publisher._process_candle(_shadow_candle(), "kraken", "1m")
        assert row is not None
        assert row["source"] == "calculated"
        assert publisher._last_candle_msg_at == 700.0
        assert bool(publisher._candle_stream_timeframes()) is True
        assert publisher._candle_liveness_threshold_s() == 0

    def test_validate_symbols_filters_invalid(self) -> None:
        """Verify invalid symbols are filtered out during validation.

        Given a publisher and symbols including one that raises ValueError,
        When _validate_symbols is called,
        Then invalid symbols are excluded from result.
        """
        publisher = KrakenMarketDataPublisher(symbols=[])
        with patch(
            "snapper.messaging.publishers.kraken.native_to_kraken_websocket",
            side_effect=lambda s: s if s != "INVALID" else (_ for _ in ()).throw(ValueError()),
        ):
            valid_symbols = publisher._validate_symbols(["BTC-USD", "INVALID", "ETH-USD"])
        assert valid_symbols == ["BTC-USD", "ETH-USD"]

    def test_validate_symbols_removes_duplicates(self) -> None:
        """Verify duplicate symbols are removed during validation.

        Given a publisher and symbols list with duplicates,
        When _validate_symbols is called,
        Then duplicates are removed from result.
        """
        publisher = KrakenMarketDataPublisher(symbols=[])
        with patch(
            "snapper.messaging.publishers.kraken.native_to_kraken_websocket", return_value="BTC/USD"
        ):
            valid_symbols = publisher._validate_symbols(["BTC-USD", "BTC-USD", "ETH-USD"])
        assert len(valid_symbols) == 2
        assert valid_symbols == ["BTC-USD", "ETH-USD"]

    def test_get_max_symbols_per_connection_returns_20(self) -> None:
        """Verify Kraken WebSocket limit is 20 symbols per connection.

        Given a KrakenMarketDataPublisher instance,
        When _get_max_symbols_per_connection is called,
        Then it returns 20.
        """
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        assert publisher._get_max_symbols_per_connection() == 20

    def test_validate_symbols_passes_through_wildcard(self) -> None:
        """Verify ``["*"]`` survives validation as a subscribe-all sentinel.

        Given: A KrakenMarketDataPublisher constructed with ``["*"]``,
        When: ``_validate_symbols`` is invoked on the wildcard list,
        Then: It returns ``["*"]`` verbatim — bypassing per-symbol
            ``native_to_kraken_websocket`` mapping. Kraken's WebSocket
            accepts ``"*"`` as subscribe-all (already used by
            ``KrakenSnapshotUpdaterService``).
        """
        publisher = KrakenMarketDataPublisher(symbols=["*"])
        assert publisher._validate_symbols(["*"]) == ["*"]
        assert publisher.symbols == ["*"]

    def test_get_max_symbols_per_connection_unlimited_for_wildcard(self) -> None:
        """Wildcard subscribers run a single connection without per-symbol cap.

        Given: A KrakenMarketDataPublisher constructed with ``["*"]``,
        When: ``_get_max_symbols_per_connection`` is invoked,
        Then: It returns ``0`` (unlimited) so the base class does not
            truncate the wildcard sentinel to the first 20 entries.
        """
        publisher = KrakenMarketDataPublisher(symbols=["*"])
        assert publisher._get_max_symbols_per_connection() == 0

    def test_get_default_parameters_from_settings(self) -> None:
        """Verify default kwargs extracts kraken symbols from settings.

        Given settings with instruments.kraken containing symbols,
        When get_default_parameters is called,
        Then returns dict with those symbols.
        """
        mock_settings = MagicMock(spec=AppSettings)
        mock_settings.instruments = {"kraken": ["BTC-USD", "ETH-USD"], "walutomat": ["EUR-PLN"]}
        kwargs = KrakenMarketDataPublisher.get_default_parameters(mock_settings)
        assert kwargs == {"symbols": ["BTC-USD", "ETH-USD"]}

    def test_get_default_parameters_with_empty_kraken_list(self) -> None:
        """Verify default kwargs handles empty kraken instrument list.

        Given settings with instruments.kraken as empty list,
        When get_default_parameters is called,
        Then returns dict with empty symbols list.
        """
        mock_settings = MagicMock(spec=AppSettings)
        mock_settings.instruments = {"kraken": [], "walutomat": ["EUR-PLN"]}
        kwargs = KrakenMarketDataPublisher.get_default_parameters(mock_settings)
        assert kwargs == {"symbols": []}

    def test_get_default_parameters_with_missing_kraken_key(self) -> None:
        """Verify default kwargs handles missing kraken key in instruments.

        Given settings without 'kraken' key in instruments dict,
        When get_default_parameters is called,
        Then returns dict with empty symbols list.
        """
        mock_settings = MagicMock(spec=AppSettings)
        mock_settings.instruments = {"walutomat": ["EUR-PLN"]}
        kwargs = KrakenMarketDataPublisher.get_default_parameters(mock_settings)
        assert kwargs == {"symbols": []}

    @pytest.mark.asyncio
    async def test_shadow_background_hook_disabled_returns_empty(self) -> None:
        """The Spot shadow task is disabled by default.

        Given: A Kraken publisher with the shadow setting disabled,
        When: the extra background task hook runs,
        Then: no task is started.

        Returns:
            None.
        """
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher.settings = cast(AppSettings, _ShadowSettings(False))
        assert await publisher._start_extra_background_tasks(["BTC-USD"]) == []

    @pytest.mark.asyncio
    async def test_shadow_background_hook_enabled_starts_consumer(self) -> None:
        """The Spot shadow setting starts one supervised consumer task.

        Given: A Kraken publisher with the shadow setting enabled,
        When: the extra background task hook runs,
        Then: one task starts the shadow candle loop with the selected symbols.

        Returns:
            None.
        """
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher.settings = cast(AppSettings, _ShadowSettings(True))
        started = asyncio.Event()
        captured: list[list[str]] = []

        async def _fake_shadow_loop(symbols: list[str]) -> None:
            """Record symbols and wait until cancelled.

            Args:
                symbols: Symbols passed into the shadow loop.

            Returns:
                None.
            """
            captured.append(symbols)
            started.set()
            await asyncio.Event().wait()

        publisher.running = True
        publisher._shadow_candle_loop = _fake_shadow_loop
        tasks = await publisher._start_extra_background_tasks(["BTC-USD"])
        try:
            await asyncio.wait_for(started.wait(), timeout=1.0)
            assert len(tasks) == 1
            assert captured == [["BTC-USD"]]
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    @pytest.mark.asyncio
    async def test_shadow_background_hook_trade_built_mode_returns_empty(self) -> None:
        """Trade-built live mode suppresses the shadow A/B writer.

        Given: A Kraken publisher with shadow enabled but live source trade-built,
        When: the extra background task hook runs,
        Then: no shadow task is started because the trade-built stream is live.

        Returns:
            None.
        """
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher.settings = cast(AppSettings, _ShadowSettings(True, "trade_built"))
        assert await publisher._start_extra_background_tasks(["BTC-USD"]) == []

    @pytest.mark.asyncio
    async def test_shadow_candle_loop_returns_when_client_missing(self) -> None:
        """The shadow loop exits cleanly before startup attaches a client.

        Given: A Kraken publisher without an exchange client,
        When: the shadow loop is called,
        Then: it returns without writing rows.

        Returns:
            None.
        """
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher.running = True
        repository = _ShadowRepository()
        publisher.repository = cast(Repository, repository)
        await publisher._shadow_candle_loop(["BTC-USD"])
        assert repository.shadow_rows == []

    @pytest.mark.asyncio
    async def test_shadow_candle_loop_breaks_when_stopped(self) -> None:
        """The shadow loop honors the running flag before row processing.

        Given: A shadow candle arrives after running has been cleared,
        When: the loop receives it,
        Then: it breaks before resolving instruments or writing rows.

        Returns:
            None.
        """
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        repository = _ShadowRepository()
        client = _ShadowClient([_shadow_candle()])
        publisher.repository = cast(Repository, repository)
        publisher._exchange_client = cast(KrakenExchangeClient, client)
        publisher.running = False
        publisher._ensure_instrument = AsyncMock(return_value="unused")
        await publisher._shadow_candle_loop(["BTC-USD"])
        assert client.calls == [(["BTC-USD"], "1m")]
        publisher._ensure_instrument.assert_not_awaited()
        assert repository.shadow_rows == []

    @pytest.mark.asyncio
    async def test_shadow_candle_loop_skips_unknown_instrument(self) -> None:
        """Unknown symbols do not reach the shadow repository.

        Given: A trade-built candle whose instrument cannot be resolved,
        When: the shadow loop processes it,
        Then: no shadow write occurs.

        Returns:
            None.
        """
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        repository = _ShadowRepository()
        publisher.repository = cast(Repository, repository)
        publisher._exchange_client = cast(KrakenExchangeClient, _ShadowClient([_shadow_candle()]))
        publisher.running = True
        publisher._ensure_instrument = AsyncMock(return_value=None)
        publisher._should_persist_row = MagicMock(return_value=True)
        await publisher._shadow_candle_loop(["BTC-USD"])
        publisher._should_persist_row.assert_not_called()
        assert repository.shadow_rows == []

    @pytest.mark.asyncio
    async def test_shadow_candle_loop_applies_persist_policy_skip(self) -> None:
        """The existing candle persist policy gates shadow writes.

        Given: A resolved trade-built candle filtered by the persist policy,
        When: the shadow loop processes it,
        Then: the repository is not called.

        Returns:
            None.
        """
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        repository = _ShadowRepository()
        publisher.repository = cast(Repository, repository)
        publisher._exchange_client = cast(KrakenExchangeClient, _ShadowClient([_shadow_candle()]))
        publisher.running = True
        publisher._ensure_instrument = AsyncMock(
            return_value="00000000-0000-7000-8000-000000000501"
        )
        publisher._should_persist_row = MagicMock(return_value=False)
        await publisher._shadow_candle_loop(["BTC-USD"])
        publisher._should_persist_row.assert_called_once_with("candles", "kraken", "BTC-USD")
        assert repository.shadow_rows == []

    @pytest.mark.asyncio
    async def test_shadow_candle_loop_writes_only_shadow_rows(self) -> None:
        """The shadow path never touches the live candle pipeline.

        Given: A resolved trade-built Spot candle that passes the persist policy,
        When: the shadow loop processes it,
        Then: only upsert_shadow_candles receives a calculated complete 1m row.

        Returns:
            None.
        """
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        repository = _ShadowRepository()
        publisher.repository = cast(Repository, repository)
        publisher._exchange_client = cast(KrakenExchangeClient, _ShadowClient([_shadow_candle()]))
        publisher.running = True
        instrument_public_id = "00000000-0000-7000-8000-000000000501"
        publisher._ensure_instrument = AsyncMock(return_value=instrument_public_id)
        publisher._should_persist_row = MagicMock(return_value=True)
        publisher._process_candle = AsyncMock(side_effect=AssertionError("live candle path"))
        publisher._observe_native_candle = MagicMock(side_effect=AssertionError("native observer"))
        publisher._enqueue_finalized_candles = MagicMock(side_effect=AssertionError("live queue"))
        publisher._publish_synthesized_candle = AsyncMock(
            side_effect=AssertionError("synth publisher")
        )
        publisher._resolve_candle_public_id = MagicMock(
            side_effect=AssertionError("live candle id")
        )
        publisher._candle_source_for = MagicMock(side_effect=AssertionError("live source"))
        await publisher._shadow_candle_loop(["BTC-USD"])
        assert repository.live_rows == []
        assert len(repository.shadow_rows) == 1
        row = repository.shadow_rows[0][0]
        assert row["instrument_public_id"] == instrument_public_id
        assert row["timeframe"] == "1m"
        assert row["source"] == "calculated"
        assert row["complete"] is True
        assert row["open"] == pytest.approx(100.0)
        assert publisher._candle_write_queue.empty()
        publisher._process_candle.assert_not_awaited()
        publisher._resolve_candle_public_id.assert_not_called()


class TestKrakenReconnectWatchdog:
    """Tests for the publisher-side reconnect-storm watchdog.

    The watchdog adds an in-process WS-restart mechanism so the publisher
    recovers from reconnect cascades (e.g. HTTP 429 rate-limit storms)
    without leaving the SDK to silently exhaust ``MAX_RECONNECT_NUM`` and
    die.
    """

    def test_init_creates_reconnect_state(self) -> None:
        """Spec — full Given/When/Then below.

        Given a fresh publisher,
        When constructed with explicit symbols,
        Then the reconnect-storm deque and lock are initialised empty.
        """
        pub = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        assert list(pub._reconnect_timestamps) == []
        assert pub._restart_lock is not None

    def test_liveness_threshold_is_60s(self) -> None:
        """Spec — full Given/When/Then below.

        Given a Spot publisher,
        When the liveness-recovery threshold is read,
        Then it is the lowered 60 second realtime-venue threshold.
        """
        pub = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        assert pub._get_liveness_recovery_threshold_s() == 60

    def test_candle_liveness_threshold_is_300s(self) -> None:
        """Spec — full Given/When/Then below.

        Given a Spot publisher whose 1m bars arrive on a dedicated native
            ohlc channel that can stall independently of ticks and trades,
        When the native-candle liveness threshold is read,
        Then it is the 300 second venue-wide candle-silence threshold.
        """
        pub = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        assert pub._candle_liveness_threshold_s() == 300

    def test_every_sdk_reconnect_re_arms_the_candle_epoch(self) -> None:
        """Spec — full Given/When/Then below.

        Given a publisher holding a candle aggregator,
        When a single SDK reconnect attempt fires — far below the storm
            limit, so no restart is scheduled,
        Then the aggregator's live epoch is re-armed anyway.

        An SDK-internal reconnect is invisible to the liveness watchdog: the
        socket returns on its own and messages resume, so no stall is ever
        detected and ``_spawn_recovery`` never runs. The gap is just as real,
        and higher-TF forward-fill would carry the pre-gap close across it.
        This is the only hook that sees those reconnects.
        """
        pub = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        aggregator = MagicMock()
        pub._candle_aggregator = aggregator
        pub._on_sdk_reconnect_attempt()
        aggregator.suspend_across_feed_break.assert_called_once()

    def test_sdk_reconnect_without_an_aggregator_is_inert(self) -> None:
        """Spec — full Given/When/Then below.

        Given a publisher with no candle aggregator (native-candle venues, or
            before synthesis is configured),
        When an SDK reconnect attempt fires,
        Then nothing raises — every venue may call the hook unconditionally.
        """
        pub = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        pub._candle_aggregator = None
        pub._on_sdk_reconnect_attempt()
        assert len(pub._reconnect_timestamps) == 1

    def test_storm_under_limit_does_not_schedule_restart(self) -> None:
        """Spec — full Given/When/Then below.

        Given fewer than ``_RECONNECT_LIMIT`` attempts in the window,
        When ``_on_sdk_reconnect_attempt`` is called,
        Then no restart task is scheduled.
        """
        pub = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        for _ in range(_RECONNECT_LIMIT - 1):
            pub._on_sdk_reconnect_attempt()
        assert len(pub._reconnect_timestamps) == _RECONNECT_LIMIT - 1

    @pytest.mark.asyncio
    async def test_storm_over_limit_schedules_restart(self) -> None:
        """Spec — full Given/When/Then below.

        Given ``_RECONNECT_LIMIT`` attempts in the window,
        When ``_on_sdk_reconnect_attempt`` is called for the Nth time,
        Then a restart task is scheduled and the deque is cleared so
        back-to-back storms do not double-fire.
        """
        pub = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        pub._force_ws_restart = AsyncMock()
        for _ in range(_RECONNECT_LIMIT):
            pub._on_sdk_reconnect_attempt()
        await asyncio.sleep(0)
        assert pub._reconnect_timestamps == deque(maxlen=_RECONNECT_LIMIT * 2)
        pub._force_ws_restart.assert_called_once()

    @pytest.mark.asyncio
    async def test_storm_does_not_double_schedule_while_restart_in_flight(self) -> None:
        """Spec — full Given/When/Then below.

        Given a forced WS restart already in flight,
        When another storm crosses the limit,
        Then no second restart task is scheduled and the in-flight task is
        left untouched.
        """
        pub = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        in_flight = asyncio.Event()

        async def _hang() -> None:
            await in_flight.wait()

        pub._force_ws_restart = AsyncMock(side_effect=_hang)
        for _ in range(_RECONNECT_LIMIT):
            pub._on_sdk_reconnect_attempt()
        await asyncio.sleep(0)
        first_task = pub._force_ws_restart_task
        for _ in range(_RECONNECT_LIMIT):
            pub._on_sdk_reconnect_attempt()
        await asyncio.sleep(0)
        assert pub._force_ws_restart_task is first_task
        pub._force_ws_restart.assert_called_once()
        in_flight.set()
        assert first_task is not None
        await first_task

    @pytest.mark.asyncio
    async def test_force_ws_restart_calls_disconnect_then_ensure(self) -> None:
        """Spec — full Given/When/Then below.

        Given a publisher with an attached exchange client,
        When ``_force_ws_restart`` is awaited,
        Then ``disconnect_websocket`` is called, the back-off sleep runs,
        and ``_ensure_ws_connected`` is called afterwards.
        """
        pub = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        pub.running = True
        client = MagicMock()
        client.disconnect_websocket = AsyncMock()
        client._ensure_ws_connected = AsyncMock()
        pub._exchange_client = client

        with (
            patch.object(pub, "_can_restart_public_ws", return_value=True),
            patch.object(kraken_module.asyncio, "sleep", new=AsyncMock()) as sleep_mock,
        ):
            await pub._force_ws_restart()
        client.disconnect_websocket.assert_called_once()
        sleep_mock.assert_called_once()
        client._ensure_ws_connected.assert_called_once()

    @pytest.mark.asyncio
    async def test_force_ws_restart_skips_reconnect_when_stopped(self) -> None:
        """Spec — full Given/When/Then below.

        Given a storm restart that runs while the publisher is stopping,
        When ``_force_ws_restart`` reaches the rebuild step with
        ``running`` False,
        Then it tears the socket down but does NOT re-establish a new one,
        so a restart overlapping shutdown cannot revive the WebSocket.
        """
        pub = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        pub.running = False
        client = MagicMock()
        client.disconnect_websocket = AsyncMock()
        client._ensure_ws_connected = AsyncMock()
        pub._exchange_client = client
        with (
            patch.object(pub, "_can_restart_public_ws", return_value=True),
            patch.object(kraken_module.asyncio, "sleep", new=AsyncMock()),
        ):
            await pub._force_ws_restart()
        client.disconnect_websocket.assert_called_once()
        client._ensure_ws_connected.assert_not_called()

    @pytest.mark.asyncio
    async def test_stop_cancels_force_ws_restart_task(self) -> None:
        """Spec — full Given/When/Then below.

        Given a publisher with an in-flight forced-restart task,
        When ``stop`` is called,
        Then the task is cancelled before the base shutdown runs.
        """
        pub = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        pub.running = False
        task = asyncio.create_task(asyncio.sleep(60))
        pub._force_ws_restart_task = task
        await pub.stop()
        assert task.cancelled()

    @pytest.mark.asyncio
    async def test_stop_without_force_ws_restart_task(self) -> None:
        """Spec — full Given/When/Then below.

        Given a publisher with no in-flight forced-restart task,
        When ``stop`` is called,
        Then it proceeds to the base shutdown without error.
        """
        pub = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        pub.running = False
        await pub.stop()
        assert pub._force_ws_restart_task is None

    @pytest.mark.asyncio
    async def test_force_ws_restart_skips_when_no_client(self) -> None:
        """Spec — full Given/When/Then below.

        Given a publisher whose exchange client has not been created,
        When ``_force_ws_restart`` is awaited,
        Then the method returns immediately without raising.
        """
        pub = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        pub._exchange_client = None
        await pub._force_ws_restart()

    @pytest.mark.asyncio
    async def test_force_ws_restart_swallows_disconnect_exception(self) -> None:
        """Spec — full Given/When/Then below.

        Given a disconnect that raises an exception,
        When ``_force_ws_restart`` runs,
        Then the exception is logged and the rebuild path still proceeds.
        """
        pub = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        pub.running = True
        client = MagicMock()
        client.disconnect_websocket = AsyncMock(side_effect=RuntimeError("boom"))
        client._ensure_ws_connected = AsyncMock()
        pub._exchange_client = client
        with (
            patch.object(pub, "_can_restart_public_ws", return_value=True),
            patch.object(kraken_module.asyncio, "sleep", new=AsyncMock()),
        ):
            await pub._force_ws_restart()
        client._ensure_ws_connected.assert_called_once()

    async def test_spot_forced_and_liveness_restarts_leave_waiting_ws_intact(self) -> None:
        """Both restart callers leave the same SDK client in place during a VPN wait."""
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher.settings = cast(AppSettings, _ShadowSettings(False))
        publisher.running = True
        client = MagicMock(disconnect_websocket=AsyncMock(), _ensure_ws_connected=AsyncMock())
        publisher._exchange_client = client
        pool = EgressPool(
            EgressPoolConfig(
                routes=[
                    RouteConfig(id="vpn", kind="socks5", proxy_url="socks5h://egress:1081"),
                ]
            )
        )
        pool._quarantine_route("vpn", datetime.now(UTC) + timedelta(seconds=30), "http-429")
        assert not pool.has_available(exchange="kraken", record_wait=True)
        with patch.object(kraken_module, "get_egress_pool", return_value=pool):
            await publisher._force_ws_restart()
            await publisher._attempt_liveness_recovery("stale")
        client.disconnect_websocket.assert_not_awaited()
        client._ensure_ws_connected.assert_not_awaited()

    @pytest.mark.parametrize("has_socket", [False, True])
    async def test_spot_recovery_waits_for_route_before_reporting_recovered(
        self, has_socket: bool, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Recovery waits through a loss during backoff or at entry with an empty slot."""
        publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        publisher.settings = cast(AppSettings, _ShadowSettings(False))
        publisher.running = True
        client = KrakenExchangeClient()
        publisher._exchange_client = client
        old_sdk = MagicMock(close=AsyncMock())
        client._ws_client = old_sdk if has_socket else None
        client._ws_connected = has_socket
        pool = EgressPool(
            EgressPoolConfig(
                routes=[RouteConfig(id="vpn", kind="socks5", proxy_url="socks5h://egress:1081")]
            )
        )
        monkeypatch.setattr(egress_pool, "_POOL_HOLDER", [pool])
        new_sdk = MagicMock(start=AsyncMock(), close=AsyncMock())
        monkeypatch.setattr(
            "snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient",
            MagicMock(return_value=new_sdk),
        )
        waiting, released = asyncio.Event(), asyncio.Event()
        quarantine_until = datetime.now(UTC) + timedelta(seconds=30)
        if not has_socket:
            pool._quarantine_route("vpn", quarantine_until, "http-429")

        async def sleep(delay: float) -> None:
            """Withdraw the route during backoff, then hold the real egress waiter."""
            if delay == kraken_module._FORCE_WS_RESTART_BACKOFF_S:
                pool._quarantine_route("vpn", quarantine_until, "http-429")
            else:
                waiting.set()
                await released.wait()

        async def observe_progress(baseline: float, candle_baseline: float | None) -> bool:
            """Simulate one fresh frame once the new SDK is running."""
            assert client._ws_client is new_sdk
            assert client._ws_connected
            publisher._last_message_at = baseline + 1
            return publisher._recovery_progress_made(baseline, candle_baseline)

        monkeypatch.setattr(egress_pool.asyncio, "sleep", sleep)
        progress = AsyncMock(side_effect=observe_progress)
        monkeypatch.setattr(publisher, "_await_recovery_progress", progress)
        recovery = asyncio.create_task(publisher._run_recovery_under_lock("stale"))
        try:
            await asyncio.wait_for(waiting.wait(), timeout=1.0)
            assert pool.is_waiting_for_public_vpn("kraken")
            assert not client._ws_connected
            progress.assert_not_awaited()
            new_sdk.start.assert_not_awaited()
            pool._states["vpn"].quarantine_until = None
            released.set()
            await asyncio.wait_for(recovery, timeout=1.0)
            assert old_sdk.close.await_count == int(has_socket)
            new_sdk.start.assert_awaited_once()
            progress.assert_awaited_once()
        finally:
            recovery.cancel()
            await asyncio.gather(recovery, return_exceptions=True)
            await client.disconnect_websocket()

    @pytest.mark.asyncio
    async def test_attempt_liveness_recovery_calls_force_ws_restart(self) -> None:
        """Liveness recovery delegates to the existing restart helper.

        Given: A Kraken publisher with a patched force restart helper,
        When: Liveness recovery is attempted,
        Then: The force restart helper is awaited once.
        """
        pub = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        pub._force_ws_restart = AsyncMock()
        await pub._attempt_liveness_recovery("stale")
        pub._force_ws_restart.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_trade_built_candle_recovery_does_not_force_ws_restart(self) -> None:
        """Trade-built candle-only recovery is a no-op restart guard.

        Given: A Kraken publisher in trade-built mode with local trade-built
            builder state already attached to the client,
        When: A stale ``no_candles`` recovery reason reaches the recovery hook,
        Then: The full WebSocket restart helper is not awaited and the local
            builder state remains attached.

        Returns:
            None.
        """
        pub = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        pub.settings = cast(AppSettings, _ShadowSettings(False, "trade_built"))
        client = KrakenExchangeClient.__new__(KrakenExchangeClient)
        builder = TradeCandleBuilder(interval_seconds=60)
        queue: asyncio.Queue[CandleUpdate] = asyncio.Queue()
        client._trade_built_candle_builder = builder
        client._trade_built_candle_queue = queue
        client._trade_built_candle_aggregator_task = None
        client._trade_built_candles_enabled = True
        pub._exchange_client = client
        pub._force_ws_restart = AsyncMock()
        await pub._attempt_liveness_recovery("no_candles_for_301s")
        pub._force_ws_restart.assert_not_awaited()
        assert pub._exchange_client is client
        assert client._trade_built_candle_builder is builder
        assert client._trade_built_candle_queue is queue
        assert client._trade_built_candle_aggregator_task is None
        assert client._trade_built_candles_enabled is True

    @pytest.mark.asyncio
    async def test_native_candle_recovery_still_forces_ws_restart(self) -> None:
        """Native candle recovery still uses the existing WS restart path.

        Given: A Kraken publisher in native mode,
        When: A stale native-candle recovery reason reaches the recovery hook,
        Then: The full WebSocket restart helper is awaited.

        Returns:
            None.
        """
        pub = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        pub.settings = cast(AppSettings, _ShadowSettings(False, "native"))
        pub._force_ws_restart = AsyncMock()
        await pub._attempt_liveness_recovery("no_candles_for_301s")
        pub._force_ws_restart.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_start_sets_current_publisher_context_var(self) -> None:
        """Spec — full Given/When/Then below.

        Given ``KrakenMarketDataPublisher.start``,
        When invoked,
        Then ``_CURRENT_PUBLISHER`` carries ``self`` during the super call
        and is reset to ``None`` afterwards.
        """
        pub = KrakenMarketDataPublisher(symbols=["BTC-USD"])
        observed: dict[str, object] = {}

        async def fake_super_start(self_obj: object) -> None:
            observed["during"] = _CURRENT_PUBLISHER.get()

        with patch.object(MarketDataPublisherService, "start", fake_super_start):
            await pub.start()
        assert observed["during"] is pub
        assert _CURRENT_PUBLISHER.get() is None


class TestKrakenStartupLiveness:
    """Startup preparation is not feed silence; live silence still recovers."""

    @staticmethod
    def _publisher() -> KrakenMarketDataPublisher:
        """Build a trade-built Spot publisher with an observable recovery hook."""
        publisher = KrakenMarketDataPublisher(symbols=["*"])
        publisher.settings = cast(AppSettings, _ShadowSettings(False, "trade_built"))
        publisher._consumes_native_candles = True
        publisher._spawn_recovery = MagicMock()
        return publisher

    def test_preparation_never_recovers(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """No recovery while the database seed delays the live consumers.

        Given a publisher whose silence clocks are 400 s old and whose tick
        consumer has not been scheduled yet,
        When the liveness guard runs,
        Then nothing is spawned and the guard stays disarmed.
        """
        publisher = self._publisher()
        publisher._last_message_at = 100.0
        publisher._last_candle_msg_at = 100.0
        monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 500.0)
        publisher._check_feed_liveness()
        publisher._spawn_recovery.assert_not_called()
        assert publisher._startup_liveness_armed is False

    def test_first_check_after_consumers_rebases_both_clocks(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Arming starts a fresh silence window instead of recovering.

        Given stale clocks and a newly scheduled tick consumer,
        When the guard runs,
        Then both clocks move to now, the guard is armed and nothing is spawned.
        """
        publisher = self._publisher()
        publisher._last_message_at = 100.0
        publisher._last_candle_msg_at = 100.0
        publisher._tick_consumer_task = cast(asyncio.Task[None], MagicMock())
        monkeypatch.setattr("snapper.messaging.publishers.kraken.time.monotonic", lambda: 500.0)
        publisher._check_feed_liveness()
        publisher._spawn_recovery.assert_not_called()
        assert (publisher._last_message_at, publisher._last_candle_msg_at) == (500.0, 500.0)
        assert publisher._startup_liveness_armed is True

    @pytest.mark.parametrize(("now", "recovers"), [(560.0, False), (561.0, True)])
    def test_socket_silent_after_arming_still_recovers(
        self, now: float, recovers: bool, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A socket that never delivers keeps the existing 60 s threshold.

        Given a guard armed at 500 s and no message since,
        When the guard runs at exactly 60 s and just beyond it,
        Then recovery is spawned only beyond the threshold.
        """
        publisher = self._publisher()
        _arm_liveness(publisher)
        publisher._last_message_at = 500.0
        publisher._last_candle_msg_at = 500.0
        monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: now)
        publisher._check_feed_liveness()
        assert publisher._spawn_recovery.called is recovers

    def test_shutdown_and_restart_require_fresh_arming(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Clearing the tick consumer disarms the guard for the next start.

        Given an armed publisher whose tick consumer was cleared by shutdown,
        When the guard runs,
        Then it is disarmed and stale clocks spawn nothing.
        """
        publisher = self._publisher()
        _arm_liveness(publisher)
        publisher._tick_consumer_task = None
        publisher._last_message_at = 0.0
        monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 1000.0)
        publisher._check_feed_liveness()
        publisher._spawn_recovery.assert_not_called()
        assert publisher._startup_liveness_armed is False

    @pytest.mark.asyncio
    async def test_start_resets_arming(self) -> None:
        """Each start begins disarmed, even after a previous run armed it.

        Given an armed publisher whose base start is stubbed,
        When start runs,
        Then the guard is disarmed when the base start begins.
        """
        publisher = self._publisher()
        publisher._startup_liveness_armed = True
        observed: list[bool] = []

        async def base_start(_: MarketDataPublisherService) -> None:
            observed.append(publisher._startup_liveness_armed)

        with patch.object(MarketDataPublisherService, "start", base_start):
            await publisher.start()
        assert observed == [False]


def _trade_built_publisher(*, follows: bool = True) -> KrakenMarketDataPublisher:
    """Build a trade-built Spot publisher over a mocked exchange client.

    Args:
        follows: Value of ``spot_completion_follows_consumer``.

    Returns:
        The publisher; its client is a ``KrakenExchangeClient`` mock.
    """
    publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
    settings = _ShadowSettings(False, "trade_built")
    settings.spot_completion_follows_consumer = follows
    settings.trade_built_max_consumer_lag_seconds = 300
    publisher.settings = cast(AppSettings, settings)
    client = MagicMock(spec=KrakenExchangeClient)
    client.trade_candle_generation.return_value = 4
    client.trade_candle_queue_depth.return_value = 7
    client.trade_candle_producer_alive.return_value = True
    client.trade_candle_last_tick_age.return_value = 0.5
    client.trade_candle_producer_health.return_value = {"producer_alive": True}
    publisher._exchange_client = client
    return publisher


def _client_of(publisher: KrakenMarketDataPublisher) -> MagicMock:
    """Return a publisher's mocked exchange client.

    Args:
        publisher: Publisher built by :func:`_trade_built_publisher`.

    Returns:
        Its client mock.
    """
    return cast(MagicMock, publisher._exchange_client)


class TestSpotCompletionOverrides:
    """Spot completion follows its consumer only in trade-built mode."""

    def test_native_mode_keeps_every_hook_inert(self) -> None:
        """With the native OHLC source nothing of the trade-built stream applies.

        Given a Spot publisher with the native candle source,
        When the completion hooks are read,
        Then completion follows the wall clock, no generation, discard, bound or
            health exists, and supervision touches no client.
        """
        publisher = _trade_built_publisher()
        publisher.settings.spot_candle_source = "native"

        publisher._supervise_candle_producer()

        assert publisher._completion_follows_consumer() is False
        assert publisher._current_trade_candle_generation() is None
        assert publisher._discard_trade_candle_backlog() is None
        assert publisher._max_consumer_lag_seconds() == 0
        assert publisher._trade_candle_health() == {}
        _client_of(publisher).ensure_trade_candle_producer.assert_not_called()

    def test_trade_built_mode_reads_the_live_settings_and_the_client(self) -> None:
        """The mode, the bound and the generation come from settings and client.

        Given a trade-built Spot publisher,
        When the hooks are read, with the follow setting on and then off,
        Then they report the setting, the client's generation and the bound.
        """
        publisher = _trade_built_publisher()

        assert publisher._completion_follows_consumer() is True
        assert publisher._current_trade_candle_generation() == 4
        assert publisher._max_consumer_lag_seconds() == 300
        publisher.settings.spot_completion_follows_consumer = False
        assert publisher._completion_follows_consumer() is False

    def test_a_discard_needs_a_backlog(self) -> None:
        """An empty queue discards nothing.

        Given a trade-built Spot publisher whose queue holds items, then none,
        When a backlog discard is asked for each time,
        Then the client discards only the non-empty queue.
        """
        publisher = _trade_built_publisher()
        client = _client_of(publisher)
        client.discard_trade_candle_backlog.return_value = "lag-break"

        assert publisher._discard_trade_candle_backlog() == "lag-break"
        client.trade_candle_queue_depth.return_value = 0
        assert publisher._discard_trade_candle_backlog() is None
        client.discard_trade_candle_backlog.assert_called_once()

    def test_catchup_is_requested_only_when_it_runs(self) -> None:
        """The discard path asks the bounded catchup to reconcile.

        Given a publisher without and then with a catchup,
        When catchup is requested each time,
        Then only the running catchup receives the request.
        """
        publisher = _trade_built_publisher()
        publisher._request_candle_catchup()
        catchup = MagicMock()
        publisher._candle_catchup = catchup

        publisher._request_candle_catchup()

        catchup.request.assert_called_once()

    @pytest.mark.asyncio
    async def test_reconnect_refreshes_strategy_cache_once_before_normal_deadline(self) -> None:
        """A reconnect refreshes the strategy cache before its ordinary expiry.

        Given: A running catchup and an unexpired cache missing a new strategy pair.
        When: Repeated reconnect notifications coalesce into one pending replay.
        Then: One forced lookup learns the pair, and ordinary reads stay rate-limited.
        """
        publisher = _trade_built_publisher()
        publisher.running = True
        publisher.repository = MagicMock(spec=Repository)
        roster = ["BTC-USD", "ETH-USD"]
        btc_topic = "market.kraken.BTC-USD.candles.1h"
        eth_topic = "market.kraken.ETH-USD.candles.1h"
        read = AsyncMock(side_effect=[{btc_topic}, {btc_topic, eth_topic}])
        with (
            patch.object(kraken_module, "monotonic", return_value=100.0),
            patch.object(kraken_module, "list_running_strategy_inputs", read),
            patch.object(kraken_module, "list_valuation_symbols", AsyncMock(return_value=())),
            patch.object(kraken_module.KrakenCandleCatchup, "run", new=AsyncMock()),
        ):
            await asyncio.gather(*await publisher._start_extra_background_tasks(roster))
            assert publisher._catchup_strategy_priority(roster, ()) == []
            initial = publisher._strategy_symbol_refresh_task
            assert initial is not None
            await initial
            assert publisher._catchup_strategy_priority(roster, ()) == ["BTC-USD"]
            assert publisher._strategy_symbol_refresh_task is initial

            publisher._request_candle_catchup()
            refreshed = publisher._strategy_symbol_refresh_task
            assert refreshed is not None and refreshed is not initial
            publisher._request_candle_catchup()
            await refreshed
            publisher._request_candle_catchup()
            assert publisher._catchup_strategy_priority(roster, ()) == roster
            assert publisher._strategy_symbol_refresh_task is refreshed
            assert read.await_count == 2

            publisher.running = False
            assert publisher._refresh_catchup_strategy_symbols() is None

    def test_the_health_reports_state_queue_lag_and_producer(self) -> None:
        """The heartbeat can tell a lagging consumer from a stalled producer.

        Given a trade-built publisher progressing through 15:03 with one stale
            mark and a recorded lag,
        When its stream health is read twice,
        Then it reports the state, boundary, generation, queue depth, stale
            marks, lag and producer health, and the maximum lag restarts.
        """
        publisher = _trade_built_publisher()
        publisher._completion_clock = CompletionClock.PROGRESS
        publisher._completion_through = datetime(2026, 11, 11, 15, 3, tzinfo=UTC)
        publisher._stale_trade_candle_marks = 1
        publisher._consumer_lag_s = 2.0
        publisher._consumer_lag_max_s = 9.0

        assert publisher._trade_candle_health() == {
            "state": "progress",
            "completed_through": "2026-11-11T15:03:00+00:00",
            "generation": 4,
            "queue_depth": 7,
            "stale_marks": 1,
            "consumer_lag_s": 2.0,
            "consumer_lag_max_s": 9.0,
            "producer_alive": True,
        }
        publisher._completion_through = None
        health = publisher._trade_candle_health()
        assert (health["completed_through"], health["consumer_lag_max_s"]) == (None, None)

    @pytest.mark.asyncio
    async def test_the_watchdog_reads_the_delay_from_a_real_heartbeat(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The alert for a late feed depends on the shape of this heartbeat.

        Given a trade-built publisher whose newest finished minute ended ten
            minutes ago,
        When it sends one heartbeat,
        Then the tracker of the market-data watchdog reads that minute and the
            delay from it.
        """
        publisher = _trade_built_publisher()
        through = datetime.now(UTC) - timedelta(minutes=10)
        publisher._completion_clock = CompletionClock.PROGRESS
        publisher._completion_through = through
        publish = AsyncMock()
        monkeypatch.setattr(publisher, "_publish_heartbeat", publish)
        await publisher._heartbeat_tick("feed.kraken")
        assert publish.await_args is not None
        topic, heartbeat = publish.await_args.args
        tracker = FeedLagTracker()
        tracker.record(topic, heartbeat.publish_to(topic))
        reading = tracker._observations["kraken"].newest
        assert reading.completed_through == through
        assert timedelta(minutes=10) <= reading.lag < timedelta(minutes=11)

    def test_a_reset_is_recorded_as_a_break_of_the_stream(self) -> None:
        """A feed break waits for the new generation and arms the emitter.

        Given a progressing trade-built publisher with an emitter and a catchup,
        When the spot feed break suspension runs,
        Then the client's reset break is noted, the state waits, the emitter's
            trade break is armed at its popped boundary, and catchup is
            requested.
        """
        publisher = _trade_built_publisher()
        publisher._completion_clock = CompletionClock.PROGRESS
        emitter = MagicMock(spec=MinuteCompletionEmitter)
        publisher._minute_emitter = emitter
        catchup = MagicMock()
        publisher._candle_catchup = catchup
        popped = datetime(2026, 11, 11, 15, 3, tzinfo=UTC)
        _client_of(publisher).reset_trade_candle_epoch.return_value = TradeCandleBreak(
            reason=TradeCandleBreakReason.RESET,
            generation=5,
            lost_bars=0,
            lost_from=None,
            lost_through=None,
            builder_kept=False,
            arm_after=popped,
        )

        publisher._suspend_candle_synthesis_across_break()

        assert publisher._completion_clock is CompletionClock.WAITING
        emitter.mark_trade_break.assert_called_once_with(arm_after=int(popped.timestamp()))
        catchup.request.assert_called_once()


class TestSpotProducerSupervision:
    """A stopped producer is restarted; a stalled one is reported."""

    def test_a_stalled_producer_warns_at_most_once_a_minute(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An alive producer without ticks is visible without flooding the log.

        Given an alive producer whose last tick is 11 s old,
        When supervision runs three times, the last one minute later,
        Then the producer is ensured each time and the warning fires twice.
        """
        publisher = _trade_built_publisher()
        client = _client_of(publisher)
        client.trade_candle_last_tick_age.return_value = 11.0
        clock = [100.0]
        monkeypatch.setattr(kraken_module, "monotonic", lambda: clock[0])
        warnings: list[str] = []
        sink = logger.add(lambda message: warnings.append(str(message)), level="WARNING")
        try:
            publisher._supervise_candle_producer()
            clock[0] = 130.0
            publisher._supervise_candle_producer()
            clock[0] = 161.0
            publisher._supervise_candle_producer()
        finally:
            logger.remove(sink)

        assert client.ensure_trade_candle_producer.call_count == 3
        assert sum("last tick is 11.0s old" in line for line in warnings) == 2

    @pytest.mark.parametrize(
        ("alive", "age"),
        [(True, 10.0), (True, None), (False, 30.0)],
    )
    def test_a_ticking_unstarted_or_dead_producer_does_not_warn(
        self, alive: bool, age: float | None
    ) -> None:
        """Only an alive producer that stopped ticking is stalled.

        Given a producer that ticked within the bound, never ticked, or died,
        When supervision runs,
        Then the producer is ensured and nothing is logged as stalled.

        Args:
            alive: Whether the producer task is alive.
            age: Age of its last tick, or ``None``.
        """
        publisher = _trade_built_publisher()
        client = _client_of(publisher)
        client.trade_candle_producer_alive.return_value = alive
        client.trade_candle_last_tick_age.return_value = age

        publisher._supervise_candle_producer()

        client.ensure_trade_candle_producer.assert_called_once()
        assert publisher._producer_stall_warned_at is None


_PRODUCER = "_trade_built_candle_aggregator"
"""Name of the client's producer coroutine, replaced by the shadow-stream test."""


async def _idle_producer() -> None:
    """Stand in for the producer task; the test runs every producer tick itself."""
    await asyncio.Event().wait()


async def _until(predicate: Callable[[], bool]) -> None:
    """Yield to the loop until a condition holds.

    Args:
        predicate: Condition to wait for.

    Raises:
        AssertionError: When the condition does not hold within two seconds.
    """
    for _attempt in range(200):
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition not reached")


def _real_trade_built_client(
    monkeypatch: pytest.MonkeyPatch, settings: _ShadowSettings, *, maxsize: int
) -> KrakenExchangeClient:
    """Build a real client whose trade-built stream the test drives by hand.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        settings: Settings the client reads.
        maxsize: Capacity of the trade-built queue.

    Returns:
        A client with an idle producer and an empty bounded queue.
    """
    client = KrakenExchangeClient.__new__(KrakenExchangeClient)
    client.settings = cast(AppSettings, settings)
    client._trade_built_candle_builder = TradeCandleBuilder(interval_seconds=60)
    client._trade_built_candle_queue = asyncio.Queue(maxsize=maxsize)
    client._trade_built_candle_aggregator_task = None
    client._trade_built_candles_enabled = False
    client._trade_candle_generation = 0
    client._trade_candle_marked_through = None
    client._trade_candle_popped_through = None
    client._trade_candle_overflow = None
    client._trade_candle_pending_break = None
    client._trade_candle_reset_listener = None
    client._trade_candle_last_tick_at = None
    client._trade_candle_overflows = 0
    client._trade_candle_discards = 0
    client._trade_candle_lost_bars = 0
    client._trade_candle_producer_restarts = 0
    monkeypatch.setattr(client, _PRODUCER, _idle_producer)
    return client


class TestShadowConsumerOnTheRealStream:
    """Native mode: the shadow consumer reads the real bars-only iterator."""

    @pytest.mark.asyncio
    async def test_every_surviving_bar_reaches_the_shadow_table_and_nothing_else(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Marks never reach the shadow table, and an overflow loses only what it says.

        Given a queue of three items and producer ticks whose marks and bars
            overflow it once,
        When the shadow consumer reads the stream,
        Then it writes every bar that was queued before the overflow or after
            the break, writes no mark, and the break counts the two bars it lost.
        """
        settings = _ShadowSettings(True, "native")
        client = _real_trade_built_client(monkeypatch, settings, maxsize=3)
        publisher = KrakenMarketDataPublisher(symbols=["*"])
        publisher.settings = cast(AppSettings, settings)
        repository = _ShadowRepository()
        publisher.repository = cast(Repository, repository)
        publisher._exchange_client = client
        publisher.running = True
        publisher._ensure_instrument = AsyncMock(
            return_value="00000000-0000-7000-8000-000000000501"
        )
        publisher._should_persist_row = MagicMock(return_value=True)
        m = datetime(2026, 11, 11, 15, 0, tzinfo=UTC)

        def _tick(minutes_after: int, bars: list[CandleUpdate]) -> None:
            """Run one producer tick that pops exactly these bars.

            Args:
                minutes_after: Whole minutes after the reference minute, plus 13 s.
                bars: Bars the builder pops at this tick.
            """
            monkeypatch.setattr(
                client._trade_built_candle_builder, "pop_completed", lambda _cutoff: bars
            )
            client._produce_trade_candle_tick(m + timedelta(minutes=minutes_after, seconds=13))

        def _minute_bar(symbol: str, minutes_after: int) -> CandleUpdate:
            """Build a trade-built bar of a symbol and minute.

            Args:
                symbol: Native symbol.
                minutes_after: Whole minutes after the reference minute.

            Returns:
                A complete 1m bar.
            """
            return replace(
                _shadow_candle(symbol), interval_begin=m + timedelta(minutes=minutes_after)
            )

        _tick(1, [_minute_bar("BTC-USD", 0)])
        loop = asyncio.create_task(publisher._shadow_candle_loop(["*"]))
        await _until(lambda: len(repository.shadow_rows) == 1)
        _tick(2, [_minute_bar("BTC-USD", 1), _minute_bar("ETH-USD", 1)])
        _tick(3, [_minute_bar("BTC-USD", 2)])
        await _until(lambda: client._trade_candle_generation == 1)
        _tick(4, [_minute_bar("BTC-USD", 3)])
        await _until(lambda: len(repository.shadow_rows) == 3)
        loop.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await loop

        written = [(rows[0]["open_at"], rows[0]["timestamp"]) for rows in repository.shadow_rows]
        assert [opened for opened, _author in written] == [
            m,
            m + timedelta(minutes=1),
            m + timedelta(minutes=3),
        ]
        assert client._trade_candle_overflows == 1
        assert client._trade_candle_lost_bars == 2
        assert repository.live_rows == []


def _spot_1m_row(instrument_id: str, t0: datetime, minute_offset: int) -> CandleUpsertRow:
    """Build one complete 1m Spot fixture candle row at ``t0 + minute_offset`` minutes."""
    opened = t0 + timedelta(minutes=minute_offset)
    return cast(
        CandleUpsertRow,
        {
            "instrument_public_id": instrument_id,
            "timeframe": "1m",
            "open_at": opened,
            "timestamp": opened + timedelta(minutes=1),
            "session_id": "spot-fixture",
            "sequence_id": minute_offset + 1,
            "open": 100.0,
            "high": 100.0,
            "low": 100.0,
            "close": 100.0,
            "volume": 1.0,
            "vwap": 100.0,
            "trades": 1,
            "source": "calculated",
            "complete": True,
        },
    )


async def _seed_spot_repair_repo(tmp_path: Path, t0: datetime) -> tuple[SQLAlchemyRepository, str]:
    """Create a SQLite repository seeded with ``BTC-USD`` Spot 1m bars missing minute 2."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'spot_announce.db'}")
    await repo.create_all()
    symbol_id, instrument_id = str(uuid7()), str(uuid7())
    async with repo.session() as session:
        session.add(
            Symbol(
                public_id=symbol_id,
                native_symbol="BTC-USD",
                base="BTC",
                quote="USD",
                created_at=t0,
                timestamp=t0,
                session_id="spot-fixture",
                sequence_id=1,
            )
        )
        session.add(
            Instrument(
                public_id=instrument_id,
                symbol_public_id=symbol_id,
                exchange=ExchangeEnum.KRAKEN,
                timestamp=t0,
                session_id="spot-fixture",
                sequence_id=1,
            )
        )
        await session.commit()
    await repo.upsert_candles([_spot_1m_row(instrument_id, t0, i) for i in (0, 1, 3, 4)])
    return repo, instrument_id


def _build_spot_voided_publisher(
    repo: SQLAlchemyRepository,
    instrument_id: str,
    t0: datetime,
    clocks: tuple[Callable[[], datetime], Callable[[], float]],
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[KrakenMarketDataPublisher, list[tuple[str, CandleData]]]:
    """Build a Spot publisher wired to ``repo`` and controllable simulated clocks."""
    utc_now_fn, mono_now_fn = clocks

    class _ClockDatetime(datetime):
        """Frozen UTC clock delegating to ``utc_now_fn``."""

        @classmethod
        def now(cls, tz: object = None) -> datetime:
            """Return the simulated UTC time."""
            return utc_now_fn()

    pub = KrakenMarketDataPublisher(symbols=["BTC-USD"])
    pub.settings = MagicMock(
        timeframes=["1m", "5m"],
        candle_minute_completion=False,
        live_candle_publish_mode="all",
        exchange_publish_enabled=True,
        spot_candle_source="candle",
        spot_completion_follows_consumer=False,
    )
    pub.repository = repo
    pub._candle_aggregator = CandleAggregator(["5m"], live_epoch=t0, forward_fill=True)
    pub._instrument_cache["BTC-USD"] = instrument_id
    pub._instrument_id_to_symbol[instrument_id] = "BTC-USD"

    published: list[tuple[str, CandleData]] = []

    async def _capture(topic: str, message: CandleData) -> int:
        published.append((topic, message))
        return 1

    monkeypatch.setattr(pub, "_publish_message", _capture)
    monkeypatch.setattr(base_module, "datetime", _ClockDatetime)
    monkeypatch.setattr(base_module, "monotonic", mono_now_fn)
    return pub, published


@pytest.mark.asyncio
async def test_spot_voided_5m_parked_repair_publishes_external_write_before_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Announceable Spot voided repairs keep 15s checks and publish external writes on time.

    Given: A voided Spot 5m window closing at T+300s (announceable through T+600s) missing one
        1m row in SQLite when parked at T+301s, plus an already-expired voided 5m window.
    When: An external writer commits the missing 1m row at T+360s without triggering an in-process
        wake, and due repairs execute as time advances before T+600s and after T+900s.
    Then: The announceable repair retries every 15s instead of waiting ~10m, persists and
        publishes the live recovered 5m candle before T+600s, and expired voided windows
        switch back to the spread ~10m fallback.
    """
    t0 = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    utc_now = [t0 + timedelta(seconds=330)]
    mono_now = [1000.0]

    repo, instrument_id = await _seed_spot_repair_repo(tmp_path, t0)
    try:
        pub, published = _build_spot_voided_publisher(
            repo, instrument_id, t0, (lambda: utc_now[0], lambda: mono_now[0]), monkeypatch
        )
        key = _CandleRepairKey("BTC-USD", "5m", t0)
        pub._voided_candle_windows.add(key)
        pub._schedule_seeded_incomplete_candle_repair_key(
            key, frozenset(t0 + timedelta(minutes=i) for i in range(5)), historical_only=True
        )

        await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        pending = pub._pending_candle_repairs[key]
        assert pending.waiting_for_source is True
        assert pending.attempts == 0
        assert pending.recovery_retry_at == 1000.0 + _RECOVERED_CANDLE_RETRY_S

        utc_now[0] = t0 + timedelta(seconds=360)
        mono_now[0] = 1059.0
        await repo.upsert_candles([_spot_1m_row(instrument_id, t0, 2)])

        utc_now[0] = t0 + timedelta(seconds=361)
        mono_now[0] = 1060.0
        await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)

        assert key not in pub._pending_candle_repairs
        assert key not in pub._voided_candle_windows
        assert len(published) == 1
        assert published[0][0] == "market.kraken.BTC-USD.candles.5m"
        assert published[0][1].complete is True and published[0][1].open_at == t0

        expired_window = t0 + timedelta(minutes=5)
        expired_key = _CandleRepairKey("BTC-USD", "5m", expired_window)
        utc_now[0] = t0 + timedelta(seconds=901)
        mono_now[0] = 1600.0
        pub._voided_candle_windows.add(expired_key)
        pub._schedule_seeded_incomplete_candle_repair_key(
            expired_key,
            frozenset(expired_window + timedelta(minutes=i) for i in range(5)),
            historical_only=True,
        )
        await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        assert pub._pending_candle_repairs[expired_key].recovery_retry_at >= (
            1600.0 + _PARKED_REPAIR_SLOW_RETRY_S
        )
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("overlap", ["none", "every 4th read", "every read", "in window"])
async def test_spot_voided_5m_overlapping_commits_charge_zero_attempts_and_publish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, overlap: str
) -> None:
    """Announceable voided 5m repairs charge zero attempts and survive overlapping commits.

    Given: A voided Spot 5m window closing at T+300s (announceable through T+600s) whose
        missing 1m row is written externally at T+560s.
    When: Live 1m commits arrive during reads outside the window (none, every 4th read,
        every read) or inside the window before T+560s.
    Then: Zero repair attempts are charged in every overlap mode, the repair stays alive
        until T+560s, and the recovered candle is published live at T+560s (or within 15s when
        in-window bumps shift the 15s recovery rhythm).
    """
    t0 = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    clock = [301.0]
    repo, iid = await _seed_spot_repair_repo(tmp_path, t0)
    try:
        pub, published = _build_spot_voided_publisher(
            repo,
            iid,
            t0,
            (lambda: t0 + timedelta(seconds=clock[0]), lambda: 5000.0 + clock[0]),
            monkeypatch,
        )
        key = _CandleRepairKey("BTC-USD", "5m", t0)
        pub._schedule_voided_candle_recoveries([key])
        reads = 0
        max_attempts = 0
        real_get_candles = repo.get_candles

        async def _slow_get_candles(*args: object, **kwargs: object) -> object:
            """Simulate overlapping 1m commits during in-flight repair reads."""
            nonlocal reads
            rows = await real_get_candles(*args, **kwargs)
            reads += 1
            if overlap == "in window" and reads <= 10:
                pub._note_committed_1m_candles("BTC-USD", {t0 + timedelta(minutes=1)})
            elif overlap == "every read" or (overlap == "every 4th read" and reads % 4 == 0):
                pub._note_committed_1m_candles("BTC-USD", {t0 + timedelta(minutes=300 + reads)})
            return rows

        monkeypatch.setattr(repo, "get_candles", _slow_get_candles)
        written = False
        published_sec: int | None = None
        for sec in range(302, 600):
            clock[0] = float(sec)
            if sec == 560 and not written:
                await repo.upsert_candles([_spot_1m_row(iid, t0, 2)])
                written = True
            if pub._next_candle_repair_at <= 5000.0 + sec or pub._candle_repair_event.is_set():
                pub._candle_repair_event.clear()
                await pub._run_due_candle_repairs(ExchangeEnum.KRAKEN)
            if published and published_sec is None:
                published_sec = sec
            pending = pub._pending_candle_repairs.get(key)
            if pending is not None:
                max_attempts = max(max_attempts, pending.attempts)

        assert max_attempts == 0
        assert published_sec is not None
        if overlap == "in window":
            assert 560 <= published_sec <= 575
        else:
            assert published_sec == 560
        assert len(published) == 1
        assert key not in pub._pending_candle_repairs
    finally:
        await repo.engine.dispose()
