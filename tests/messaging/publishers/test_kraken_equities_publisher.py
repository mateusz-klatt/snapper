"""Unit tests for KrakenEquitiesMarketDataPublisher."""

import asyncio
from collections import deque
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import PropertyMock
from unittest.mock import patch

import pytest

from snapper.config.settings import AppSettings
from snapper.core.types import ExchangeEnum
from snapper.infrastructure.exchanges.contracts import CandleUpdate
from snapper.infrastructure.exchanges.implementations import kraken_equities as ke
from snapper.infrastructure.exchanges.implementations.kraken_equities import (
    KrakenEquitiesExchangeClient,
)
from snapper.infrastructure.network import egress_pool
from snapper.infrastructure.network.egress_context import _CURRENT_PUBLISHER
from snapper.infrastructure.network.egress_models import EgressPoolConfig
from snapper.infrastructure.network.egress_models import RouteConfig
from snapper.infrastructure.network.egress_pool import EgressPool
from snapper.messaging.publishers import base as base_module
from snapper.messaging.publishers import kraken_equities as equities_module
from snapper.messaging.publishers.candle_aggregator import CandleAggregator
from snapper.messaging.publishers.kraken_equities import KrakenEquitiesMarketDataPublisher
from snapper.messaging.publishers.kraken_equities import _is_cme_closed


@pytest.fixture
def public_pool(monkeypatch: pytest.MonkeyPatch) -> EgressPool:
    """Install a public route shared by the publisher and its exchange client."""
    pool = EgressPool(
        EgressPoolConfig(
            routes=[RouteConfig(id="vpn", kind="socks5", proxy_url="socks5h://egress:1081")]
        )
    )
    monkeypatch.setattr(egress_pool, "_POOL_HOLDER", [pool])
    return pool


class TestKrakenEquitiesMarketDataPublisher:
    """Tests for KrakenEquitiesMarketDataPublisher functionality."""

    def test_create_exchange_client_returns_equities_client(self) -> None:
        """Verify factory method creates KrakenEquitiesExchangeClient.

        Given: A KrakenEquitiesMarketDataPublisher instance,
        When: _create_exchange_client is called,
        Then: Returns a KrakenEquitiesExchangeClient instance.
        """
        publisher = KrakenEquitiesMarketDataPublisher(symbols=["CLM6-NYMEX"])
        with patch(
            "snapper.messaging.publishers.kraken_equities.KrakenEquitiesExchangeClient"
        ) as mock_cls:
            mock_cls.return_value = MagicMock(spec=KrakenEquitiesExchangeClient)
            client = publisher._create_exchange_client()
            assert isinstance(client, KrakenEquitiesExchangeClient)
        mock_cls.assert_called_once_with(
            repository=None,
            realtime_ws_enabled=False,
            realtime_wallet_public_id="",
        )

    def test_create_exchange_client_passes_realtime_settings(self) -> None:
        """Verify factory method wires DB-backed realtime settings.

        Given: A started publisher with repository and settings installed,
        When: _create_exchange_client is called,
        Then: The client receives repository plus realtime auth settings.
        """
        publisher = KrakenEquitiesMarketDataPublisher(symbols=["CLM6-NYMEX"])
        repository = MagicMock()
        settings = MagicMock(spec=AppSettings)
        settings.kraken_equities_realtime_ws_enabled = True
        settings.kraken_equities_realtime_wallet_public_id = "wallet-1"
        publisher.repository = repository
        publisher.settings = settings

        with patch(
            "snapper.messaging.publishers.kraken_equities.KrakenEquitiesExchangeClient"
        ) as mock_cls:
            mock_cls.return_value = MagicMock(spec=KrakenEquitiesExchangeClient)
            client = publisher._create_exchange_client()
            assert isinstance(client, KrakenEquitiesExchangeClient)
        mock_cls.assert_called_once_with(
            repository=repository,
            realtime_ws_enabled=True,
            realtime_wallet_public_id="wallet-1",
        )

    def test_realtime_settings_default_when_db_unavailable(self) -> None:
        """Bootstrap-only settings keep realtime disabled."""
        publisher = KrakenEquitiesMarketDataPublisher(symbols=["CLM6-NYMEX"])
        settings = MagicMock(spec=AppSettings)
        publisher.settings = settings
        with (
            patch.object(
                type(settings),
                "kraken_equities_realtime_ws_enabled",
                new_callable=PropertyMock,
                create=True,
            ) as enabled_prop,
            patch.object(
                type(settings),
                "kraken_equities_realtime_wallet_public_id",
                new_callable=PropertyMock,
                create=True,
            ) as wallet_prop,
        ):
            enabled_prop.side_effect = RuntimeError("no db")
            wallet_prop.side_effect = RuntimeError("no db")
            assert publisher._kraken_equities_realtime_ws_enabled() is False
            assert publisher._kraken_equities_realtime_wallet_public_id() == ""

    def test_get_exchange_name_returns_kraken_equities(self) -> None:
        """Verify exchange name returns 'kraken_equities'.

        Given: A KrakenEquitiesMarketDataPublisher instance,
        When: _get_exchange_name is called,
        Then: Returns 'kraken_equities'.
        """
        publisher = KrakenEquitiesMarketDataPublisher(symbols=["CLM6-NYMEX"])
        assert publisher._get_exchange_name() == "kraken_equities"

    def test_candle_source_for_returns_calculated(self) -> None:
        """Verify equities 1m bars are tagged calculated (trade-built).

        Given: A KrakenEquitiesMarketDataPublisher instance,
        When: _candle_source_for is called for 1m,
        Then: Returns 'calculated' (Snapper-computed, not venue OHLC).
        """
        publisher = KrakenEquitiesMarketDataPublisher(symbols=["CLM6-NYMEX"])
        assert publisher._candle_source_for("1m") == "calculated"

    def test_validate_symbols_filters_invalid(self) -> None:
        """Verify invalid symbols are filtered out.

        Given: Publisher and symbols including one that raises ValueError,
        When: _validate_symbols is called,
        Then: Invalid symbols are excluded.
        """
        publisher = KrakenEquitiesMarketDataPublisher(symbols=[])

        def _lookup(s: str) -> str:
            if s == "INVALID":
                raise ValueError("unknown")
            return s

        with patch(
            "snapper.messaging.publishers.kraken_equities.native_to_kraken_equities_ws",
            side_effect=_lookup,
        ):
            valid = publisher._validate_symbols(["CLM6-NYMEX", "INVALID", "GCQ6-COMEX"])
        assert valid == ["CLM6-NYMEX", "GCQ6-COMEX"]

    def test_validate_symbols_removes_duplicates(self) -> None:
        """Verify duplicate symbols are removed.

        Given: Symbols list with duplicates,
        When: _validate_symbols is called,
        Then: Duplicates removed.
        """
        publisher = KrakenEquitiesMarketDataPublisher(symbols=[])
        with patch(
            "snapper.messaging.publishers.kraken_equities.native_to_kraken_equities_ws",
            return_value="CLM6.NYMEX",
        ):
            valid = publisher._validate_symbols(["CLM6-NYMEX", "CLM6-NYMEX", "GCQ6-COMEX"])
        assert len(valid) == 2
        assert valid == ["CLM6-NYMEX", "GCQ6-COMEX"]

    def test_validate_symbols_wildcard_expands_to_catalog(self) -> None:
        """Verify ``["*"]`` expands to the full catalog of equities symbols.

        Given: Publisher and ``symbols=["*"]`` request,
        When: _validate_symbols is called,
        Then: The full list returned by
            ``get_available_kraken_equities_symbols`` is returned verbatim.
            Mirrors the spot/futures wildcard pattern — Kraken
            Equities WS has no server-side wildcard, so expansion
            happens client-side.
        """
        publisher = KrakenEquitiesMarketDataPublisher(symbols=[])
        catalog = ["CLM6-NYMEX", "GCQ6-COMEX", "ESZ6-CME"]
        with patch(
            "snapper.messaging.publishers.kraken_equities.get_available_kraken_equities_symbols",
            return_value=catalog,
        ):
            valid = publisher._validate_symbols(["*"])
        assert valid == catalog

    def test_get_max_symbols_per_connection_returns_zero(self) -> None:
        """Verify Kraken Equities WS has no documented symbol limit.

        Given: A KrakenEquitiesMarketDataPublisher instance,
        When: _get_max_symbols_per_connection is called,
        Then: Returns 0 (unlimited).
        """
        publisher = KrakenEquitiesMarketDataPublisher(symbols=["CLM6-NYMEX"])
        assert publisher._get_max_symbols_per_connection() == 0

    def test_get_default_parameters_from_settings(self) -> None:
        """Verify default parameters extracts kraken_equities symbols.

        Given: Settings with instruments.kraken_equities containing symbols,
        When: get_default_parameters is called,
        Then: Returns dict with those symbols.
        """
        mock_settings = MagicMock(spec=AppSettings)
        mock_settings.instruments = {
            "kraken_equities": ["CLM6-NYMEX"],
            "kraken": ["BTC-USD"],
        }
        params = KrakenEquitiesMarketDataPublisher.get_default_parameters(mock_settings)
        assert params == {"symbols": ["CLM6-NYMEX"]}

    def test_get_default_parameters_with_empty_list(self) -> None:
        """Verify default parameters handles empty instrument list.

        Given: Settings with empty kraken_equities instruments,
        When: get_default_parameters is called,
        Then: Returns dict with empty symbols list.
        """
        mock_settings = MagicMock(spec=AppSettings)
        mock_settings.instruments = {"kraken_equities": [], "kraken": ["BTC-USD"]}
        params = KrakenEquitiesMarketDataPublisher.get_default_parameters(mock_settings)
        assert params == {"symbols": []}

    def test_get_default_parameters_with_missing_key(self) -> None:
        """Verify default parameters handles missing kraken_equities key.

        Given: Settings without kraken_equities key in instruments,
        When: get_default_parameters is called,
        Then: Returns dict with empty symbols list.
        """
        mock_settings = MagicMock(spec=AppSettings)
        mock_settings.instruments = {"kraken": ["BTC-USD"]}
        params = KrakenEquitiesMarketDataPublisher.get_default_parameters(mock_settings)
        assert params == {"symbols": []}

    @pytest.mark.asyncio
    async def test_candle_loop_is_noop(self) -> None:
        """Candle loop does nothing since Kraken Equities has no WS candle feed.

        Given: A KrakenEquitiesMarketDataPublisher instance,
        When: _candle_loop is called,
        Then: Returns immediately without error.
        """
        publisher = KrakenEquitiesMarketDataPublisher(symbols=["CLM6-NYMEX"])
        await publisher._candle_loop(["CLM6-NYMEX"], "1m")

    def test_threshold_zero_during_cme_closure(self) -> None:
        """Equities liveness recovery is disabled during CME closure.

        Given: The CME schedule helper reports a closure,
        When: The liveness threshold is read,
        Then: The publisher returns zero to disable recovery.
        """
        publisher = KrakenEquitiesMarketDataPublisher(symbols=["CLM6-NYMEX"])
        with patch.object(equities_module, "_is_cme_closed", return_value=True):
            assert publisher._get_liveness_recovery_threshold_s() == 0

    def test_threshold_during_cme_open(self) -> None:
        """Equities liveness recovery uses the venue threshold while open.

        Given: The CME schedule helper reports an open market,
        When: The liveness threshold is read,
        Then: The publisher returns the Equities 120 second threshold.
        """
        publisher = KrakenEquitiesMarketDataPublisher(symbols=["CLM6-NYMEX"])
        with patch.object(equities_module, "_is_cme_closed", return_value=False):
            assert publisher._get_liveness_recovery_threshold_s() == 120

    def test_market_schedule_state_reports_closure_and_reopen(self) -> None:
        """During a CME closure the heartbeat carries closed + next reopen.

        Given: A Saturday instant inside the weekend closure
            (2026-05-23 12:00 UTC),
        When: The heartbeat market-schedule hook is read,
        Then: It reports market-closed with the Sunday 22:00 UTC reopen so
            the heartbeat surfaces expected silence instead of a fault.
        """
        publisher = KrakenEquitiesMarketDataPublisher(symbols=["CLM6-NYMEX"])
        assert publisher._market_schedule_state(datetime(2026, 5, 23, 12, 0, tzinfo=UTC)) == (
            True,
            datetime(2026, 5, 24, 22, 0, tzinfo=UTC),
        )

    def test_market_schedule_state_open_reports_no_closure(self) -> None:
        """While the venue is open the hook reports no closure and no reopen.

        Given: A Friday afternoon instant before the 16:00 CT break
            (2026-05-22 20:59 UTC),
        When: The heartbeat market-schedule hook is read,
        Then: It reports ``(False, None)`` so the heartbeat behaves as a
            normal live feed.
        """
        publisher = KrakenEquitiesMarketDataPublisher(symbols=["CLM6-NYMEX"])
        assert publisher._market_schedule_state(datetime(2026, 5, 22, 20, 59, tzinfo=UTC)) == (
            False,
            None,
        )

    @pytest.mark.parametrize(
        ("now_utc", "expected"),
        [
            (datetime(2026, 5, 23, 12, 0, tzinfo=UTC), True),
            (datetime(2026, 5, 24, 21, 59, tzinfo=UTC), True),
            (datetime(2026, 5, 24, 22, 1, tzinfo=UTC), False),
            (datetime(2026, 5, 18, 20, 59, tzinfo=UTC), False),
            (datetime(2026, 5, 18, 21, 1, tzinfo=UTC), True),
            (datetime(2026, 5, 18, 21, 59, tzinfo=UTC), True),
            (datetime(2026, 5, 18, 22, 1, tzinfo=UTC), False),
            (datetime(2026, 5, 25, 18, 0, tzinfo=UTC), True),
            (datetime(2026, 5, 25, 22, 1, tzinfo=UTC), False),
            (datetime(2026, 5, 22, 20, 59, tzinfo=UTC), False),
            (datetime(2026, 5, 22, 21, 59, tzinfo=UTC), True),
            (datetime(2026, 5, 22, 22, 1, tzinfo=UTC), True),
        ],
    )
    def test_is_cme_closed_for_each_window_boundary(
        self,
        now_utc: datetime,
        expected: bool,
    ) -> None:
        """CME schedule helper matches weekend and daily-break boundaries.

        Given: Representative UTC datetimes around the CME closure
            windows on a plain Monday (2026-05-18), the weekend, and
            Memorial Day (2026-05-25 — the shared calendar's holiday
            table halts it at 12:00 CT and reopens 17:00 CT same day),
        When: _is_cme_closed is evaluated,
        Then: It reports closed only inside the approved windows — the
            shared calendar treats Friday 21:00-22:00 UTC as closed (the
            daily break rolls into the weekend), unlike the old local
            helper whose Friday branch only tested the weekend rule.
        """
        assert _is_cme_closed(now_utc) is expected

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("public_pool")
    async def test_attempt_liveness_recovery_disconnects_and_ensures(self) -> None:
        """Equities liveness recovery rebuilds the websocket client.

        Given: An Equities publisher with an attached exchange client,
        When: Liveness recovery is attempted,
        Then: The client disconnects and reconnects its websocket.
        """
        publisher = KrakenEquitiesMarketDataPublisher(symbols=["CLM6-NYMEX"])
        client = MagicMock()
        client.disconnect = AsyncMock()
        client.connect = AsyncMock()
        client._ensure_ws_connected = AsyncMock()
        publisher._exchange_client = client
        await publisher._attempt_liveness_recovery("stale")
        client.disconnect.assert_awaited_once()
        client.connect.assert_awaited_once()
        client._ensure_ws_connected.assert_awaited_once()

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("public_pool")
    async def test_liveness_recovery_reopens_lifecycle_for_auth_demotion(self) -> None:
        """Realtime liveness rebuild allows later auth rejection demotion."""
        publisher = KrakenEquitiesMarketDataPublisher(symbols=["CLM6-NYMEX"])
        client = KrakenEquitiesExchangeClient(realtime_ws_enabled=True)
        publisher._exchange_client = client
        auth_ws = AsyncMock()
        public_ws = AsyncMock()

        async def _prepare_auth() -> bool:
            client._ws_auth_active = True
            client._ws_token = "token-1"
            client._ws_token_refresh_at = ke.monotonic() + 100.0
            client._ws_token_expires_at = ke.monotonic() + 200.0
            return True

        ack = {
            "method": "subscribe",
            "result": {
                "channel": "ticker",
                "symbol": "CLM6.NYMEX",
                "snapshot": True,
            },
            "success": False,
            "error": "invalid token",
        }
        try:
            with (
                patch.object(client, "_prepare_realtime_ws_auth", side_effect=_prepare_auth),
                patch.object(client, "_force_sdk_public_endpoint", return_value=True),
                patch.object(client, "_disable_sdk_reconnect_replay_for_auth", return_value=True),
                patch(
                    "snapper.infrastructure.exchanges.implementations.kraken_equities."
                    "SpotWSClient",
                    side_effect=[auth_ws, public_ws],
                ) as ws_cls,
            ):
                await publisher._attempt_liveness_recovery("stale")
                assert client._ws_closing is False
                assert client._ws_client is auth_ws
                await client._on_ws_message(ack)
                task = client._ws_public_demotion_task
                assert task is not None
                await asyncio.wait_for(task, timeout=1.0)

            assert [call.kwargs["ws_url"] for call in ws_cls.call_args_list] == [
                ke._WS_AUTH_URL,
                ke._WS_URL,
            ]
            auth_ws.close.assert_awaited_once()
            public_ws.start.assert_awaited_once()
            assert client._ws_client is public_ws
            assert client._ws_auth_active is False
        finally:
            await client.disconnect()

    async def test_equities_recovery_preserves_the_existing_sdk_during_vpn_wait(
        self, public_pool: EgressPool, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The SDK keeps ownership of its reconnect throughout route exhaustion."""
        publisher = KrakenEquitiesMarketDataPublisher(symbols=["CLM6-NYMEX"])
        client = KrakenEquitiesExchangeClient()
        sdk = MagicMock(close=AsyncMock())
        client._ws_client = sdk
        publisher._exchange_client = client
        publisher._last_message_at = 0.0
        monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 1_501.0)
        public_pool._quarantine_route("vpn", datetime.now(UTC) + timedelta(seconds=30), "http-429")

        await publisher._attempt_liveness_recovery("stale")
        assert public_pool.is_waiting_for_public_vpn("kraken_equities")
        publisher._check_feed_liveness()
        sdk.close.assert_not_awaited()
        assert client._ws_client is sdk
        assert not client._ws_closing

    @pytest.mark.parametrize("has_socket", [False, True])
    async def test_equities_recovery_waits_for_vpn_then_reconnects_without_dark_exit(
        self, has_socket: bool, public_pool: EgressPool, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An empty slot or a route lost during teardown waits for egress and reconnects."""
        publisher = KrakenEquitiesMarketDataPublisher(symbols=["CLM6-NYMEX"])
        client = KrakenEquitiesExchangeClient()
        publisher._exchange_client = client
        publisher._last_message_at = 0.0
        monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: 1_501.0)
        monkeypatch.setattr(publisher, "_get_liveness_recovery_threshold_s", lambda: 120)

        async def lose_route() -> None:
            """Quarantine the only VPN when the socket closes or before recovery starts."""
            public_pool._quarantine_route(
                "vpn", datetime.now(UTC) + timedelta(seconds=30), "http-429"
            )

        if has_socket:
            client._ws_client = MagicMock(close=AsyncMock(side_effect=lose_route))
        else:
            await lose_route()
        waiting = asyncio.Event()
        released = asyncio.Event()

        async def hold_wait(_delay: float) -> None:
            """Hold the real route waiter until the test releases the VPN."""
            waiting.set()
            await released.wait()

        sdk = MagicMock(start=AsyncMock(), close=AsyncMock())
        monkeypatch.setattr(ke, "SpotWSClient", MagicMock(return_value=sdk))
        monkeypatch.setattr(egress_pool.asyncio, "sleep", hold_wait)
        recovery = asyncio.create_task(publisher._attempt_liveness_recovery("stale"))
        try:
            await asyncio.wait_for(waiting.wait(), timeout=1.0)
            assert public_pool.is_waiting_for_public_vpn("kraken_equities")
            publisher._check_feed_liveness()
            assert client._ws_client is None
            assert not client._ws_closing
            sdk.start.assert_not_awaited()
            public_pool._states["vpn"].quarantine_until = None
            released.set()
            await asyncio.wait_for(recovery, timeout=1.0)
            sdk.start.assert_awaited_once()
            assert client._ws_client is sdk
            assert not client._ws_closing
            assert not public_pool.is_waiting_for_public_vpn("kraken_equities")
        finally:
            recovery.cancel()
            await asyncio.gather(recovery, return_exceptions=True)
            await client.disconnect()

    @pytest.mark.usefixtures("public_pool")
    async def test_equities_recovery_resets_closing_on_cancelled_teardown(self) -> None:
        """A cancelled recovery releases the client closing flag."""
        publisher = KrakenEquitiesMarketDataPublisher(symbols=["CLM6-NYMEX"])
        client = KrakenEquitiesExchangeClient()
        client._ws_client = MagicMock(close=AsyncMock(side_effect=asyncio.CancelledError))
        publisher._exchange_client = client

        with pytest.raises(asyncio.CancelledError):
            await publisher._attempt_liveness_recovery("stale")
        assert not client._ws_closing

    @pytest.mark.asyncio
    async def test_attempt_liveness_recovery_skips_without_client(self) -> None:
        """Equities liveness recovery tolerates missing client.

        Given: An Equities publisher without an exchange client,
        When: Liveness recovery is attempted,
        Then: It completes without raising.
        """
        publisher = KrakenEquitiesMarketDataPublisher(symbols=["CLM6-NYMEX"])
        publisher._exchange_client = None
        await publisher._attempt_liveness_recovery("stale")

    @pytest.mark.asyncio
    async def test_start_sets_and_resets_current_publisher_context_var(self) -> None:
        """Start override registers this publisher in the SDK-patch ContextVar.

        Given: A KrakenEquitiesMarketDataPublisher instance with a
            patched base ``start`` that observes the ContextVar.
        When: ``start()`` is awaited,
        Then: ``_CURRENT_PUBLISHER`` resolves to the publisher
            during ``super().start()`` execution, then resets to
            ``None`` after ``start()`` returns.

        This proves the SDK connect shim will read this publisher's
        ``_get_exchange_name()`` ("kraken_equities") instead of the
        legacy hardcoded ``"kraken"`` tag when reserving an
        egress-pool route — required so the
        ``allowed_exchanges=["kraken_equities"]`` filter pins this
        publisher to its dedicated egress tunnel.
        """
        publisher = KrakenEquitiesMarketDataPublisher(symbols=["CLM6-NYMEX"])
        observed: list[KrakenEquitiesMarketDataPublisher | None] = []

        async def fake_super_start(self: KrakenEquitiesMarketDataPublisher) -> None:
            observed.append(_CURRENT_PUBLISHER.get())

        with patch(
            "snapper.messaging.publishers.base.MarketDataPublisherService.start",
            new=fake_super_start,
        ):
            await publisher.start()

        assert observed == [publisher]
        assert _CURRENT_PUBLISHER.get() is None

    @pytest.mark.asyncio
    async def test_start_resets_context_var_even_if_super_raises(self) -> None:
        """Token reset must occur in ``finally`` so failures do not leak the ContextVar.

        Given: ``super().start()`` raises an arbitrary RuntimeError,
        When: ``start()`` is awaited,
        Then: The exception propagates AND ``_CURRENT_PUBLISHER``
            is restored to its prior value (``None``) — no leak
            across publisher restarts.
        """
        publisher = KrakenEquitiesMarketDataPublisher(symbols=["CLM6-NYMEX"])
        fake_super = AsyncMock(side_effect=RuntimeError("boom"))

        with (
            patch(
                "snapper.messaging.publishers.base.MarketDataPublisherService.start",
                new=fake_super,
            ),
            pytest.raises(RuntimeError, match="boom"),
        ):
            await publisher.start()

        assert _CURRENT_PUBLISHER.get() is None


_FRIDAY = datetime(2026, 12, 18, tzinfo=UTC)
"""A winter Friday: CME closes at 22:00 UTC and reopens on Sunday at 23:00 UTC."""

_CLOSE = _FRIDAY + timedelta(hours=22)
_MIDNIGHT = _FRIDAY + timedelta(days=1)
_SETTLE = timedelta(minutes=25)

_HALF_DAY = datetime(2026, 11, 27, tzinfo=UTC)
"""The Friday after Thanksgiving: the calendar halts CME at 18:15 UTC until Sunday."""


def _minute(symbol: str, begin: datetime) -> CandleUpdate:
    """Build a flat one-minute candle of ``symbol`` with a volume of one."""
    return CandleUpdate(
        symbol=symbol,
        open=100.0,
        high=100.0,
        low=100.0,
        close=100.0,
        vwap=100.0,
        trades=1,
        volume=1.0,
        interval_begin=begin,
        interval=60,
    )


def _friday_minutes() -> list[datetime]:
    """Return a sparse Friday session that includes its first and last minute."""
    return [_FRIDAY, _CLOSE - timedelta(minutes=2), _CLOSE - timedelta(minutes=1)]


def _friday_aggregator(*symbols: str) -> CandleAggregator:
    """Build an aggregator that observed a Friday session of each symbol."""
    aggregator = CandleAggregator(["1h", "4h", "1d"], live_epoch=_FRIDAY)
    for symbol in symbols:
        for begin in _friday_minutes():
            aggregator.fold(_minute(symbol, begin))
    return aggregator


def _half_day_trading() -> dict[str, list[datetime]]:
    """Return the minutes each contract trades around the half-day halt.

    ES stops at the listed halt. Gold trades on for 90 minutes, as it did on that
    day. The two bitcoin contracts trade through the weekend, one of them on CME.
    """
    noon = _HALF_DAY + timedelta(hours=12)
    spans = {
        "ESZ6-CME": (1, 375),
        "GCG7-COMEX": (1, 465),
        "MBTZ6-CME": (7, 1080),
        "PBTCURZ0-BTNL": (11, 1080),
    }
    return {
        symbol: [noon + timedelta(minutes=offset) for offset in range(0, length, step)]
        for symbol, (step, length) in spans.items()
    }


def _replay_delayed_feed(traded: dict[str, list[datetime]]) -> list[tuple[str, CandleUpdate]]:
    """Run the publisher's flush ticks while each minute arrives as late as it may.

    A CME minute arrives 20 minutes after its end, a Bitnomial one after five.

    Args:
        traded: Minutes each contract trades.

    Returns:
        Every higher-timeframe bar emitted by the live path or a flush tick.
    """
    publisher = KrakenEquitiesMarketDataPublisher(symbols=list(traded))
    aggregator = CandleAggregator(["1h", "4h", "1d"], live_epoch=_HALF_DAY - timedelta(hours=1))
    arrivals = deque(
        sorted(
            (begin + timedelta(minutes=6 if symbol.endswith("-BTNL") else 21), symbol, begin)
            for symbol, minutes in traded.items()
            for begin in minutes
        )
    )
    emitted: list[tuple[str, CandleUpdate]] = []
    now = arrivals[0][0]
    while arrivals:
        while arrivals and arrivals[0][0] <= now:
            _arrived_at, symbol, begin = arrivals.popleft()
            emitted += aggregator.fold(_minute(symbol, begin))
        emitted += publisher._flush_ended_windows(aggregator, now)
        now += timedelta(seconds=30)
    return emitted


class TestSessionCloseSealing:
    """Higher-timeframe windows that a CME closure ends are published during it."""

    def test_flush_loop_runs_for_session_closures(self) -> None:
        """Verify the publisher asks for the flush loop although it never fills.

        Given: A Kraken Equities publisher,
        When: Its flush-loop and forward-fill capabilities are read,
        Then: Closures need the loop and forward-fill stays refused.
        """
        publisher = KrakenEquitiesMarketDataPublisher(symbols=["ESH7-CME"])
        assert publisher._seals_closed_sessions() is True
        assert publisher._supports_forward_fill() is False

    @pytest.mark.parametrize(
        "now",
        [
            _CLOSE - timedelta(seconds=1),
            _CLOSE,
            _CLOSE + _SETTLE - timedelta(seconds=1),
            _FRIDAY + timedelta(days=2, hours=23),
        ],
    )
    def test_nothing_is_sealed_while_minutes_are_still_due(self, now: datetime) -> None:
        """Verify windows wait while CME trades or its delayed minutes arrive.

        Given: A Friday session with open windows,
        When: A flush tick falls before the close, before the settle has passed or
            after the reopen,
        Then: No bar is emitted.
        """
        publisher = KrakenEquitiesMarketDataPublisher(symbols=["ESH7-CME"])
        assert publisher._flush_ended_windows(_friday_aggregator("ESH7-CME"), now) == []

    def test_friday_bars_are_published_before_the_weekend(self) -> None:
        """Verify each window of a Friday is emitted once its end has settled.

        Given: A Friday session that ended at 22:00 UTC,
        When: Flush ticks fall 25 minutes after the close, just before and exactly
            25 minutes after midnight UTC,
        Then: The first emits the last hour, the second nothing and the third the
            last four hours and the day.
        """
        publisher = KrakenEquitiesMarketDataPublisher(symbols=["ESH7-CME"])
        aggregator = _friday_aggregator("ESH7-CME")
        ticks = [_CLOSE + _SETTLE, _MIDNIGHT + _SETTLE - timedelta(seconds=1), _MIDNIGHT + _SETTLE]
        emitted = [
            [(tf, bar.interval_begin) for tf, bar in publisher._flush_ended_windows(aggregator, at)]
            for at in ticks
        ]
        assert emitted == [
            [("1h", _FRIDAY + timedelta(hours=21))],
            [],
            [("4h", _FRIDAY + timedelta(hours=20)), ("1d", _FRIDAY)],
        ]

    @pytest.mark.asyncio
    async def test_flush_loop_publishes_the_friday_day_after_midnight(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify the running loop publishes the bars that a closure ended.

        Given: A running publisher whose aggregator holds a finished Friday,
        When: The flush loop ticks once, 25 minutes after midnight UTC,
        Then: Friday's daily bar is published, two days before the reopen.
        """
        publisher = KrakenEquitiesMarketDataPublisher(symbols=["ESH7-CME"])
        publisher.running = True
        publisher._candle_aggregator = _friday_aggregator("ESH7-CME")
        published: list[tuple[str, datetime]] = []

        async def publish(candle: CandleUpdate, _exchange: str, timeframe: str) -> None:
            """Record the bar and stop the loop after this tick."""
            published.append((timeframe, candle.interval_begin))
            publisher.running = False

        monkeypatch.setattr(publisher, "_publish_synthesized_candle", publish)
        monkeypatch.setattr(base_module.asyncio, "sleep", AsyncMock())
        with patch.object(base_module, "datetime") as clock:
            clock.now.return_value = _MIDNIGHT + _SETTLE
            await publisher._candle_flush_loop(ExchangeEnum.KRAKEN_EQUITIES)
        assert ("1d", _FRIDAY) in published

    def test_no_bar_is_short_or_repeated_when_contracts_ignore_the_halt(self) -> None:
        """Verify a listed halt never cuts the bar of a contract that trades on.

        Given: A half-day on which ES stops at the listed halt, gold trades 90
            minutes longer and two bitcoin contracts trade through the weekend,
        When: Their delayed minutes arrive while the flush loop ticks,
        Then: Every bar holds all minutes its contract traded in the window, none is
            emitted twice and ES has its last hour, four hours and day.
        """
        traded = _half_day_trading()
        emitted = _replay_delayed_feed(traded)
        keys = [(bar.symbol, tf, bar.interval_begin) for tf, bar in emitted]
        assert len(keys) == len(set(keys))
        for tf, bar in emitted:
            end = bar.interval_begin + timedelta(seconds=bar.interval)
            expected = sum(bar.interval_begin <= at < end for at in traded[bar.symbol])
            assert (bar.symbol, tf, bar.volume) == (bar.symbol, tf, expected)
        assert {
            ("ESZ6-CME", "1h", _HALF_DAY + timedelta(hours=18)),
            ("ESZ6-CME", "4h", _HALF_DAY + timedelta(hours=16)),
            ("ESZ6-CME", "1d", _HALF_DAY),
        } <= set(keys)

    def test_restart_right_after_a_window_end_repeats_nothing(self) -> None:
        """Verify a window rebuilt by a restart was not published before it.

        Given: A publisher restarted 45 seconds after midnight UTC, whose seed
            rebuilds the 4h and 1d windows that just ended,
        When: The flush loop ticks before the restart and after the settle,
        Then: Every bar of the Friday is emitted exactly once.
        """
        publisher = KrakenEquitiesMarketDataPublisher(symbols=["ESH7-CME"])
        restarted_at = _MIDNIGHT + timedelta(seconds=45)
        emitted = publisher._flush_ended_windows(_friday_aggregator("ESH7-CME"), restarted_at)
        rebuilt = CandleAggregator(["1h", "4h", "1d"], live_epoch=restarted_at)
        for begin in _friday_minutes():
            rebuilt.seed_1m("1d", _minute("ESH7-CME", begin))
        for begin in [_FRIDAY + timedelta(hours=20), *_friday_minutes()[1:]]:
            rebuilt.seed_1m("4h", _minute("ESH7-CME", begin))
        emitted += publisher._flush_ended_windows(rebuilt, _MIDNIGHT + _SETTLE)
        assert [(tf, bar.interval_begin) for tf, bar in emitted] == [
            ("1h", _FRIDAY + timedelta(hours=21)),
            ("4h", _FRIDAY + timedelta(hours=20)),
            ("1d", _FRIDAY),
        ]

    def test_bitnomial_contract_keeps_its_windows(self) -> None:
        """Verify a CME closure ends no window of another venue's contract.

        Given: A CME and a Bitnomial contract that share the feed, both silent
            since the close,
        When: A flush tick falls in the settled CME closure,
        Then: Only the CME contract's bars are emitted.
        """
        publisher = KrakenEquitiesMarketDataPublisher(symbols=["ESH7-CME", "PBTCURZ0-BTNL"])
        aggregator = _friday_aggregator("ESH7-CME", "PBTCURZ0-BTNL")
        sealed = publisher._flush_ended_windows(aggregator, _MIDNIGHT + _SETTLE)
        assert {bar.symbol for _tf, bar in sealed} == {"ESH7-CME"}
