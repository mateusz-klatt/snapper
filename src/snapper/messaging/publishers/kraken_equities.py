"""Kraken Equities (FCM Futures) market data publisher.

This module provides a market data feed publisher for FCM commodity/index
futures on Kraken's equities platform. It streams ticks, trades, and
trade-synthesized 1-minute candles via the Kraken Equities WebSocket and
publishes normalized data to the ZMQ messaging bus.

Configuration
-------------
Symbols are configured via settings.instruments["kraken_equities"].
The publisher uses public delayed WebSocket connections by default. When
``kraken_equities_realtime_ws_enabled`` is enabled and token mint succeeds,
it uses the authenticated realtime market-data endpoint with tokenized
subscribe calls.
Historical and non-1m candles remain REST/backfill concerns.
"""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Any
from typing import Final

from loguru import logger

from snapper.application.process_manager.process_parameters import PublisherSymbolsParameters
from snapper.application.process_manager.registry import register_process
from snapper.config.settings import AppSettings
from snapper.core.market_hours import cme_closed_since
from snapper.core.market_hours import is_cme_closed
from snapper.core.market_hours import is_cme_group_contract
from snapper.core.market_hours import next_cme_open
from snapper.core.types import ExchangeEnum
from snapper.core.types import MarketDataExchange
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRestartPolicyEnum
from snapper.core.types import ProcessRoleEnum
from snapper.infrastructure.exchanges.contracts import CandleUpdate
from snapper.infrastructure.exchanges.implementations.kraken_equities import (
    KrakenEquitiesExchangeClient,
)
from snapper.infrastructure.exchanges.kraken_sdk_patches import (
    apply_kraken_already_subscribed_filter,
)
from snapper.infrastructure.exchanges.kraken_sdk_patches import apply_kraken_resubscribe_pacing
from snapper.infrastructure.exchanges.kraken_sdk_patches import apply_kraken_retry_after_honoring
from snapper.infrastructure.network.egress_context import _CURRENT_PUBLISHER
from snapper.infrastructure.network.egress_pool import get_egress_pool
from snapper.infrastructure.network.egress_pool import public_egress_pool
from snapper.infrastructure.network.egress_pool import wait_for_public_route
from snapper.infrastructure.symbols.functions import get_available_kraken_equities_symbols
from snapper.infrastructure.symbols.functions import native_to_kraken_equities_ws
from snapper.messaging.publishers.base import MarketDataPublisherService
from snapper.messaging.publishers.candle_aggregator import CandleAggregator
from snapper.messaging.publishers.startup import connect_publisher_exchange

apply_kraken_already_subscribed_filter()
"""Install the kraken-sdk Already-subscribed filter at module import.

Idempotent — safe if `snapper.messaging.publishers.kraken` has already
installed it. Required here because `KrakenEquitiesExchangeClient` reuses
`SpotWSClient` (and therefore `ConnectSpotWebsocket._manage_subscriptions`)
with a different ``ws_url``. An equities-only process that does not import
`snapper.messaging.publishers.kraken` would otherwise leave the SDK warning
flood unsuppressed for equities subscriptions.
"""

apply_kraken_resubscribe_pacing()
"""Install the kraken-sdk reconnect re-subscribe pacing at module import.

Idempotent. Paces the SDK's post-reconnect per-symbol subscription replay so
a large Equities universe does not burst past Kraken's subscribe
message-rate limit and dark the ticker stream on reconnect.
"""

apply_kraken_retry_after_honoring()
"""Install the kraken-sdk connect shim at module import.

Idempotent — safe if `snapper.messaging.publishers.kraken` already installed
it. Required here because an equities-only subprocess does not import the Spot
publisher, so without this call the private/direct Equities ``SpotWSClient``
handshake would never pass through ``_ConnectShim`` and would miss the
enforced transport keepalive (``ping_timeout``/``close_timeout``) and the
Cloudflare 429 Retry-After / close-code backoff handling — the same gap that
left a silently dead socket undetected until the app-level silence threshold.
"""

_LIVENESS_RECOVERY_THRESHOLD_S = 120
"""Message-silence threshold (seconds) before Equities liveness recovery fires.

Lowered from the 300 s base default but kept above the realtime-venue 60 s:
the Equities FCM feed is entitlement-delayed and thinner than Spot/Futures, so
a slightly longer window avoids tearing down a quiet-but-healthy connection
during genuine lulls. Scheduled CME closures still fully suppress recovery."""


_WINDOW_SETTLE: Final = timedelta(minutes=25)
"""How long after a window's end its last minutes may still be on their way.

The public feed delivers CME-group trades 13 to 15 minutes late, that delay varies by
up to two minutes, and the exchange client holds a silent symbol's last minute for
three more, so a 1m bar can arrive 20 minutes after its minute ended. Counting from the
window's own end rather than from the close keeps a bar whole even for a contract that
trades past the listed close. The daily break lasts an hour, so the last hour of a
session is still published well before the reopen."""


def _is_cme_closed(now_utc: datetime) -> bool:
    """Return whether CME FCM contracts are in a scheduled closure window.

    Delegates to the shared :func:`snapper.core.market_hours.is_cme_closed`
    calendar so the publisher's recovery suppression and the market-data
    watchdog's alert suppression can never drift apart. The shared
    version also closes the historical Friday blind spot — the old
    local branch treated Friday 21:00-22:00 UTC as open, so recovery
    could fire once into the closed venue before the weekend rule
    kicked in at 22:00.

    Args:
        now_utc: Reference instant; a naive value is assumed UTC.

    Returns:
        ``True`` inside a scheduled CME closure window.
    """
    return is_cme_closed(now_utc)


@register_process(
    "kraken_equities_feed_publisher",
    description="Kraken Equities (FCM Futures) market data feed publisher",
    priority=20,
    role=ProcessRoleEnum.CORE,
    restart_policy=ProcessRestartPolicyEnum.ALWAYS,
    tags=("market-data", "publisher", "kraken_equities"),
    parameters_model=PublisherSymbolsParameters,
    enabled=True,
    mode=ProcessModeEnum.THREAD,
)
class KrakenEquitiesMarketDataPublisher(
    MarketDataPublisherService[KrakenEquitiesExchangeClient],
):
    """Kraken Equities market data publisher.

    Streams real-time market data from Kraken Equities WebSocket and
    publishes normalized messages to ZMQ. Handles symbol conversion between
    native format (``CLM6-NYMEX``) and WS format (``CLM6.NYMEX``).

    Topics Published:
        - market.kraken_equities.{instrument}.ticks
        - market.kraken_equities.{instrument}.trades
        - market.kraken_equities.{instrument}.candles.1m
        - system.heartbeats.feed.kraken_equities
    """

    @staticmethod
    def get_default_parameters(settings: AppSettings) -> dict[str, Any]:
        """Get default parameters from settings.

        Args:
            settings: Application settings with instruments config.

        Returns:
            Dictionary with symbols list for Kraken Equities.
        """
        instruments = settings.instruments
        return {
            "symbols": instruments.get(ExchangeEnum.KRAKEN_EQUITIES, []),
        }

    def _create_exchange_client(self) -> KrakenEquitiesExchangeClient:
        """Create Kraken Equities client with optional realtime auth config.

        Returns:
            Configured KrakenEquitiesExchangeClient.
        """
        realtime_enabled = self._kraken_equities_realtime_ws_enabled()
        wallet_public_id = (
            self._kraken_equities_realtime_wallet_public_id() if realtime_enabled else ""
        )
        return KrakenEquitiesExchangeClient(
            repository=self.repository,
            realtime_ws_enabled=realtime_enabled,
            realtime_wallet_public_id=wallet_public_id,
        )

    def _kraken_equities_realtime_ws_enabled(self) -> bool:
        """Read the realtime gate, defaulting off before DB settings exist.

        Returns:
            True only when the DB-backed setting is available and enabled.
        """
        try:
            value = self.settings.kraken_equities_realtime_ws_enabled
        except RuntimeError:
            return False
        return value if isinstance(value, bool) else False

    def _kraken_equities_realtime_wallet_public_id(self) -> str:
        """Read the realtime token wallet pin, defaulting empty pre-start.

        Returns:
            Wallet pin string — a wallet public id, or
            ``label:<wallet-label>`` resolved by the exchange client at
            runtime — or empty string when settings are not DB-backed yet.
        """
        try:
            value = self.settings.kraken_equities_realtime_wallet_public_id
        except RuntimeError:
            return ""
        return value if isinstance(value, str) else ""

    def _get_exchange_name(self) -> MarketDataExchange:
        """Get exchange identifier.

        Returns:
            "kraken_equities" exchange name.
        """
        return ExchangeEnum.KRAKEN_EQUITIES

    def _candle_source_for(self, timeframe: str) -> str:
        """Kraken equities builds its 1m bars from the live trade stream.

        Args:
            timeframe: The candle timeframe label.

        Returns:
            ``calculated`` — these 1m bars are Snapper-computed (via
            ``TradeCandleBuilder``), not venue-precomputed OHLC.
        """
        return "calculated"

    async def start(self) -> None:
        """Start the publisher within a connector-registration context.

        Stamps ``_CURRENT_PUBLISHER`` so each ``ConnectSpotWebsocketBase``
        instance (the patched kraken-SDK class reused by Equities)
        carries the publisher's ``_get_exchange_name()`` when reserving
        an egress-pool route. This lets ``egress_pool``'s
        ``allowed_exchanges`` filter pin Equities to a specific tunnel
        (e.g. NYC) without affecting Spot or other Kraken publishers.

        Without this override the connector falls back to the
        hardcoded ``"kraken"`` tag (back-compat for Spot, which sets
        its own publisher via ``KrakenMarketDataPublisher.start``).
        The token is reset in ``finally`` to keep the ContextVar from
        leaking across publisher restarts.
        """
        token = _CURRENT_PUBLISHER.set(self)
        try:
            await super().start()
        finally:
            _CURRENT_PUBLISHER.reset(token)

    def _validate_symbols(self, symbols: list[str]) -> list[str]:
        """Validate and filter symbols for Kraken Equities.

        Converts symbols to Kraken Equities WS format to validate them.
        Invalid symbols are logged and skipped.

        Wildcard handling: ``["*"]`` expands client-side to every
        native Kraken Equities symbol currently loaded by the symbol
        mapper. The Kraken Equities WS has no server-side wildcard
        token, so expansion happens here and the underlying SDK
        subscribes per-product.

        Args:
            symbols: Input symbols in native format, or ``["*"]`` for
                subscribe-all.

        Returns:
            Valid symbols that can be streamed from Kraken Equities.
        """
        if symbols == ["*"]:
            expanded = get_available_kraken_equities_symbols()
            logger.info(
                f"KrakenEquitiesMarketDataPublisher: wildcard expansion -> "
                f"{len(expanded)} equities symbols"
            )
            return expanded
        native_symbols: list[str] = []
        seen_symbols: set[str] = set()
        for symbol in symbols:
            try:
                native_to_kraken_equities_ws(symbol)
            except ValueError:
                logger.warning(
                    f"KrakenEquitiesMarketDataPublisher: Skipping unknown native symbol {symbol}"
                )
                continue
            if symbol in seen_symbols:
                continue
            seen_symbols.add(symbol)
            native_symbols.append(symbol)
        return native_symbols

    def _get_max_symbols_per_connection(self) -> int:
        """Get WebSocket symbol limit.

        Returns:
            0 (unlimited).
        """
        return 0

    async def _candle_loop(self, symbols: list[str], timeframe: str) -> None:
        """Drive the trade-synthesized candle stream into the base loop.

        Kraken Equities has no WebSocket OHLC channel; the exchange
        client builds 1-minute candles client-side from the live
        trade stream (see
        :class:`snapper.infrastructure.exchanges._trade_candle_builder.TradeCandleBuilder`).
        REST polling per FCM contract per minute would mean hundreds
        of iapi calls and meaningful IP-ban risk; trade-based
        synthesis uses data the publisher already receives via WS
        and adds zero outbound REST traffic.

        Args:
            symbols: Native dash-separated symbols
                (e.g. ``CLM6-NYMEX``, ``MNQM6-CME``). Informational
                only — the builder emits candles for whichever
                symbols actually saw trades.
            timeframe: Snapper-style candle interval. Must be ``1m``.
        """
        await super()._candle_loop(symbols, timeframe)

    def _get_liveness_recovery_threshold_s(self) -> int:
        """Return the Equities threshold, disabled during CME closures.

        Returns:
            ``0`` during a scheduled CME closure window (recovery
            suppressed), else ``_LIVENESS_RECOVERY_THRESHOLD_S`` seconds.
        """
        if _is_cme_closed(datetime.now(UTC)):
            return 0
        return _LIVENESS_RECOVERY_THRESHOLD_S

    def _market_schedule_state(self, now_utc: datetime) -> tuple[bool, datetime | None]:
        """Report CME closures and the next reopen for the Equities feed.

        Args:
            now_utc: Reference instant; a naive value is assumed UTC.

        Returns:
            ``(True, next_cme_open(now_utc))`` inside a scheduled CME
            closure window so the heartbeat surfaces a market-closed state
            and the reopen instant; ``(False, None)`` when the venue is open.
        """
        if _is_cme_closed(now_utc):
            return (True, next_cme_open(now_utc))
        return (False, None)

    def _seals_closed_sessions(self) -> bool:
        """Run the flush loop, because CME closures end the open windows.

        Returns:
            Always ``True``.
        """
        return True

    def _flush_ended_windows(
        self, aggregator: CandleAggregator, now: datetime
    ) -> list[tuple[str, CandleUpdate]]:
        """Seal the windows that ended while CME is closed.

        While CME is open the live path closes the windows. In a closure the
        contracts that stopped bring no later minute, so each of their windows is
        emitted :data:`_WINDOW_SETTLE` after its own end. The calendar only says
        when to look. Contracts that trade on, such as crypto futures at a weekend
        or metals after an early equity halt, are recognised by their own minutes
        and left to the live path.

        Args:
            aggregator: The aggregator whose windows are evaluated.
            now: Wall-clock time of the tick (UTC).

        Returns:
            Bars to publish as ``(timeframe_label, candle)`` pairs.
        """
        closed_at = cme_closed_since(now)
        if closed_at is None:
            return []
        return aggregator.seal_session(closed_at, now - _WINDOW_SETTLE, is_cme_group_contract)

    async def _attempt_liveness_recovery(self, reason: str) -> None:
        """Rebuild a stale socket when egress is usable, preserving SDK reconnects."""
        logger.error("kraken_equities publisher: liveness recovery triggered ({})", reason)
        client = self._exchange_client
        if client is None:
            return
        exchange = self._get_exchange_name()
        has_socket = client._ws_client is not None
        pool = public_egress_pool(get_egress_pool())
        if has_socket and not pool.has_available(exchange=exchange, record_wait=True):
            return
        try:
            if has_socket:
                await client.disconnect()
        finally:
            client._ws_closing = False
        await wait_for_public_route(exchange)
        await connect_publisher_exchange(client)
        await client._ensure_ws_connected()
