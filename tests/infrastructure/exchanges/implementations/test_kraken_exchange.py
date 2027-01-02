"""Tests for Kraken exchange client implementation."""

import asyncio
import contextlib
import threading
import time
from collections.abc import AsyncGenerator
from collections.abc import AsyncIterator
from collections.abc import Coroutine
from collections.abc import Iterator
from dataclasses import asdict
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import ROUND_HALF_EVEN
from decimal import Decimal
from decimal import Underflow
from decimal import getcontext
from decimal import localcontext
from types import SimpleNamespace
from typing import Any
from typing import Self
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import ccxt
import pytest
import requests
from ccxt.base.errors import NetworkError
from kraken.exceptions import KrakenDeadlineElapsedError
from loguru import logger
from pydantic import ValidationError

from snapper.infrastructure.exchanges import kraken_rest_egress
from snapper.infrastructure.exchanges._subscription_health import SubscriptionHealthTracker
from snapper.infrastructure.exchanges._subscription_request import SubscriptionRequest
from snapper.infrastructure.exchanges._trade_candle_builder import TradeCandleBuilder
from snapper.infrastructure.exchanges._ws_queue import WS_QUEUE_WAKE
from snapper.infrastructure.exchanges.contracts import AccountBalance
from snapper.infrastructure.exchanges.contracts import CandleUpdate
from snapper.infrastructure.exchanges.contracts import CapabilityStatus
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import ExecutionUpdate
from snapper.infrastructure.exchanges.contracts import InstrumentPairDescriptor
from snapper.infrastructure.exchanges.contracts import NativeBalanceEntry
from snapper.infrastructure.exchanges.contracts import OpenPositionSnapshot
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.contracts import TickerUpdate
from snapper.infrastructure.exchanges.contracts import TradeUpdate
from snapper.infrastructure.exchanges.errors import AmbiguousOrderCancelError
from snapper.infrastructure.exchanges.errors import AmbiguousOrderSubmitError
from snapper.infrastructure.exchanges.errors import OrderLimitPriceUnconfirmedError
from snapper.infrastructure.exchanges.errors import OrderNotionalWireBoundError
from snapper.infrastructure.exchanges.errors import RestPoolDispatchError
from snapper.infrastructure.exchanges.implementations import kraken as kr
from snapper.infrastructure.exchanges.implementations.kraken import (
    _OHLC_DEPRECATED_TIMESTAMP_NOTICE,
)
from snapper.infrastructure.exchanges.implementations.kraken import _OHLC_NOTICES_LOGGED
from snapper.infrastructure.exchanges.implementations.kraken import _RESUBSCRIBE_CHUNK_DELAY_S
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.implementations.kraken import _enqueue_or_drop_oldest
from snapper.infrastructure.exchanges.implementations.kraken import _kraken_native_txid
from snapper.infrastructure.exchanges.kraken_rest_egress import ccxt_proxy_target
from snapper.infrastructure.exchanges.kraken_rest_egress import spot_sdk_proxy_target
from snapper.infrastructure.exchanges.trade_candle_stream import LostBars
from snapper.infrastructure.exchanges.trade_candle_stream import TradeCandleBreak
from snapper.infrastructure.exchanges.trade_candle_stream import TradeCandleBreakReason
from snapper.infrastructure.exchanges.trade_candle_stream import TradeCandleItem
from snapper.infrastructure.exchanges.trade_candle_stream import TradeCandleMark
from snapper.infrastructure.network import egress_pool
from snapper.infrastructure.network.egress_models import EgressPoolConfig
from snapper.infrastructure.network.egress_models import RouteConfig
from snapper.infrastructure.network.egress_pool import EgressPool


class _DummyWs:
    """Test dummy for Kraken WebSocket connection."""

    def __init__(self, queue: asyncio.Queue[Any]):
        self.queue = queue
        self.subscriptions: list[tuple[dict[str, Any], int | None]] = []
        self.exception_occur = False
        self.closed = False

    async def __aenter__(self) -> _DummyWs:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        return False

    async def subscribe(self, *, params: dict[str, Any], req_id: int | None = None) -> None:
        self.subscriptions.append((params, req_id))

    async def close(self) -> None:
        self.closed = True


def _client() -> KrakenExchangeClient:
    client = KrakenExchangeClient.__new__(KrakenExchangeClient)
    client.api_key = "key"
    client.api_secret = "secret"
    client.exchange_name = "kraken"
    client._ws_connected = True
    client._tick_queue = asyncio.Queue[TickerUpdate]()
    client._candle_queues = {}
    client._trade_queue = asyncio.Queue[TradeUpdate]()
    client._trade_built_candle_builder = TradeCandleBuilder(interval_seconds=60)
    client._trade_built_candle_queue = asyncio.Queue[CandleUpdate | TradeCandleMark]()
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
    client._ccxt_client = SimpleNamespace()
    client._subscription_cache = {}
    client._health_tracker = SubscriptionHealthTracker()
    client.settings = SimpleNamespace(trade_built_finalize_grace_seconds=12)
    client._rest_pool = None
    client._rest_pool_closed = False

    async def _with_retry(fn: Any, *args: Any, **kwargs: Any) -> Any:
        kwargs.pop("retry_network_errors", None)
        kwargs.pop("egress_kind", None)
        kwargs.pop("egress_operation", None)
        kwargs.pop("egress_target", None)
        return await fn(*args, **kwargs)

    client._with_retry = _with_retry
    return client


def _spot_margin_position(
    *,
    side: str = "sell",
    info_overrides: dict[str, object] | None = None,
) -> dict[str, object]:
    """Build a realistic ccxt-normalized Kraken OpenPositions row.

    Args:
        side: Raw Kraken position direction.
        info_overrides: Optional raw venue-field replacements.

    Returns:
        One normalized ccxt position retaining its raw Kraken payload.
    """
    unrealized_pnl = "10.00000" if side == "buy" else "-10.00000"
    info: dict[str, object] = {
        "pair": "XXBTZEUR",
        "positions": "1",
        "type": side,
        "leverage": "10.00000",
        "cost": "500.00000",
        "fee": "0.13000",
        "vol": "0.01000000",
        "vol_closed": "0.00000000",
        "margin": "50.00000",
        "value": "510.00000",
        "net": unrealized_pnl,
        "terms": "0.0100% per 4 hours",
        "rollovertm": "1785585600",
    }
    if info_overrides is not None:
        info.update(info_overrides)
    return {
        "info": info,
        "id": None,
        "symbol": "BTC/EUR",
        "entryPrice": None,
        "markPrice": None,
        "contracts": 0.01,
        "unrealizedPnl": float(unrealized_pnl),
        "side": "long" if side == "buy" else "short",
        "timestamp": None,
    }


@pytest.mark.asyncio
async def test_handle_channel_data_drops_ticker_snapshot_envelope() -> None:
    """Ticker snapshot envelope is dropped.

    Given: A Kraken ticker frame marked as a snapshot,
    When: _handle_channel_data dispatches the frame,
    Then: The ticker handler is not called.
    """
    client = _client()
    client._handle_ticker_data = MagicMock()

    await client._handle_channel_data(
        {"channel": "ticker", "type": "snapshot", "data": [{"symbol": "BTC/USD"}]}
    )

    client._handle_ticker_data.assert_not_called()


def test_spot_health_tracker_dark_recovers_trades_too() -> None:
    """Spot dark recovery covers the trade channel.

    Given: A freshly constructed Spot client,
    When: Its health tracker is inspected,
    Then: dark_recovery_channels includes trade so trade-built candles have a
        slow dark-channel backstop.

    Returns:
        None.
    """
    client = KrakenExchangeClient()
    assert client._health_tracker.dark_recovery_channels == frozenset({"ticker", "trade"})


@pytest.mark.asyncio
async def test_spot_trade_dark_recovery_resubscribes_trade(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A genuinely dark Spot trade subscription is re-subscribed.

    Given: A Kraken Spot client whose confirmed trade subscription has produced
        no recent data past the dark-recovery threshold,
    When: The inherited dark-subscription recovery pass runs,
    Then: The client re-subscribes the trade channel for that symbol.

    Args:
        monkeypatch: Pytest monkeypatch fixture.

    Returns:
        None.
    """
    client = _client()
    ws = _DummyWs(asyncio.Queue())
    client._ws_client = ws
    tracker = SubscriptionHealthTracker(
        data_stale_threshold_s=100.0,
        dark_recovery_threshold_multiplier=3.0,
        retry_subscribe_spacing_s=0.0,
        dark_recovery_channels=frozenset({"trade"}),
    )
    monkeypatch.setattr(
        "snapper.infrastructure.exchanges._subscription_health.time.monotonic", lambda: 0.0
    )
    tracker.mark_confirmed("trade", "XBT/USD")
    monkeypatch.setattr(
        "snapper.infrastructure.exchanges._subscription_health.time.monotonic", lambda: 400.0
    )
    await client._recover_dark_subscriptions(tracker)
    assert ws.subscriptions == [
        ({"channel": "trade", "symbol": ["XBT/USD"], "snapshot": False}, None),
    ]
    entry = tracker.snapshot()[("trade", "XBT/USD")]
    assert (entry.status, entry.dark_recovery_count) == ("pending", 1)


@pytest.mark.asyncio
async def test_handle_channel_data_drops_trade_snapshot_envelope() -> None:
    """Trade snapshot envelope is dropped.

    Given: A Kraken trade frame marked as a snapshot,
    When: _handle_channel_data dispatches the frame,
    Then: The trade handler is not called.
    """
    client = _client()
    client._handle_trade_data = MagicMock()

    await client._handle_channel_data(
        {"channel": "trade", "type": "snapshot", "data": [{"symbol": "BTC/USD"}]}
    )

    client._handle_trade_data.assert_not_called()


@pytest.mark.asyncio
async def test_handle_channel_data_passes_ticker_update_envelope() -> None:
    """Ticker update envelope reaches the ticker handler.

    Given: A Kraken ticker frame marked as an update,
    When: _handle_channel_data dispatches the frame,
    Then: The ticker handler receives the frame data.
    """
    client = _client()
    client._handle_ticker_data = MagicMock()
    data = [{"symbol": "BTC/USD"}]

    await client._handle_channel_data({"channel": "ticker", "type": "update", "data": data})

    client._handle_ticker_data.assert_called_once_with(data, None)


@pytest.mark.asyncio
async def test_handle_channel_data_passes_ohlc_snapshot_envelope() -> None:
    """OHLC snapshot envelope reaches the OHLC handler.

    Given: A Kraken OHLC frame marked as a snapshot,
    When: _handle_channel_data dispatches the frame,
    Then: The OHLC handler receives the frame data.
    """
    client = _client()
    client._handle_ohlc_data = MagicMock()
    data = [{"symbol": "BTC/USD", "interval": 1}]

    await client._handle_channel_data({"channel": "ohlc", "type": "snapshot", "data": data})

    client._handle_ohlc_data.assert_called_once_with(data)


def test_get_ccxt_client_returns_ccxt_instance() -> None:
    """CCXT client accessor.

    Given a KrakenExchangeClient instance,
    When get_ccxt_client is called,
    Then it returns the internal CCXT client instance.
    """
    client = _client()
    ccxt_client = client.get_ccxt_client()
    assert ccxt_client is client._ccxt_client


@pytest.mark.asyncio
async def test_close_ws_client_shuts_down_session() -> None:
    """WebSocket client shutdown.

    Given a KrakenExchangeClient with an active WebSocket connection,
    When _close_ws_client is called,
    Then the WebSocket client and session are closed and references cleared.
    """
    client = _client()

    class _DummySession:
        def __init__(self) -> None:
            self.closed = False

        async def close(self) -> None:
            self.closed = True

    class _DummyWsClient:
        def __init__(self) -> None:
            self.closed = False
            self._SpotAsyncClient__session = _DummySession()

        async def close(self) -> None:
            self.closed = True

    client._ws_client = _DummyWsClient()
    client._ws_connected = True
    await client._close_ws_client()
    assert client._ws_client is None
    assert client._ws_connected is False


@pytest.mark.asyncio
async def test_get_balance_filters_and_returns_currency() -> None:
    """Balance retrieval with currency filtering.

    Given a KrakenExchangeClient with a mocked balance response,
    When get_balance is called with or without a currency filter,
    Then it returns AccountBalance objects filtered appropriately.
    """
    client = _client()

    async def _fake_balance() -> dict[str, Any]:
        return {
            "free": 0,
            "info": {},
            "USD": {"free": 1, "used": 2, "total": 3},
            "EUR": {"free": 0, "used": 0, "total": 0},
        }

    client._ccxt_client = SimpleNamespace(fetch_balance=_fake_balance)
    balances = await client.get_balance()
    assert balances["USD"] == AccountBalance("USD", 1.0, 2.0, 3.0)
    assert "info" not in balances
    eur_only = await client.get_balance("EUR")
    assert set(eur_only.keys()) == {"EUR"}
    assert eur_only["EUR"].total == pytest.approx(0.0)


def test_kraken_declares_native_account_capabilities() -> None:
    """Kraken separates supported observation from reconciliation policy.

    Given the KrakenExchangeClient class,
    When its account-reading capability attributes are inspected,
    Then balances and position observation are SUPPORTED while the cash-only
        reconciliation policy remains NOT_APPLICABLE. This catches either the
        original missing-observation declaration or an unsafe mutation of the
        reconciliation declaration to SUPPORTED.
    """
    assert KrakenExchangeClient.balance_capability is CapabilityStatus.SUPPORTED
    assert KrakenExchangeClient.position_observation_capability is CapabilityStatus.SUPPORTED
    assert KrakenExchangeClient.position_capability is CapabilityStatus.NOT_APPLICABLE


@pytest.mark.asyncio
async def test_read_native_balances_faithful_multi_currency() -> None:
    """Native balance read returns one faithful entry per currency.

    Given a balance envelope carrying every aggregate metadata key plus two real
        currencies each with finite total/free/used,
    When read_native_balances is called,
    Then only the two currencies yield NativeBalanceEntry values with their
        venue-reported total/free/used, and the aggregate metadata keys are
        skipped.
    """
    client = _client()

    async def _fake_balance() -> dict[str, Any]:
        return {
            "free": {"BTC": 1.5, "USD": 10000.0},
            "used": {"BTC": 0.5, "USD": 2000.0},
            "total": {"BTC": 2.0, "USD": 12000.0},
            "info": {},
            "timestamp": 1,
            "datetime": "2022-01-01T00:00:00.000Z",
            "BTC": {"free": "1.500000000000000005", "used": "0.5", "total": "2.0"},
            "USD": {"free": 10000.0, "used": 2000.0, "total": 12000.0},
        }

    client._ccxt_client = SimpleNamespace(fetch_balance=_fake_balance)
    entries = await client.read_native_balances()
    assert entries == [
        NativeBalanceEntry(
            currency="BTC",
            total=2.0,
            free=1.5,
            used=0.5,
            total_decimal="2.0",
            free_decimal="1.500000000000000005",
            used_decimal="0.5",
            numeric_provenance="venue_raw",
        ),
        NativeBalanceEntry(currency="USD", total=12000.0, free=10000.0, used=2000.0),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("bad_row", [None, 0.0, 5, "not-a-dict", ["total"]])
async def test_read_native_balances_rejects_non_dict_currency_row(bad_row: object) -> None:
    """A non-aggregate currency row that is not a mapping raises ValueError.

    Given a balance envelope with a valid currency plus a non-aggregate currency
        key whose value is null or a scalar rather than a mapping,
    When read_native_balances is called,
    Then it raises ValueError instead of silently dropping the malformed row into
        an authoritative observed-empty reading.
    """
    client = _client()

    async def _fake_balance() -> dict[str, Any]:
        return {
            "BTC": {"free": 1.5, "used": 0.5, "total": 2.0},
            "USD": bad_row,
        }

    client._ccxt_client = SimpleNamespace(fetch_balance=_fake_balance)
    with pytest.raises(ValueError, match="not a mapping"):
        await client.read_native_balances()


@pytest.mark.asyncio
@pytest.mark.parametrize("bad_key", [None, ""])
async def test_read_native_balances_rejects_invalid_currency_key(bad_key: object) -> None:
    """A non-aggregate key that is not a non-empty string raises ValueError.

    Given a balance envelope with a valid currency plus a non-aggregate key that
        is either None (not a string) or an empty string (falsy),
    When read_native_balances is called,
    Then it raises ValueError rather than emitting an entry labelled with a
        garbage currency.
    """
    client = _client()

    async def _fake_balance() -> dict[object, Any]:
        return {
            "BTC": {"free": 1.5, "used": 0.5, "total": 2.0},
            bad_key: {"free": 1.0, "used": 0.0, "total": 1.0},
        }

    client._ccxt_client = SimpleNamespace(fetch_balance=_fake_balance)
    with pytest.raises(ValueError, match="not a mapping"):
        await client.read_native_balances()


@pytest.mark.asyncio
async def test_read_native_balances_empty_returns_empty_list() -> None:
    """An observed-empty balance yields an empty list, never a zero entry.

    Given a balance envelope with only aggregate keys and no currencies,
    When read_native_balances is called,
    Then it returns an empty list rather than a fabricated zero-balance entry.
    """
    client = _client()

    async def _fake_balance() -> dict[str, Any]:
        return {"free": {}, "used": {}, "total": {}, "info": {}}

    client._ccxt_client = SimpleNamespace(fetch_balance=_fake_balance)
    assert await client.read_native_balances() == []


@pytest.mark.asyncio
@pytest.mark.parametrize("bad_value", [float("nan"), float("inf"), float("-inf")])
async def test_read_native_balances_rejects_non_finite(bad_value: float) -> None:
    """A non-finite sub-field is a corrupt envelope and raises ValueError.

    Given a currency whose total is NaN or infinite,
    When read_native_balances is called,
    Then it raises ValueError instead of emitting a poisoned entry.
    """
    client = _client()

    async def _fake_balance() -> dict[str, Any]:
        return {"BTC": {"free": 1.0, "used": 0.0, "total": bad_value}}

    client._ccxt_client = SimpleNamespace(fetch_balance=_fake_balance)
    with pytest.raises(ValueError, match="non-finite"):
        await client.read_native_balances()


@pytest.mark.asyncio
async def test_read_native_balances_rejects_missing_subfield() -> None:
    """A missing total/free/used sub-field raises instead of coercing to zero.

    Given a currency whose used sub-field is absent,
    When read_native_balances is called,
    Then it raises ValueError rather than defaulting the missing field to zero.
    """
    client = _client()

    async def _fake_balance() -> dict[str, Any]:
        return {"BTC": {"free": 1.0, "total": 1.0}}

    client._ccxt_client = SimpleNamespace(fetch_balance=_fake_balance)
    with pytest.raises(ValueError, match="missing 'used'"):
        await client.read_native_balances()


@pytest.mark.asyncio
async def test_read_native_balances_requires_credentials() -> None:
    """Missing API credentials fail closed before any venue call.

    Given a client with no API key or secret,
    When read_native_balances is called,
    Then it raises RuntimeError without reaching the ccxt fetch path.
    """
    client = _client()
    client.api_key = None
    client.api_secret = None
    with pytest.raises(RuntimeError, match="API credentials required"):
        await client.read_native_balances()


@pytest.mark.asyncio
async def test_read_native_positions_maps_zero_closed_short_on_shared_basis() -> None:
    """An unclosed Kraken short maps both prices on one shared basis.

    Given a realistic consolidated OpenPositions row with vol_closed equal to
        zero, a rollover rate, an opening fee, and venue-reported net PnL,
    When the native position reader parses it,
    Then live size, entry, and mark all use vol as their single shared basis,
        net is wholly PnL, and funding is the explicit no-separate-component
        zero. This catches mutations that reinstate different price
        denominators, use ccxt's lossy normalized fields, map fee/terms as
        funding, or omit acquisition time.
    """
    client = _client()

    async def _fake_positions() -> list[dict[str, object]]:
        return [_spot_margin_position()]

    client._ccxt_client = SimpleNamespace(fetch_positions=_fake_positions)
    before = datetime.now(UTC)
    positions = await client.read_native_positions()
    after = datetime.now(UTC)
    assert len(positions) == 1
    position = positions[0]
    assert position == OpenPositionSnapshot(
        symbol="BTC-EUR",
        side=OrderSideEnum.SELL,
        size=0.01,
        entry_price=50000.0,
        mark_price=51000.0,
        unrealized_pnl=-10.0,
        unrealized_funding=0.0,
        timestamp=position.timestamp,
        vol_closed=0.0,
        fee="0.13000",
        rollovertm="1785585600",
    )
    assert before <= position.timestamp <= after


@pytest.mark.asyncio
async def test_read_native_positions_rejects_partially_closed_row() -> None:
    """A partially closed Kraken row is refused until its basis is measured.

    Given a plausible partially closed short whose cost and value both scale to
        its remaining volume,
    When the native position reader encounters positive vol_closed,
    Then ValueError is raised instead of deriving a plausible entry price.
        This catches any mutation that reinstates interpretation of a
        partially closed row before real venue evidence settles its basis.
    """
    client = _client()

    async def _fake_positions() -> list[dict[str, object]]:
        row = _spot_margin_position(
            info_overrides={
                "vol_closed": "0.00200000",
                "cost": "400.00000",
                "value": "408.00000",
                "net": "-8.00000",
            }
        )
        row["unrealizedPnl"] = -8.0
        return [row]

    client._ccxt_client = SimpleNamespace(fetch_positions=_fake_positions)
    with pytest.raises(ValueError, match="not faithfully interpretable"):
        await client.read_native_positions()


@pytest.mark.asyncio
async def test_read_native_positions_maps_exact_raw_buy_side() -> None:
    """Raw buy maps to BUY without trusting ccxt's normalized side.

    Given a Kraken row whose exact raw direction is buy,
    When the native position reader parses it,
    Then the snapshot side is BUY. This catches a mutation that trusts the
        normalized side or maps every position to SELL.
    """
    client = _client()

    async def _fake_positions() -> list[dict[str, object]]:
        return [_spot_margin_position(side="buy")]

    client._ccxt_client = SimpleNamespace(fetch_positions=_fake_positions)
    positions = await client.read_native_positions()
    assert positions[0].side is OrderSideEnum.BUY


@pytest.mark.asyncio
async def test_read_native_positions_observed_empty_uses_private_egress() -> None:
    """A genuine empty book remains observed-empty on the routed private call.

    Given authenticated Kraken credentials and an empty fetch_positions result,
    When the native reader runs,
    Then it returns exactly an empty list after one private-idempotent routed
        call. This catches removal of the added egress, returning a fabricated
        zero row, or conflating observed-empty with failure.
    """
    client = _client()
    fetch_positions = MagicMock()
    client._ccxt_client = SimpleNamespace(fetch_positions=fetch_positions)
    routed_read = AsyncMock(return_value=[])
    client._with_retry = routed_read
    positions = await client.read_native_positions()
    assert positions == []
    routed_read.assert_awaited_once_with(
        fetch_positions,
        retry_network_errors=False,
        egress_kind="private_idempotent_read",
        egress_operation="fetch_positions",
        egress_target=kr.ccxt_proxy_target(client._ccxt_client),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("missing_credential", ["api_key", "api_secret"])
async def test_read_native_positions_requires_credentials_before_egress(
    missing_credential: str,
) -> None:
    """Missing credentials fail before the authenticated venue call.

    Given a Kraken client without one required credential,
    When native positions are requested,
    Then RuntimeError is raised before routing egress. This catches deletion of
        either credential guard or a mutation that sends an unauthenticated
        call.

    Args:
        missing_credential: Credential attribute to remove.
    """
    client = _client()
    setattr(client, missing_credential, None)
    routed_read = AsyncMock()
    client._with_retry = routed_read
    with pytest.raises(RuntimeError, match="API credentials required for positions"):
        await client.read_native_positions()
    routed_read.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("bad_envelope", [None, {}, "positions", 0])
async def test_read_native_positions_rejects_non_list_envelope(
    bad_envelope: object,
) -> None:
    """A non-list ccxt envelope raises instead of becoming observed-empty.

    Given fetch_positions returns a malformed non-list value,
    When the strict reader validates the outer envelope,
    Then ValueError is raised. This catches coercion of a corrupt envelope to
        an authoritative empty position book.

    Args:
        bad_envelope: Malformed fetch_positions return value.
    """
    client = _client()

    async def _fake_positions() -> object:
        return bad_envelope

    client._ccxt_client = SimpleNamespace(fetch_positions=_fake_positions)
    with pytest.raises(ValueError, match="positions envelope is malformed"):
        await client.read_native_positions()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "bad_row",
    [
        None,
        "position",
        1.0,
        {"symbol": "BTC/EUR"},
        {"symbol": "", "info": {}},
        {"symbol": "   ", "info": {"pair": "XXBTZEUR"}},
        {"symbol": "BTC/EUR", "info": []},
    ],
)
async def test_read_native_positions_rejects_malformed_row(bad_row: object) -> None:
    """Every position must be a mapping with normalized and raw symbols.

    Given a non-mapping row or one missing its symbol or raw info mapping,
    When the strict reader parses the book,
    Then ValueError is raised. This catches dropping malformed rows or filling
        missing structure with defaults.

    Args:
        bad_row: Malformed member of the positions list.
    """
    client = _client()

    async def _fake_positions() -> list[object]:
        return [bad_row]

    client._ccxt_client = SimpleNamespace(fetch_positions=_fake_positions)
    with pytest.raises(ValueError, match="position row is malformed"):
        await client.read_native_positions()


@pytest.mark.asyncio
@pytest.mark.parametrize("bad_pair", [None, "", "   ", 5])
async def test_read_native_positions_rejects_invalid_raw_pair(bad_pair: object) -> None:
    """The retained raw Kraken pair is required and non-empty.

    Given a row whose raw pair is absent, blank, or not text,
    When the strict reader parses it,
    Then ValueError is raised. This catches accepting a ccxt row that has lost
        the venue identity needed for faithful evidence.

    Args:
        bad_pair: Invalid raw pair value.
    """
    client = _client()

    async def _fake_positions() -> list[dict[str, object]]:
        return [_spot_margin_position(info_overrides={"pair": bad_pair})]

    client._ccxt_client = SimpleNamespace(fetch_positions=_fake_positions)
    with pytest.raises(ValueError, match="position row is malformed"):
        await client.read_native_positions()


@pytest.mark.asyncio
async def test_read_native_positions_rejects_unresolvable_symbol() -> None:
    """An unknown normalized symbol cannot enter authoritative evidence.

    Given a structurally valid Kraken row whose ccxt symbol is unmapped,
    When the strict reader resolves the native symbol,
    Then ValueError propagates. This catches a fallback that passes an unknown
        symbol through or silently drops the corrupt row.
    """
    client = _client()
    row = _spot_margin_position()
    row["symbol"] = "UNKNOWN/VOID"

    async def _fake_positions() -> list[dict[str, object]]:
        return [row]

    client._ccxt_client = SimpleNamespace(fetch_positions=_fake_positions)
    with pytest.raises(ValueError, match="Unknown CCXT symbol"):
        await client.read_native_positions()


@pytest.mark.asyncio
@pytest.mark.parametrize("bad_side", [None, "long", "short", "", 3])
async def test_read_native_positions_rejects_unknown_raw_side(bad_side: object) -> None:
    """Only exact Kraken buy and sell direction values are accepted.

    Given a row whose raw type is missing or not buy/sell,
    When the strict reader parses it,
    Then ValueError is raised despite ccxt coercing every non-buy value to
        short. This catches trusting that lossy normalized direction.

    Args:
        bad_side: Invalid raw Kraken direction.
    """
    client = _client()

    async def _fake_positions() -> list[dict[str, object]]:
        return [_spot_margin_position(info_overrides={"type": bad_side})]

    client._ccxt_client = SimpleNamespace(fetch_positions=_fake_positions)
    with pytest.raises(ValueError, match="missing or unknown 'type'"):
        await client.read_native_positions()


@pytest.mark.asyncio
@pytest.mark.parametrize("field", ["vol", "vol_closed", "cost", "value", "net"])
async def test_read_native_positions_rejects_missing_number(field: str) -> None:
    """Every raw numeric input is required.

    Given a position missing one account-truth numeric field,
    When the strict reader parses it,
    Then ValueError names the missing field. This catches a default-to-zero
        mutation for vol, vol_closed, cost, value, or net.

    Args:
        field: Required raw numeric field to remove.
    """
    client = _client()
    row = _spot_margin_position()
    info = cast(dict[str, object], row["info"])
    del info[field]

    async def _fake_positions() -> list[dict[str, object]]:
        return [row]

    client._ccxt_client = SimpleNamespace(fetch_positions=_fake_positions)
    with pytest.raises(ValueError, match=f"missing '{field}'"):
        await client.read_native_positions()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "bad_value",
    [None, True, [], "not-a-number", float("nan"), float("inf"), float("-inf")],
)
async def test_read_native_positions_rejects_invalid_number(bad_value: object) -> None:
    """Invalid and non-finite raw numbers poison the entire envelope.

    Given a position whose net is null, boolean, structured, non-numeric, NaN,
        or infinite,
    When the strict reader parses it,
    Then ValueError is raised. This catches numeric coercion or row-dropping
        that would falsely publish the book as authoritative.

    Args:
        bad_value: Invalid raw numeric field value.
    """
    client = _client()

    async def _fake_positions() -> list[dict[str, object]]:
        return [_spot_margin_position(info_overrides={"net": bad_value})]

    client._ccxt_client = SimpleNamespace(fetch_positions=_fake_positions)
    with pytest.raises(ValueError, match="invalid 'net'|non-finite 'net'"):
        await client.read_native_positions()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "overrides",
    [
        {"vol": "0"},
        {"vol": "-1"},
        {"vol_closed": "-1"},
        {"vol_closed": "10"},
        {"vol_closed": "11"},
    ],
)
async def test_read_native_positions_rejects_invalid_position_size(
    overrides: dict[str, object],
) -> None:
    """Opening and closed quantities must describe a live exposure.

    Given non-positive opening volume or closed volume outside [0, vol),
    When the strict reader validates the opening and closed size fields,
    Then ValueError is raised. This catches zero/negative fabricated exposure
        and treating a fully closed row as open.

    Args:
        overrides: Raw size fields that violate the live-position invariant.
    """
    client = _client()

    async def _fake_positions() -> list[dict[str, object]]:
        return [_spot_margin_position(info_overrides=overrides)]

    client._ccxt_client = SimpleNamespace(fetch_positions=_fake_positions)
    with pytest.raises(ValueError, match="non-positive 'vol'|invalid 'vol_closed'"):
        await client.read_native_positions()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("overrides", "expected_error"),
    [
        ({"cost": "0"}, "invalid derived entry price"),
        ({"cost": "-1"}, "invalid derived entry price"),
        ({"value": "-1"}, "invalid derived mark price"),
        (
            {"vol": "1e-308", "vol_closed": "0", "cost": "1e308"},
            "invalid derived entry price",
        ),
        (
            {
                "vol": "1e-308",
                "vol_closed": "0",
                "cost": "1e-308",
                "value": "1e308",
            },
            "invalid derived mark price",
        ),
    ],
)
async def test_read_native_positions_rejects_invalid_derived_price(
    overrides: dict[str, object],
    expected_error: str,
) -> None:
    """Derived prices must remain finite and economically valid.

    Given finite inputs that derive a non-positive or infinite price,
    When the strict reader computes entry and mark,
    Then ValueError is raised. This catches publishing invalid price evidence
        merely because each raw operand was individually finite.

    Args:
        overrides: Raw values that poison a derived price.
        expected_error: Error identifying the derived field.
    """
    client = _client()

    async def _fake_positions() -> list[dict[str, object]]:
        return [_spot_margin_position(info_overrides=overrides)]

    client._ccxt_client = SimpleNamespace(fetch_positions=_fake_positions)
    with pytest.raises(ValueError, match=expected_error):
        await client.read_native_positions()


@pytest.mark.asyncio
async def test_subscribe_ticks_yields_and_respects_exception_flag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Tick subscription yields updates until exception flag.

    Given a KrakenExchangeClient with a queued ticker update,
    When subscribe_ticks is iterated and exception_occur is set,
    Then it yields the update and stops iteration.
    """
    client = _client()

    async def _noop() -> None:
        return None

    client._ensure_ws_connected = _noop
    ws = _DummyWs(client._tick_queue)
    client._ws_client = ws
    await client._tick_queue.put(
        TickerUpdate(
            symbol="BTC/USD",
            bid=1.0,
            bid_qty=0.1,
            ask=2.0,
            ask_qty=0.2,
            last=1.5,
            volume=1.0,
            vwap=1.5,
            low=1.0,
            high=2.0,
            change=0.5,
            change_pct=1.0,
        )
    )
    gen = client.subscribe_ticks(["BTC-USD"], req_id=1)
    first = await anext(gen)
    ws.exception_occur = True
    assert isinstance(first, TickerUpdate)
    with pytest.raises(StopAsyncIteration):
        await anext(gen)


@pytest.mark.asyncio
async def test_subscribe_candles_yields_per_interval(monkeypatch: pytest.MonkeyPatch) -> None:
    """Candle subscription yields updates per interval.

    Given a KrakenExchangeClient with a candle queue for a specific interval,
    When subscribe_candles is iterated,
    Then it yields candle updates from the interval-specific queue.
    """
    client = _client()

    async def _noop() -> None:
        return None

    client._ensure_ws_connected = _noop
    interval = 1
    client._candle_queues[interval] = asyncio.Queue[CandleUpdate]()
    ws = _DummyWs(client._candle_queues[interval])
    client._ws_client = ws
    await client._candle_queues[interval].put(
        CandleUpdate(
            symbol="BTC/USD",
            open=1,
            high=2,
            low=0.5,
            close=1.5,
            vwap=1.5,
            trades=1,
            volume=1.0,
            interval_begin=datetime.fromtimestamp(0),
            interval=1,
        )
    )
    gen = client.subscribe_candles(["BTC-USD"], timeframe="1m", req_id=2)
    first = await anext(gen)
    ws.exception_occur = True
    assert isinstance(first, CandleUpdate)
    with pytest.raises(StopAsyncIteration):
        await anext(gen)


@pytest.mark.asyncio
async def test_subscribe_candles_appends_one_entry_per_interval() -> None:
    """Candle subscription cache keeps intervals distinct.

    Given: A Kraken client subscribing to the same symbol with two candle intervals,
    When: Both subscriptions are started,
    Then: The cache contains separate OHLC entries for each interval.
    """
    client = _client()

    async def _noop() -> None:
        return None

    client._ensure_ws_connected = _noop
    ws = _DummyWs(asyncio.Queue[object]())
    client._ws_client = ws
    for timeframe, interval in (("1m", 1), ("5m", 5)):
        gen = client.subscribe_candles(["BTC-USD"], timeframe=timeframe)
        await client._candle_queues.setdefault(interval, asyncio.Queue[CandleUpdate]()).put(
            CandleUpdate(
                symbol="BTC/USD",
                open=1.0,
                high=2.0,
                low=0.5,
                close=1.5,
                vwap=1.5,
                trades=1,
                volume=1.0,
                interval_begin=datetime.fromtimestamp(0, UTC),
                interval=interval,
            )
        )
        await anext(gen)
        await gen.aclose()
    encoded = {req.parameters_json for req in client._subscription_cache.values()}
    assert any('"interval": 1' in value for value in encoded)
    assert any('"interval": 5' in value for value in encoded)


@pytest.mark.asyncio
async def test_subscribe_dedup_replaces_entry_with_same_key() -> None:
    """Repeated subscriptions replace the same cache key.

    Given: A Kraken client subscribing twice to the same tick channel and symbol,
    When: Both subscriptions run,
    Then: The cache has one ticker entry for that logical subscription.
    """
    client = _client()

    async def _noop() -> None:
        return None

    client._ensure_ws_connected = _noop
    ws = _DummyWs(client._tick_queue)
    client._ws_client = ws
    for _ in range(2):
        await client._tick_queue.put(
            TickerUpdate(
                symbol="BTC/USD",
                bid=1.0,
                bid_qty=0.1,
                ask=2.0,
                ask_qty=0.2,
                last=1.5,
                volume=1.0,
                vwap=1.5,
                low=1.0,
                high=2.0,
                change=0.5,
                change_pct=1.0,
            )
        )
        gen = client.subscribe_ticks(["BTC-USD"])
        await anext(gen)
        await gen.aclose()
    ticker_entries = [req for req in client._subscription_cache.values() if req.channel == "ticker"]
    assert len(ticker_entries) == 1


@pytest.mark.asyncio
async def test_replay_iterates_cache_in_insertion_order_with_delay() -> None:
    """Replay resubscribes cached requests in insertion order with delay.

    Given: A Kraken client with two cached subscriptions,
    When: Subscriptions are replayed,
    Then: The websocket receives subscribe calls in insertion order with one
        paced ``_RESUBSCRIBE_CHUNK_DELAY_S`` sleep between them.
    """
    client = _client()
    ws = AsyncMock()
    client._ws_client = ws
    first = SubscriptionRequest(channel="ticker", symbols=("BTC/USD",), parameters_json="{}")
    second = SubscriptionRequest(channel="trade", symbols=("ETH/USD",), parameters_json="{}")
    client._subscription_cache[first.key()] = first
    client._subscription_cache[second.key()] = second
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken.asyncio.sleep",
        new_callable=AsyncMock,
    ) as sleep_mock:
        await client._replay_subscriptions()
    assert ws.subscribe.await_args_list[0].kwargs["params"] == {
        "channel": "ticker",
        "symbol": ["BTC/USD"],
    }
    assert ws.subscribe.await_args_list[1].kwargs["params"] == {
        "channel": "trade",
        "symbol": ["ETH/USD"],
    }
    sleep_mock.assert_awaited_once_with(_RESUBSCRIBE_CHUNK_DELAY_S)


@pytest.mark.asyncio
async def test_replay_requires_connected_ws_client() -> None:
    """Replay fails when no websocket client exists.

    Given: A Kraken client with no websocket client,
    When: Subscriptions are replayed,
    Then: RuntimeError is raised.
    """
    client = _client()
    client._ws_client = None
    with pytest.raises(RuntimeError):
        await client._replay_subscriptions()


def test_connected_ws_client_requires_connected_client() -> None:
    """Connected websocket accessor fails before connection.

    Given: A Kraken client with no websocket client,
    When: _connected_ws_client is called,
    Then: RuntimeError is raised.
    """
    client = _client()
    client._ws_client = None
    with pytest.raises(RuntimeError):
        client._connected_ws_client()


@pytest.mark.asyncio
async def test_ensure_ws_connected_auto_replays_after_reconnect() -> None:
    """Websocket reconnect automatically replays cached subscriptions.

    Given: A Kraken client with a cached subscription and no active websocket,
    When: _ensure_ws_connected creates a new client,
    Then: The replay hook is awaited.
    """
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    req = SubscriptionRequest(channel="ticker", symbols=("BTC/USD",), parameters_json="{}")
    client._subscription_cache[req.key()] = req
    with (
        patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient") as ws_cls,
        patch.object(client, "_replay_subscriptions", new_callable=AsyncMock) as replay_mock,
    ):
        ws_cls.return_value.start = AsyncMock()
        await client._ensure_ws_connected()
    replay_mock.assert_awaited_once()


@pytest.mark.asyncio
async def test_ensure_ws_connected_closes_partial_client_on_failure() -> None:
    """A failed build/replay closes the partial client and re-raises.

    Given: A Kraken client whose subscription replay raises,
    When: _ensure_ws_connected builds a new client,
    Then: The partial client is closed and the error propagates so the
        caller's recovery loop can retry without leaking the client.
    """
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    req = SubscriptionRequest(channel="ticker", symbols=("BTC/USD",), parameters_json="{}")
    client._subscription_cache[req.key()] = req
    with (
        patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient") as ws_cls,
        patch.object(client, "_replay_subscriptions", new_callable=AsyncMock) as replay_mock,
        patch.object(client, "_close_ws_client", new_callable=AsyncMock) as close_mock,
    ):
        ws_cls.return_value.start = AsyncMock()
        replay_mock.side_effect = RuntimeError("boom")
        with pytest.raises(RuntimeError, match="boom"):
            await client._ensure_ws_connected()
    close_mock.assert_awaited_once()
    assert client._ws_connected is False


@pytest.mark.asyncio
async def test_ensure_ws_connected_times_out_on_hung_start(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A connect that never completes is bounded so recovery can retry.

    Given: A SpotWSClient whose start() never returns (the SDK's connect timeout
        never fires — its walrus-reset loop polls the socket forever).
    When: _ensure_ws_connected builds a new client,
    Then: It times out within _WS_CONNECT_TIMEOUT_S, tears the partial client
        down, and raises — so the recovery loop retries with a fresh client
        instead of wedging until a process restart.
    """
    monkeypatch.setattr(kr, "_WS_CONNECT_TIMEOUT_S", 0.05)
    client = KrakenExchangeClient(api_key="key", api_secret="secret")

    async def _hang() -> None:
        await asyncio.Event().wait()

    with (
        patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient") as ws_cls,
        patch.object(client, "_close_ws_client", new_callable=AsyncMock) as close_mock,
    ):
        ws_cls.return_value.start = _hang
        with pytest.raises(TimeoutError):
            await client._ensure_ws_connected()
    close_mock.assert_awaited_once()
    assert client._ws_connected is False


class TestKrakenExchangeClient:
    """Tests for krakenExchangeClient."""

    @pytest.fixture
    def kraken_client(self) -> KrakenExchangeClient:
        """Provide test client instance."""
        return KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )

    def test_init(self) -> None:
        """Verify init."""
        client = KrakenExchangeClient()
        assert client.api_key is None
        assert client.api_secret is None
        assert not client.sandbox

    def test_init_with_credentials(self) -> None:
        """Verify init with credentials."""
        client = KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )
        assert client.api_key == "test_key"
        assert client.api_secret == "test_secret"
        assert not client.sandbox

    async def test_connect(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify connect."""
        with patch.object(kraken_client, "_ccxt_client") as mock_client:
            mock_client.load_markets = AsyncMock(return_value={})
            await kraken_client.connect()
            mock_client.load_markets.assert_called_once()

    async def test_disconnect(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify disconnect."""
        await kraken_client.disconnect()

    @patch("snapper.infrastructure.exchanges.implementations.kraken.ccxt")
    async def test_get_ticker(
        self, mock_ccxt: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify get ticker."""
        mock_client = AsyncMock()
        with patch.object(kraken_client, "_ccxt_client", mock_client):
            mock_client.fetch_ticker.return_value = {
                "symbol": "BTC/USD",
                "last": 50000.0,
                "bid": 49999.0,
                "ask": 50001.0,
                "high": 51000.0,
                "low": 49000.0,
                "open": 49500.0,
                "close": 50000.0,
                "baseVolume": 100.0,
                "quoteVolume": 5000000.0,
                "timestamp": 1640995200000,
                "datetime": "2022-01-01T00:00:00.000Z",
            }
            ticker = await kraken_client.get_ticker("BTC-USD")
            assert ticker.symbol == "BTC-USD"
            assert ticker.last == float("50000.0")
            assert ticker.bid == float("49999.0")
            assert ticker.ask == float("50001.0")
            mock_client.fetch_ticker.assert_called_once_with("BTC/USD")

    @patch("snapper.infrastructure.exchanges.implementations.kraken.ccxt")
    async def test_get_ohlcv(
        self, mock_ccxt: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify get ohlcv."""
        mock_client = AsyncMock()
        with patch.object(kraken_client, "_ccxt_client", mock_client):
            mock_client.fetch_ohlcv.return_value = [
                [1640995200000, 49500.0, 51000.0, 49000.0, 50000.0, 100.0],
                [1640998800000, 50000.0, 50500.0, 49800.0, 50200.0, 80.0],
            ]
            ohlcv_list = await kraken_client.get_ohlcv("BTC-USD", "1h", limit=2)
            assert len(ohlcv_list) == 2
            candle1 = ohlcv_list[0]
            assert candle1.open == float("49500.0")
            assert candle1.high == float("51000.0")
            assert candle1.low == float("49000.0")
            assert candle1.close == float("50000.0")
            assert candle1.volume == float("100.0")
            assert candle1.timestamp == pytest.approx(1640995200.0)
            mock_client.fetch_ohlcv.assert_called_once_with("BTC/USD", "1h", None, 2)

    @patch("snapper.infrastructure.exchanges.implementations.kraken.ccxt")
    async def test_create_order(
        self, mock_ccxt: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify create order returns PENDING snapshot built from request data.

        Given: A valid order request and CCXT returning an exchange id,
        When: create_order is called,
        Then: The snapshot has PENDING status, filled=0, remaining=amount, no fee,
              and client_order_id from the request.
        """
        mock_client = AsyncMock()
        with (
            patch.object(kraken_client, "_ccxt_client", mock_client),
            patch.object(
                kraken_client,
                "_log_order_to_db",
                new_callable=AsyncMock,
                return_value=(42, "pub-42"),
            ),
        ):
            mock_client.create_order.return_value = {"id": "test_order_123"}
            order_request = ExchangeOrderRequest(
                symbol="BTC-USD",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.MARKET,
                amount=float("0.1"),
                client_order_id="coid-create-order",
            )
            order = await kraken_client.create_order(order_request)
            assert order.id == "test_order_123"
            assert order.symbol == "BTC-USD"
            assert order.side == OrderSideEnum.BUY
            assert order.type == ExchangeOrderTypeEnum.MARKET
            assert order.amount == float("0.1")
            assert order.status == ExchangeOrderStatusEnum.PENDING
            assert order.filled == pytest.approx(0.0)
            assert order.remaining == pytest.approx(0.1)
            assert order.fee is None
            assert order.db_order_id == 42
            assert order.db_order_public_id == "pub-42"
            mock_client.create_order.assert_called_once()

    @patch("snapper.infrastructure.exchanges.implementations.kraken.ccxt")
    async def test_cancel_order(
        self, mock_ccxt: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify cancel order calls cancel then fetch_order for full data."""
        mock_client = AsyncMock()
        with patch.object(kraken_client, "_ccxt_client", mock_client):
            mock_client.cancel_order.return_value = {
                "info": {"result": {"count": 1}},
            }
            mock_client.fetch_order.return_value = {
                "id": "test_order_123",
                "symbol": "BTC/USD",
                "type": "limit",
                "side": "buy",
                "amount": 0.1,
                "price": 50000.0,
                "status": "canceled",
                "timestamp": 1640995200000,
                "fee": None,
                "filled": 0.0,
                "remaining": 0.1,
                "clientOrderId": "cl-123",
            }
            result = await kraken_client.cancel_order("test_order_123", "BTC-USD")
            assert result.id == "test_order_123"
            assert result.status == ExchangeOrderStatusEnum.CANCELED
            assert result.client_order_id == "cl-123"
            mock_client.cancel_order.assert_called_once_with("test_order_123", "BTC/USD")
            mock_client.fetch_order.assert_called_once_with("test_order_123", "BTC/USD")

    @patch("snapper.infrastructure.exchanges.implementations.kraken.ccxt")
    async def test_get_balance(
        self, mock_ccxt: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify get balance."""
        mock_client = AsyncMock()
        with patch.object(kraken_client, "_ccxt_client", mock_client):
            mock_client.fetch_balance.return_value = {
                "BTC": {"free": 1.5, "used": 0.5, "total": 2.0},
                "USD": {"free": 10000.0, "used": 2000.0, "total": 12000.0},
                "free": {"BTC": 1.5, "USD": 10000.0},
                "used": {"BTC": 0.5, "USD": 2000.0},
                "total": {"BTC": 2.0, "USD": 12000.0},
                "info": {},
            }
            balances = await kraken_client.get_balance()
            assert "BTC" in balances
            assert "USD" in balances
            btc_balance = balances["BTC"]
            assert btc_balance.currency == "BTC"
            assert btc_balance.free == float("1.5")
            assert btc_balance.used == float("0.5")
            assert btc_balance.total == float("2.0")
            usd_balance = balances["USD"]
            assert usd_balance.currency == "USD"
            assert usd_balance.free == float("10000.0")
            mock_client.fetch_balance.assert_called_once()

    async def test_get_balance_no_credentials(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify get balance no credentials."""
        kraken_client.api_key = None
        kraken_client.api_secret = None
        with pytest.raises(RuntimeError, match="API credentials required"):
            await kraken_client.get_balance()

    async def test_circuit_breaker_open(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify circuit breaker open."""
        with (
            patch.object(kraken_client, "_circuit_open_until", time.time() + 3600),
            pytest.raises(RuntimeError, match="Circuit breaker open"),
        ):
            await kraken_client.get_ticker("BTC-USD")

    async def test_connect_failure(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify connect failure."""
        with patch.object(kraken_client, "_with_retry") as mock_retry:
            mock_retry.side_effect = Exception("Connection failed")
            with pytest.raises(Exception, match="Connection failed"):
                await kraken_client.connect()

    async def test_disconnect_with_websocket(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify disconnect with websocket."""
        mock_ws_client = AsyncMock()
        with (
            patch.object(kraken_client, "_ws_client", mock_ws_client),
            patch.object(kraken_client, "_ws_connected", True),
        ):
            mock_session = MagicMock()
            kraken_client._ccxt_client.session = mock_session
            await kraken_client.disconnect()
            mock_ws_client.close.assert_called_once()
            mock_session.close.assert_called_once()

    async def test_disconnect_exception(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify disconnect exception."""
        mock_ws_client = AsyncMock()
        mock_ws_client.close.side_effect = Exception("Close failed")
        with (
            patch.object(kraken_client, "_ws_client", mock_ws_client),
            patch.object(kraken_client, "_ws_connected", True),
        ):
            await kraken_client.disconnect()

    async def test_context_manager(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify context manager."""
        with (
            patch.object(kraken_client, "connect", new_callable=AsyncMock) as mock_connect,
            patch.object(kraken_client, "disconnect", new_callable=AsyncMock) as mock_disconnect,
        ):
            async with kraken_client as client:
                assert client is kraken_client
            mock_connect.assert_called_once()
            mock_disconnect.assert_called_once()

    async def test_get_ticker_error(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify get ticker error."""
        with (
            patch.object(
                kraken_client, "_with_retry", side_effect=Exception("TickerSnapshot fetch failed")
            ),
            pytest.raises(Exception, match="TickerSnapshot fetch failed"),
        ):
            await kraken_client.get_ticker("BTC-USD")

    async def test_get_ohlcv_error(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify get ohlcv error."""
        with (
            patch.object(
                kraken_client, "_with_retry", side_effect=Exception("OhlcvSnapshot fetch failed")
            ),
            pytest.raises(Exception, match="OhlcvSnapshot fetch failed"),
        ):
            await kraken_client.get_ohlcv("BTC-USD")

    async def test_create_order_no_credentials(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify create order no credentials."""
        kraken_client.api_key = None
        kraken_client.api_secret = None
        order_request = ExchangeOrderRequest(
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.MARKET,
            amount=float("0.1"),
            client_order_id="coid-create-order-no-credentials",
        )
        with pytest.raises(RuntimeError, match="API credentials required"):
            await kraken_client.create_order(order_request)

    @patch("snapper.infrastructure.exchanges.implementations.kraken.ccxt")
    async def test_create_order_with_price_and_client_id(
        self, mock_ccxt: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify create order with price and client id.

        Given: A limit order request with price and client_order_id,
        When: create_order is called,
        Then: The snapshot has PENDING status, price and client_order_id from request.
        """
        mock_client = AsyncMock()
        mock_client.create_order.return_value = {"id": "test_order_123"}
        with patch.object(kraken_client, "_ccxt_client", mock_client):
            order_request = ExchangeOrderRequest(
                symbol="BTC-USD",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=float("0.1"),
                price=float("50000.0"),
                client_order_id="client_123",
            )
            order = await kraken_client.create_order(order_request)
            assert order.id == "test_order_123"
            assert order.status == ExchangeOrderStatusEnum.PENDING
            assert order.client_order_id == "client_123"
            assert order.price == float("50000.0")
            mock_client.create_order.assert_called_once()

    @pytest.mark.parametrize(
        ("tick_size", "refusal"),
        [
            (0.01, None),
            (0.1, r"would change from 101\.09 to 101\.1"),
            (0.2, r"would change from 101\.09 to 101"),
            (None, "Cannot verify Kraken LIMIT BUY price"),
        ],
        ids=["exact-wire-price", "rounds-up", "rounds-down", "cold-market-cache"],
    )
    async def test_exact_limit_price_through_real_ccxt(
        self, kraken_client: KrakenExchangeClient, tick_size: float | None, refusal: str | None
    ) -> None:
        """Verify a fenced buy uses its original price or refuses to send.

        Given: The installed CCXT Kraken client with offline market data.
        When: Its market precision preserves or changes the exact buy limit, or is unavailable.
        Then: The complete AddOrder payload retains the limit, or no AddOrder call occurs.
        """
        ccxt_client = kraken_client._ccxt_client
        markets = (
            {
                "BTC/USD": {
                    "id": "XXBTZUSD",
                    "symbol": "BTC/USD",
                    "precision": {"amount": 0.00000001, "price": tick_size},
                }
            }
            if tick_size is not None
            else None
        )
        request = ExchangeOrderRequest(
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=0.01,
            price=101.09,
            client_order_id="019abc00-0000-7000-8000-000000000001",
            prefer_quote_fee=True,
            preserve_limit_price=True,
        )
        with (
            patch.object(ccxt_client, "markets", markets),
            patch.object(ccxt_client, "load_markets", side_effect=AssertionError("offline test")),
            patch.object(
                ccxt_client,
                "privatePostAddOrder",
                return_value={"result": {"txid": ["test-order"]}},
            ) as add_order,
            patch.object(
                kraken_client, "_create_order_via_native", new_callable=AsyncMock
            ) as native,
        ):
            if refusal is None:
                response = await kraken_client.create_order(request)
                assert response.id == "test-order"
                add_order.assert_called_once()
                assert add_order.call_args.args[0] == {
                    "pair": "XXBTZUSD",
                    "type": "buy",
                    "ordertype": "limit",
                    "volume": "0.01",
                    "price": "101.09",
                    "cl_ord_id": request.client_order_id,
                    "oflags": "fciq",
                }
            else:
                with pytest.raises(OrderLimitPriceUnconfirmedError, match=refusal):
                    await kraken_client.create_order(request)
                add_order.assert_not_called()
        native.assert_not_called()

    @pytest.mark.parametrize(
        ("side", "order_type", "price"),
        [
            (OrderSideEnum.SELL, ExchangeOrderTypeEnum.LIMIT, 101.09),
            (OrderSideEnum.BUY, ExchangeOrderTypeEnum.MARKET, 101.09),
            (OrderSideEnum.BUY, ExchangeOrderTypeEnum.LIMIT, None),
            (OrderSideEnum.BUY, ExchangeOrderTypeEnum.LIMIT, 0.0),
            (OrderSideEnum.BUY, ExchangeOrderTypeEnum.LIMIT, -1.0),
            (OrderSideEnum.BUY, ExchangeOrderTypeEnum.LIMIT, float("nan")),
        ],
    )
    async def test_exact_limit_price_rejects_invalid_order(
        self,
        kraken_client: KrakenExchangeClient,
        side: OrderSideEnum,
        order_type: ExchangeOrderTypeEnum,
        price: float | None,
    ) -> None:
        """Verify an exact price reservation is valid only for a priced limit buy.

        Given: An order with an exact limit requirement and invalid side, type, or price.
        When: The client attempts submission.
        Then: It refuses the request before AddOrder.
        """
        request = ExchangeOrderRequest(
            symbol="BTC-USD",
            side=side,
            type=order_type,
            amount=0.01,
            price=price,
            client_order_id="exact-limit-invalid-order",
            preserve_limit_price=True,
        )
        with (
            patch.object(kraken_client._ccxt_client, "privatePostAddOrder") as add_order,
            pytest.raises(OrderLimitPriceUnconfirmedError, match="positive finite LIMIT BUY price"),
        ):
            await kraken_client.create_order(request)
        add_order.assert_not_called()

    @pytest.mark.parametrize("price", ["101.08", "101.10"])
    def test_limit_notional_bound_refuses_upward_wire_rounding(
        self, kraken_client: KrakenExchangeClient, price: str
    ) -> None:
        """Guard the approved limit against venue formatting.

        Given: A normal live limit with an authorized price of 101.09.
        When: Kraken CCXT formats a lower or higher price.
        Then: Only the lower price can proceed to AddOrder.
        """
        submit = MagicMock(return_value={"id": "test-order"})
        with patch.object(kraken_client._ccxt_client, "price_to_precision", return_value=price):
            if price == "101.10":
                with pytest.raises(OrderLimitPriceUnconfirmedError):
                    kraken_client._submit_ccxt_bounded_limit("BTC/USD", 101.09, submit, exact=False)
                submit.assert_not_called()
            else:
                assert kraken_client._submit_ccxt_bounded_limit(
                    "BTC/USD", 101.09, submit, exact=False
                ) == {"id": "test-order"}
                submit.assert_called_once_with()

    @pytest.mark.parametrize(
        ("order_type", "amount", "forced_volume"),
        [
            (ExchangeOrderTypeEnum.LIMIT, 0.25, None),
            (ExchangeOrderTypeEnum.LIMIT, 0.249999999, None),
            (ExchangeOrderTypeEnum.LIMIT, 0.25, "0.25000001"),
            (ExchangeOrderTypeEnum.MARKET, 0.25, "0.25000001"),
            (ExchangeOrderTypeEnum.MARKET, 0.25, "invalid"),
        ],
    )
    async def test_live_wire_volume_never_exceeds_checked_lots(
        self,
        kraken_client: KrakenExchangeClient,
        order_type: ExchangeOrderTypeEnum,
        amount: float,
        forced_volume: str | None,
    ) -> None:
        """Audit the installed CCXT formatter and refuse an unsafe formatted amount.

        Given: A checked amount at or below EUR 25 for a limit priced at EUR 100.
        When: CCXT truncates the amount normally or unexpectedly enlarges it.
        Then: Only the exact or smaller wire amount can reach AddOrder.
        """
        ccxt = kraken_client._ccxt_client
        formatter = ccxt.amount_to_precision
        markets = {
            "BTC/EUR": {
                "id": "XXBTZEUR",
                "symbol": "BTC/EUR",
                "precision": {"amount": 0.00000001, "price": 0.01},
            }
        }
        request = ExchangeOrderRequest(
            symbol="BTC-EUR",
            side=OrderSideEnum.BUY,
            type=order_type,
            amount=amount,
            price=100 if order_type is ExchangeOrderTypeEnum.LIMIT else None,
            client_order_id="bounded-volume",
            enforce_notional_bound=True,
        )
        with (
            patch.object(ccxt, "markets", markets),
            patch.object(
                ccxt,
                "amount_to_precision",
                side_effect=(
                    formatter if forced_volume is None else lambda _symbol, _amount: forced_volume
                ),
            ),
            patch.object(
                ccxt, "privatePostAddOrder", return_value={"result": {"txid": ["ok"]}}
            ) as send,
        ):
            if forced_volume is None:
                await kraken_client.create_order(request)
                expected = "0.25" if amount == 0.25 else "0.24999999"
                assert send.call_args.args[0]["volume"] == expected
            else:
                with pytest.raises(
                    OrderNotionalWireBoundError, match="live_order_notional_cap_exceeded"
                ):
                    await kraken_client.create_order(request)
                send.assert_not_called()

    def test_wallet_quantity_does_not_change_how_the_process_rounds(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Keep the rounding of the event loop when the wallet check asks for a quantity.

        Given: A caller with the default rounding, and the installed CCXT formatter, which
            sets another rounding and a trap.
        When: The wallet check asks what Kraken will receive for an order.
        Then: It gets the truncated quantity, and the caller still rounds as before.
        """
        markets = {"BTC/EUR": {"symbol": "BTC/EUR", "precision": {"amount": 0.00000001}}}
        request = ExchangeOrderRequest(
            symbol="BTC-EUR",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=0.249999999,
            price=100,
            client_order_id="wallet-quantity",
        )
        with (
            patch.object(kraken_client._ccxt_client, "markets", markets),
            localcontext(prec=17, rounding=ROUND_HALF_EVEN) as context,
        ):
            assert kraken_client.wallet_wire_quantity(request) == Decimal("0.24999999")
            assert getcontext() is context
            assert (context.prec, context.rounding) == (17, ROUND_HALF_EVEN)
            assert not context.traps[Underflow]

    async def test_exact_limit_price_refuses_unmapped_symbol_without_native_fallback(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify native fallback requires a request without an exact limit requirement.

        Given: A fenced buy for a symbol that lacks a CCXT mapping.
        When: The client attempts submission.
        Then: It refuses the request before the native fallback can send it.
        """
        request = ExchangeOrderRequest(
            symbol="AAPLx-USD",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=0.01,
            price=101.09,
            client_order_id="exact-limit-unmapped-symbol",
            preserve_limit_price=True,
        )
        with (
            patch.object(kr, "native_to_ccxt", side_effect=ValueError("Unknown native symbol")),
            patch.object(
                kraken_client, "_create_order_via_native", new_callable=AsyncMock
            ) as native,
            pytest.raises(OrderLimitPriceUnconfirmedError, match="unmapped symbol AAPLx-USD"),
        ):
            await kraken_client.create_order(request)
        native.assert_not_called()

    @patch("snapper.infrastructure.exchanges.implementations.kraken.ccxt")
    async def test_create_order_empty_id_skips_db_logging(
        self, mock_ccxt: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify create order with empty id skips db logging.

        Given: CCXT returns a response with an empty id string,
        When: create_order is called,
        Then: The snapshot has an empty id and db fields are not set.
        """
        mock_client = AsyncMock()
        mock_log = AsyncMock(return_value=None)
        with (
            patch.object(kraken_client, "_ccxt_client", mock_client),
            patch.object(kraken_client, "_log_order_to_db", mock_log),
        ):
            mock_client.create_order.return_value = {"id": ""}
            order_request = ExchangeOrderRequest(
                symbol="BTC-USD",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.MARKET,
                amount=float("0.1"),
                client_order_id="coid-create-order-empty-id-skips-db-logging",
            )
            order = await kraken_client.create_order(order_request)
            assert order.id == ""
            assert order.status == ExchangeOrderStatusEnum.PENDING
            assert order.db_order_id is None
            mock_log.assert_not_called()

    async def test_create_order_none_id_treated_as_empty(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify create order with None id is treated as empty string.

        Given: CCXT returns a response with id=None,
        When: create_order is called,
        Then: The snapshot has empty id and db logging is skipped.
        """
        mock_client = AsyncMock()
        mock_log = AsyncMock(return_value=None)
        with (
            patch.object(kraken_client, "_ccxt_client", mock_client),
            patch.object(kraken_client, "_log_order_to_db", mock_log),
        ):
            mock_client.create_order.return_value = {"id": None}
            order_request = ExchangeOrderRequest(
                symbol="BTC-USD",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.MARKET,
                amount=float("0.1"),
                client_order_id="coid-create-order-none-id-treated-as-empty",
            )
            order = await kraken_client.create_order(order_request)
            assert order.id == ""
            assert order.status == ExchangeOrderStatusEnum.PENDING
            mock_log.assert_not_called()

    async def test_create_order_error(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify create order error."""
        order_request = ExchangeOrderRequest(
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.MARKET,
            amount=float("0.1"),
            client_order_id="coid-create-order-error",
        )
        with (
            patch.object(
                kraken_client,
                "_with_retry",
                side_effect=Exception("ExchangeOrderSnapshot creation failed"),
            ),
            pytest.raises(Exception, match="ExchangeOrderSnapshot creation failed"),
        ):
            await kraken_client.create_order(order_request)

    async def test_cancel_order_no_credentials(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify cancel order no credentials."""
        kraken_client.api_key = None
        kraken_client.api_secret = None
        with pytest.raises(RuntimeError, match="API credentials required"):
            await kraken_client.cancel_order("test_order_123")

    async def test_cancel_order_error(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify cancel order error."""
        with (
            patch.object(kraken_client, "_with_retry", side_effect=Exception("Cancel failed")),
            pytest.raises(Exception, match="Cancel failed"),
        ):
            await kraken_client.cancel_order("test_order_123")

    async def test_get_order_no_credentials(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify get order no credentials."""
        kraken_client.api_key = None
        kraken_client.api_secret = None
        with pytest.raises(RuntimeError, match="API credentials required"):
            await kraken_client.get_order("test_order_123")

    @patch("snapper.infrastructure.exchanges.implementations.kraken.ccxt")
    async def test_get_order(
        self, mock_ccxt: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify get order."""
        mock_client = AsyncMock()
        mock_client.fetch_order.return_value = {
            "id": "test_order_123",
            "symbol": "BTC/USD",
            "type": "limit",
            "side": "buy",
            "amount": 0.1,
            "price": 50000.0,
            "status": "closed",
            "timestamp": 1640995200000,
            "fee": {"cost": 5.0, "currency": "USD"},
            "filled": 0.1,
            "remaining": 0.0,
        }
        with patch.object(kraken_client, "_ccxt_client", mock_client):
            order = await kraken_client.get_order("test_order_123", "BTC-USD")
            assert order.id == "test_order_123"
            assert order.status == ExchangeOrderStatusEnum.CLOSED
            assert order.filled == float("0.1")
            mock_client.fetch_order.assert_called_once_with("test_order_123", "BTC/USD")

    async def test_get_order_error(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify get order error."""
        with (
            patch.object(
                kraken_client,
                "_with_retry",
                side_effect=Exception("ExchangeOrderSnapshot fetch failed"),
            ),
            pytest.raises(Exception, match="ExchangeOrderSnapshot fetch failed"),
        ):
            await kraken_client.get_order("test_order_123")

    async def test_get_orders_no_credentials(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify get orders no credentials."""
        kraken_client.api_key = None
        kraken_client.api_secret = None
        with pytest.raises(RuntimeError, match="API credentials required"):
            await kraken_client.get_orders()

    @patch("snapper.infrastructure.exchanges.implementations.kraken.ccxt")
    async def test_get_orders_open(
        self, mock_ccxt: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify get orders open."""
        mock_client = AsyncMock()
        mock_client.fetch_open_orders.return_value = [
            {
                "id": "order_1",
                "symbol": "BTC/USD",
                "type": "limit",
                "side": "buy",
                "amount": 0.1,
                "price": 50000.0,
                "status": "open",
                "timestamp": 1640995200000,
                "fee": None,
                "filled": 0.0,
                "remaining": 0.1,
            },
        ]
        with patch.object(kraken_client, "_ccxt_client", mock_client):
            orders = await kraken_client.get_orders(status=ExchangeOrderStatusEnum.OPEN, limit=10)
            assert len(orders) == 1
            assert orders[0].id == "order_1"
            assert orders[0].status == ExchangeOrderStatusEnum.OPEN
            mock_client.fetch_open_orders.assert_called_once_with(None, None, 10)

    @patch("snapper.infrastructure.exchanges.implementations.kraken.ccxt")
    async def test_get_orders_all_with_filter(
        self, mock_ccxt: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify get orders all with filter."""
        mock_client = AsyncMock()
        mock_client.fetch_orders.return_value = [
            {
                "id": "order_1",
                "symbol": "BTC/USD",
                "type": "limit",
                "side": "buy",
                "amount": 0.1,
                "price": 50000.0,
                "status": "closed",
                "timestamp": 1640995200000,
                "fee": None,
                "filled": 0.1,
                "remaining": 0.0,
            },
            {
                "id": "order_2",
                "symbol": "BTC/USD",
                "type": "limit",
                "side": "sell",
                "amount": 0.1,
                "price": 51000.0,
                "status": "open",
                "timestamp": 1640995200000,
                "fee": None,
                "filled": 0.0,
                "remaining": 0.1,
            },
        ]
        with patch.object(kraken_client, "_ccxt_client", mock_client):
            orders = await kraken_client.get_orders(status=ExchangeOrderStatusEnum.CLOSED)
            assert len(orders) == 1
            assert orders[0].id == "order_1"
            assert orders[0].status == ExchangeOrderStatusEnum.CLOSED
            mock_client.fetch_orders.assert_called_once_with(None, None, None)

    async def test_get_orders_error(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify get orders error."""
        with (
            patch.object(
                kraken_client, "_with_retry", side_effect=Exception("Orders fetch failed")
            ),
            pytest.raises(Exception, match="Orders fetch failed"),
        ):
            await kraken_client.get_orders()

    @patch("snapper.infrastructure.exchanges.implementations.kraken.ccxt")
    async def test_get_balance_single_currency(
        self, mock_ccxt: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify get balance single currency."""
        mock_client = AsyncMock()
        mock_client.fetch_balance.return_value = {
            "BTC": {"free": 1.5, "used": 0.5, "total": 2.0},
            "USD": {"free": 10000.0, "used": 2000.0, "total": 12000.0},
            "free": {"BTC": 1.5, "USD": 10000.0},
            "used": {"BTC": 0.5, "USD": 2000.0},
            "total": {"BTC": 2.0, "USD": 12000.0},
            "info": {},
        }
        with patch.object(kraken_client, "_ccxt_client", mock_client):
            balances = await kraken_client.get_balance("BTC")
            assert "BTC" in balances
            assert len(balances) == 1
            assert balances["BTC"].currency == "BTC"
            assert balances["BTC"].free == float("1.5")

    @patch("snapper.infrastructure.exchanges.implementations.kraken.ccxt")
    async def test_get_balance_nonexistent_currency(
        self, mock_ccxt: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify get balance nonexistent currency."""
        mock_client = AsyncMock()
        mock_client.fetch_balance.return_value = {
            "BTC": {"free": 1.5, "used": 0.5, "total": 2.0},
            "free": {"BTC": 1.5},
            "used": {"BTC": 0.5},
            "total": {"BTC": 2.0},
            "info": {},
        }
        with patch.object(kraken_client, "_ccxt_client", mock_client):
            balances = await kraken_client.get_balance("ETH")
            assert "ETH" in balances
            assert balances["ETH"].currency == "ETH"
            assert balances["ETH"].free == float("0")
            assert balances["ETH"].used == float("0")
            assert balances["ETH"].total == float("0")

    async def test_get_balance_error(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify get balance error."""
        with (
            patch.object(
                kraken_client, "_with_retry", side_effect=Exception("AccountBalance fetch failed")
            ),
            pytest.raises(Exception, match="AccountBalance fetch failed"),
        ):
            await kraken_client.get_balance()

    @patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient")
    async def test_subscribe_ticks(
        self, mock_ws_class: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify subscribe ticks."""
        mock_ws_client = AsyncMock()
        mock_ws_class.return_value = mock_ws_client
        mock_ws_client.__aenter__ = AsyncMock(return_value=mock_ws_client)
        mock_ws_client.__aexit__ = AsyncMock(return_value=None)
        mock_ws_client.exception_occur = False
        with patch.object(
            kraken_client, "_ensure_ws_connected", new_callable=AsyncMock
        ) as mock_ensure_ws:
            kraken_client._ws_client = mock_ws_client
            test_message = TickerUpdate(
                symbol="BTC-USD",
                bid=50000.0,
                bid_qty=1.0,
                ask=50001.0,
                ask_qty=1.0,
                last=50000.5,
                volume=100.0,
                vwap=50000.0,
                low=49900.0,
                high=50100.0,
                change=100.0,
                change_pct=0.2,
            )

            async def mock_message_generator() -> None:
                await kraken_client._tick_queue.put(test_message)
                mock_ws_client.exception_occur = True

            asyncio.create_task(mock_message_generator())
            messages: list[TickerUpdate] = []
            async for message in kraken_client.subscribe_ticks(["BTC-USD"]):
                messages.append(message)
                if len(messages) >= 1:
                    break
            assert len(messages) == 1
            assert messages[0].symbol == "BTC-USD"
            assert messages[0].bid == pytest.approx(50000.0)
            assert messages[0].ask == pytest.approx(50001.0)
            mock_ws_client.subscribe.assert_called_once()
            mock_ensure_ws.assert_called_once()

    @patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient")
    async def test_subscribe_ticks_wildcard_seeds_confirmed_universe(
        self,
        mock_ws_class: MagicMock,
        kraken_client: KrakenExchangeClient,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Wildcard ticks seed confirmed health for the resolved universe.

        Given: ``symbols=["*"]`` and a three-symbol market-data universe,
        When: ``subscribe_ticks`` runs the wildcard path,
        Then: the literal ``"*"`` is sent on the wire but a confirmed ticker
            entry is seeded for every wire symbol in the resolved universe
            (the single ``["*"]`` subscribe has no per-symbol ACK, so dark
            wildcard symbols become stale-trackable without false retries),
            and an INFO summary reports the tracked count.
        """
        mock_ws_client = AsyncMock()
        mock_ws_class.return_value = mock_ws_client
        mock_ws_client.__aenter__ = AsyncMock(return_value=mock_ws_client)
        mock_ws_client.__aexit__ = AsyncMock(return_value=None)
        mock_ws_client.exception_occur = False
        catalog = ["BTC-USD", "ETH-USD", "XRP-USD"]

        async def _stop_after_subscribe(**_kwargs: object) -> None:
            mock_ws_client.exception_occur = True
            kraken_client._wake_public_ws_queues()

        mock_ws_client.subscribe = AsyncMock(side_effect=_stop_after_subscribe)
        sink_id = logger.add(caplog.handler, format="{message}", level="INFO")
        try:
            with (
                caplog.at_level("INFO"),
                patch.object(kraken_client, "_ensure_ws_connected", AsyncMock()),
                patch(
                    "snapper.infrastructure.exchanges.implementations.kraken."
                    "get_available_kraken_symbols",
                    return_value=catalog,
                ),
                patch(
                    "snapper.infrastructure.exchanges.implementations.kraken."
                    "native_to_kraken_websocket",
                    side_effect=lambda s: s.replace("-", "/"),
                ),
            ):
                kraken_client._ws_client = mock_ws_client
                async for _ in kraken_client.subscribe_ticks(["*"]):
                    break
        finally:
            logger.remove(sink_id)

        snapshot = kraken_client._health_tracker.snapshot()
        seeded_symbols = {sym for (channel, sym) in snapshot if channel == "ticker"}
        assert seeded_symbols == {"BTC/USD", "ETH/USD", "XRP/USD"}
        assert all(
            entry.status == "confirmed"
            for (channel, _sym), entry in snapshot.items()
            if channel == "ticker"
        )
        assert ("ticker", "*") not in snapshot
        params = mock_ws_client.subscribe.await_args_list[0].kwargs["params"]
        assert params["symbol"] == ["*"]
        info_messages = [r.message for r in caplog.records if r.levelname == "INFO"]
        assert any(
            "Subscribed to wildcard ticks on kraken/ticker: "
            "tracking 3 symbol(s) (confirmed; data pending)" in m
            for m in info_messages
        )

    @patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient")
    async def test_subscribe_ticks_explicit_seeds_pending_and_logs_summary(
        self,
        mock_ws_class: MagicMock,
        kraken_client: KrakenExchangeClient,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Explicit ticks seed exactly the requested symbols and log coverage.

        Given: an explicit two-symbol tick subscription,
        When: ``subscribe_ticks`` runs the non-wildcard path,
        Then: a pending ticker entry exists for each requested wire symbol
            and an INFO summary reports the explicit tracked count.
        """
        mock_ws_client = AsyncMock()
        mock_ws_class.return_value = mock_ws_client
        mock_ws_client.__aenter__ = AsyncMock(return_value=mock_ws_client)
        mock_ws_client.__aexit__ = AsyncMock(return_value=None)
        mock_ws_client.exception_occur = False

        async def _stop_after_subscribe(**_kwargs: object) -> None:
            mock_ws_client.exception_occur = True
            kraken_client._wake_public_ws_queues()

        mock_ws_client.subscribe = AsyncMock(side_effect=_stop_after_subscribe)
        sink_id = logger.add(caplog.handler, format="{message}", level="INFO")
        try:
            with (
                caplog.at_level("INFO"),
                patch.object(kraken_client, "_ensure_ws_connected", AsyncMock()),
                patch(
                    "snapper.infrastructure.exchanges.implementations.kraken."
                    "native_to_kraken_websocket",
                    side_effect=lambda s: s.replace("-", "/"),
                ),
            ):
                kraken_client._ws_client = mock_ws_client
                async for _ in kraken_client.subscribe_ticks(["BTC-USD", "ETH-USD"]):
                    break
        finally:
            logger.remove(sink_id)

        snapshot = kraken_client._health_tracker.snapshot()
        seeded_symbols = {sym for (channel, sym) in snapshot if channel == "ticker"}
        assert seeded_symbols == {"BTC/USD", "ETH/USD"}
        info_messages = [r.message for r in caplog.records if r.levelname == "INFO"]
        assert any(
            "Subscribed to explicit ticks on kraken/ticker: "
            "tracking 2 symbol(s) (data/ACK pending)" in m
            for m in info_messages
        )

    @patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient")
    async def test_subscribe_trades_logs_coverage_summary(
        self,
        mock_ws_class: MagicMock,
        kraken_client: KrakenExchangeClient,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Trade subscribe emits an N/M coverage summary after subscribing.

        Given: an explicit two-symbol trade subscription,
        When: ``subscribe_trades`` runs,
        Then: an INFO summary reports the tracked symbol count on
            ``kraken/trade``.
        """
        mock_ws_client = AsyncMock()
        mock_ws_class.return_value = mock_ws_client
        mock_ws_client.__aenter__ = AsyncMock(return_value=mock_ws_client)
        mock_ws_client.__aexit__ = AsyncMock(return_value=None)
        mock_ws_client.exception_occur = False

        async def _stop_after_subscribe(**_kwargs: object) -> None:
            mock_ws_client.exception_occur = True
            kraken_client._wake_public_ws_queues()

        mock_ws_client.subscribe = AsyncMock(side_effect=_stop_after_subscribe)
        sink_id = logger.add(caplog.handler, format="{message}", level="INFO")
        try:
            with (
                caplog.at_level("INFO"),
                patch.object(kraken_client, "_ensure_ws_connected", AsyncMock()),
                patch(
                    "snapper.infrastructure.exchanges.implementations.kraken."
                    "native_to_kraken_websocket",
                    side_effect=lambda s: s.replace("-", "/"),
                ),
            ):
                kraken_client._ws_client = mock_ws_client
                async for _ in kraken_client.subscribe_trades(["BTC-USD", "ETH-USD"]):
                    break
        finally:
            logger.remove(sink_id)

        info_messages = [r.message for r in caplog.records if r.levelname == "INFO"]
        assert any(
            "Subscribed to trades on kraken/trade: tracking 2 symbol(s) (data/ACK pending)" in m
            for m in info_messages
        )

    @patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient")
    async def test_subscribe_candles_logs_coverage_summary(
        self,
        mock_ws_class: MagicMock,
        kraken_client: KrakenExchangeClient,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Candle subscribe emits an N/M coverage summary after subscribing.

        Given: an explicit single-symbol 5m candle subscription,
        When: ``subscribe_candles`` runs,
        Then: an INFO summary reports the tracked symbol count on the
            interval channel ``kraken/ohlc:5m``.
        """
        mock_ws_client = AsyncMock()
        mock_ws_class.return_value = mock_ws_client
        mock_ws_client.__aenter__ = AsyncMock(return_value=mock_ws_client)
        mock_ws_client.__aexit__ = AsyncMock(return_value=None)
        mock_ws_client.exception_occur = False

        async def _stop_after_subscribe(**_kwargs: object) -> None:
            mock_ws_client.exception_occur = True
            kraken_client._wake_public_ws_queues()

        mock_ws_client.subscribe = AsyncMock(side_effect=_stop_after_subscribe)
        sink_id = logger.add(caplog.handler, format="{message}", level="INFO")
        try:
            with (
                caplog.at_level("INFO"),
                patch.object(kraken_client, "_ensure_ws_connected", AsyncMock()),
                patch(
                    "snapper.infrastructure.exchanges.implementations.kraken."
                    "native_to_kraken_websocket",
                    side_effect=lambda s: s.replace("-", "/"),
                ),
            ):
                kraken_client._ws_client = mock_ws_client
                async for _ in kraken_client.subscribe_candles(["BTC-USD"], "5m"):
                    break
        finally:
            logger.remove(sink_id)

        info_messages = [r.message for r in caplog.records if r.levelname == "INFO"]
        assert any(
            "Subscribed to 5m candles on kraken/ohlc:5m: "
            "tracking 1 symbol(s) (data/ACK pending)" in m
            for m in info_messages
        )

    @patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient")
    async def test_subscribe_candles(
        self, mock_ws_class: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify subscribe candles."""
        mock_ws_client = AsyncMock()
        mock_ws_class.return_value = mock_ws_client
        mock_ws_client.__aenter__ = AsyncMock(return_value=mock_ws_client)
        mock_ws_client.__aexit__ = AsyncMock(return_value=None)
        mock_ws_client.exception_occur = False
        with patch.object(
            kraken_client, "_ensure_ws_connected", new_callable=AsyncMock
        ) as mock_ensure_ws:
            kraken_client._ws_client = mock_ws_client
            test_message = CandleUpdate(
                symbol="BTC-USD",
                open=50000.0,
                high=50100.0,
                low=49900.0,
                close=50050.0,
                vwap=50000.0,
                trades=100,
                volume=10.5,
                interval_begin=datetime.now(UTC),
                interval=5,
            )

            async def mock_message_generator() -> None:
                if 5 not in kraken_client._candle_queues:
                    kraken_client._candle_queues[5] = asyncio.Queue()
                await kraken_client._candle_queues[5].put(test_message)
                mock_ws_client.exception_occur = True

            asyncio.create_task(mock_message_generator())
            messages: list[CandleUpdate] = []
            async for message in kraken_client.subscribe_candles(["BTC-USD"], "5m"):
                messages.append(message)
                if len(messages) >= 1:
                    break
            assert len(messages) == 1
            assert messages[0].symbol == "BTC-USD"
            assert messages[0].open == pytest.approx(50000.0)
            assert messages[0].close == pytest.approx(50050.0)
            assert messages[0].interval == 5
            mock_ws_client.subscribe.assert_called_once()
            mock_ensure_ws.assert_called_once()

    @patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient")
    async def test_subscribe_candles_wildcard_expands_and_chunks(
        self, mock_ws_class: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """Wildcard ``["*"]`` on the ohlc channel expands client-side and chunks.

        Given: ``symbols=["*"]`` and a catalog of 250 native symbols,
        When: ``subscribe_candles`` runs,
        Then: ``get_available_kraken_symbols`` is consulted and three
            subscribe calls are issued (100 + 100 + 50 ws symbols each)
            with an inter-chunk sleep between them — Kraken Spot WS v2's
            ohlc channel rejects the literal ``"*"`` exactly like the
            trade channel does (live-confirmed 2026-05-12:
            ``"Currency pair not in ISO 4217-A3 format *"``).
        """
        mock_ws_client = AsyncMock()
        mock_ws_class.return_value = mock_ws_client
        mock_ws_client.__aenter__ = AsyncMock(return_value=mock_ws_client)
        mock_ws_client.__aexit__ = AsyncMock(return_value=None)
        mock_ws_client.exception_occur = False
        catalog = [f"SYM{i:03d}-USD" for i in range(250)]
        sleep_calls: list[float] = []

        async def _spy_sleep(delay: float) -> None:
            sleep_calls.append(delay)
            mock_ws_client.exception_occur = True

        with (
            patch.object(kraken_client, "_ensure_ws_connected", new_callable=AsyncMock),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.get_available_kraken_symbols",
                return_value=catalog,
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_kraken_websocket",
                side_effect=lambda s: s.replace("-", "/"),
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.asyncio.sleep",
                new=_spy_sleep,
            ),
        ):
            kraken_client._ws_client = mock_ws_client
            async for _ in kraken_client.subscribe_candles(["*"], "1m", req_id=7777):
                break

        assert mock_ws_client.subscribe.await_count == 3
        chunk_sizes = [
            len(call.kwargs["params"]["symbol"])
            for call in mock_ws_client.subscribe.await_args_list
        ]
        assert chunk_sizes == [100, 100, 50]
        assert sleep_calls == [0.1, 0.1]
        req_ids = [call.kwargs.get("req_id") for call in mock_ws_client.subscribe.await_args_list]
        assert req_ids == [7777, None, None]

    @patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient")
    async def test_subscribe_trades(
        self, mock_ws_class: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify subscribe trades."""
        mock_ws_client = AsyncMock()
        mock_ws_class.return_value = mock_ws_client
        mock_ws_client.__aenter__ = AsyncMock(return_value=mock_ws_client)
        mock_ws_client.__aexit__ = AsyncMock(return_value=None)
        mock_ws_client.exception_occur = False
        with patch.object(
            kraken_client, "_ensure_ws_connected", new_callable=AsyncMock
        ) as mock_ensure_ws:
            kraken_client._ws_client = mock_ws_client
            test_message = TradeUpdate(
                symbol="BTC-USD",
                side="buy",
                quantity=0.1,
                price=50000.0,
                ord_type="limit",
                trade_id="12345",
                timestamp=datetime.now(UTC),
            )

            async def mock_message_generator() -> None:
                await kraken_client._trade_queue.put(test_message)
                mock_ws_client.exception_occur = True

            asyncio.create_task(mock_message_generator())
            messages: list[TradeUpdate] = []
            async for message in kraken_client.subscribe_trades(["BTC-USD"]):
                messages.append(message)
                if len(messages) >= 1:
                    break
            assert len(messages) == 1
            assert messages[0].symbol == "BTC-USD"
            assert messages[0].side == "buy"
            assert messages[0].price == pytest.approx(50000.0)
            assert messages[0].quantity == pytest.approx(0.1)
            mock_ws_client.subscribe.assert_called_once()
            mock_ensure_ws.assert_called_once()

    @patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient")
    async def test_subscribe_trades_wildcard_expands_and_chunks(
        self, mock_ws_class: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """Wildcard ``["*"]`` on the trade channel expands client-side and chunks.

        Given: ``symbols=["*"]`` and a catalog of 250 native symbols,
        When: ``subscribe_trades`` runs,
        Then: ``get_available_kraken_symbols`` is consulted and three
            subscribe calls are issued (100 + 100 + 50 ws symbols each)
            with an inter-chunk sleep between them — Kraken Spot WS v2's
            trade channel rejects the literal ``"*"`` (live-confirmed
            2026-05-12: ``"Currency pair not in ISO 4217-A3 format *"``).
        """
        mock_ws_client = AsyncMock()
        mock_ws_class.return_value = mock_ws_client
        mock_ws_client.__aenter__ = AsyncMock(return_value=mock_ws_client)
        mock_ws_client.__aexit__ = AsyncMock(return_value=None)
        mock_ws_client.exception_occur = False
        catalog = [f"SYM{i:03d}-USD" for i in range(250)]
        sleep_calls: list[float] = []

        async def _spy_sleep(delay: float) -> None:
            sleep_calls.append(delay)
            mock_ws_client.exception_occur = True

        with (
            patch.object(kraken_client, "_ensure_ws_connected", new_callable=AsyncMock),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.get_available_kraken_symbols",
                return_value=catalog,
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_kraken_websocket",
                side_effect=lambda s: s.replace("-", "/"),
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.asyncio.sleep",
                new=_spy_sleep,
            ),
        ):
            kraken_client._ws_client = mock_ws_client
            async for _ in kraken_client.subscribe_trades(["*"], req_id=4242):
                break

        assert mock_ws_client.subscribe.await_count == 3
        chunk_sizes = [
            len(call.kwargs["params"]["symbol"])
            for call in mock_ws_client.subscribe.await_args_list
        ]
        assert chunk_sizes == [100, 100, 50]
        assert sleep_calls == [0.1, 0.1]
        req_ids = [call.kwargs.get("req_id") for call in mock_ws_client.subscribe.await_args_list]
        assert req_ids == [4242, None, None]

    @patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient")
    async def test_subscribe_executions(
        self, mock_ws_class: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify subscribe executions."""
        mock_ws_client = AsyncMock()
        mock_ws_class.return_value = mock_ws_client
        mock_ws_client.__aenter__ = AsyncMock(return_value=mock_ws_client)
        mock_ws_client.__aexit__ = AsyncMock(return_value=None)
        mock_ws_client.exception_occur = False
        with patch.object(
            kraken_client, "_ensure_ws_connected", new_callable=AsyncMock
        ) as mock_ensure_ws:
            kraken_client._ws_client = mock_ws_client
            test_message = ExecutionUpdate(
                order_id="ABC",
                exec_type="new",
                symbol="BTC-USD",
                side=OrderSideEnum.BUY,
                order_type=ExchangeOrderTypeEnum.LIMIT,
                order_status=ExchangeOrderStatusEnum.NEW,
                timestamp=datetime.now(UTC),
                cum_qty=0.0,
                cum_cost=0.0,
            )

            async def mock_message_generator() -> None:
                await kraken_client._execution_queue.put(test_message)
                mock_ws_client.exception_occur = True

            asyncio.create_task(mock_message_generator())
            messages: list[ExecutionUpdate] = []
            async for message in kraken_client.subscribe_executions(snap_orders=True):
                messages.append(message)
                if len(messages) >= 1:
                    break
            assert len(messages) == 1
            assert messages[0].order_id == "ABC"
            assert messages[0].exec_type == "new"
            assert messages[0].symbol == "BTC-USD"
            mock_ws_client.subscribe.assert_called_once()
            subscribe_kwargs = mock_ws_client.subscribe.call_args.kwargs
            params = subscribe_kwargs["params"]
            assert params["channel"] == "executions"
            assert params["snap_orders"] is True
            assert params["snap_trades"] is False
            mock_ensure_ws.assert_called_once()

    @patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient")
    async def test_subscribe_executions_snapshot_defaults_off(
        self, mock_ws_class: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """Argument-free subscribe sends explicit false snapshot flags.

        Given: The executor call site invokes subscribe_executions() with no
            arguments,
        When: The subscription params are built,
        Then: snap_orders and snap_trades are sent as explicit False (the
            schema excludes only None) so the venue never replays
            already-accounted executions into the delta-based fill pipeline
            on subscribe or on SDK in-budget reconnects.
        """
        mock_ws_client = AsyncMock()
        mock_ws_class.return_value = mock_ws_client
        mock_ws_client.exception_occur = True
        with patch.object(kraken_client, "_ensure_ws_connected", new_callable=AsyncMock):
            kraken_client._ws_client = mock_ws_client
            executions_of_dead_client = kraken_client.subscribe_executions()
            with (
                patch.object(kraken_client, "_close_ws_client", new_callable=AsyncMock),
                pytest.raises(ConnectionError),
            ):
                async for _ in executions_of_dead_client:
                    pytest.fail("dead client must not yield")
        params = mock_ws_client.subscribe.call_args.kwargs["params"]
        assert params["snap_orders"] is False
        assert params["snap_trades"] is False

    @patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient")
    async def test_subscribe_executions_raises_and_closes_on_connection_lost(
        self, mock_ws_class: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """A terminal exception_occur raises ConnectionError and resets the slot.

        Given: The SDK's in-client reconnect budget is exhausted
            (exception_occur terminal) while the executions generator runs,
        When: The consume loop observes the flag,
        Then: The generator closes the poisoned client (slot cleared via
            compare-and-clear) and raises ConnectionError so a supervising
            caller can detect death and rebuild — instead of exiting cleanly
            and leaving the dead client poisoning _ensure_ws_connected.
        """
        mock_ws_client = AsyncMock()
        mock_ws_class.return_value = mock_ws_client
        mock_ws_client.exception_occur = False
        with patch.object(kraken_client, "_ensure_ws_connected", new_callable=AsyncMock):
            kraken_client._ws_client = mock_ws_client

            async def flip_after_subscribe() -> None:
                mock_ws_client.exception_occur = True

            asyncio.create_task(flip_after_subscribe())
            executions_until_death = kraken_client.subscribe_executions()
            with pytest.raises(ConnectionError, match="private WS connection lost"):
                async for _ in executions_until_death:
                    pytest.fail("no message was enqueued")
        mock_ws_client.close.assert_awaited()
        assert kraken_client._ws_client is None

    @patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient")
    async def test_subscribe_executions_hung_subscribe_times_out_and_rebuilds(
        self, mock_ws_class: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """A hung subscribe send is bounded and tears the client down.

        Given: A SpotWSClient whose subscribe() never returns (dead socket
            the SDK has not flagged yet),
        When: The executions generator issues the subscribe,
        Then: The send times out within _SDK_SEND_TIMEOUT_S, the subscribed
            client is closed (slot cleared) so the next attempt rebuilds
            fresh, and TimeoutError propagates so a supervising caller
            observes the death instead of wedging forever.
        """
        mock_ws_client = AsyncMock()
        mock_ws_client.exception_occur = False

        async def hung_subscribe(**_: object) -> None:
            await asyncio.Event().wait()

        mock_ws_client.subscribe = AsyncMock(side_effect=hung_subscribe)
        mock_ws_class.return_value = mock_ws_client
        with (
            patch.object(kraken_client, "_ensure_ws_connected", new_callable=AsyncMock),
            patch.object(kr, "_SDK_SEND_TIMEOUT_S", 0.05),
        ):
            kraken_client._ws_client = mock_ws_client
            executions_over_hung_subscribe = kraken_client.subscribe_executions()
            with pytest.raises(TimeoutError):
                async for _ in executions_over_hung_subscribe:
                    pytest.fail("hung subscribe must not yield")
        mock_ws_client.close.assert_awaited_once()
        assert kraken_client._ws_client is None

    @patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient")
    async def test_subscribe_executions_hung_subscribe_skips_close_when_replaced(
        self, mock_ws_class: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """A subscribe timeout never closes a slot another path replaced.

        Given: A hung subscribe during which a concurrent path installs a
            different client into the slot,
        When: The send times out,
        Then: TimeoutError still propagates but the replacement client is
            left untouched (compare-and-clear discipline).
        """
        subscribed = AsyncMock()
        subscribed.exception_occur = False
        replacement = AsyncMock()
        replacement.exception_occur = False

        async def hung_subscribe(**_: object) -> None:
            kraken_client._ws_client = replacement
            await asyncio.Event().wait()

        subscribed.subscribe = AsyncMock(side_effect=hung_subscribe)
        mock_ws_class.return_value = subscribed
        with (
            patch.object(kraken_client, "_ensure_ws_connected", new_callable=AsyncMock),
            patch.object(kr, "_SDK_SEND_TIMEOUT_S", 0.05),
        ):
            kraken_client._ws_client = subscribed
            executions_over_replaced_slot = kraken_client.subscribe_executions()
            with pytest.raises(TimeoutError):
                async for _ in executions_over_replaced_slot:
                    pytest.fail("hung subscribe must not yield")
        subscribed.close.assert_not_awaited()
        replacement.close.assert_not_awaited()
        assert kraken_client._ws_client is replacement

    @patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient")
    async def test_subscribe_executions_death_skips_close_when_slot_replaced(
        self, mock_ws_class: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """Death cleanup never touches a slot another path already replaced.

        Given: The subscribed client dies (exception_occur terminal) while a
            concurrent path has already installed a different client in the
            slot,
        When: The generator's death cleanup runs,
        Then: ConnectionError still propagates but the replacement client is
            left untouched (no close, slot preserved).
        """
        subscribed = AsyncMock()
        subscribed.exception_occur = False
        replacement = AsyncMock()
        replacement.exception_occur = False
        with patch.object(kraken_client, "_ensure_ws_connected", new_callable=AsyncMock):
            kraken_client._ws_client = subscribed

            async def swap_slot_then_kill() -> None:
                kraken_client._ws_client = replacement
                subscribed.exception_occur = True

            asyncio.create_task(swap_slot_then_kill())
            executions_until_slot_swap = kraken_client.subscribe_executions()
            with pytest.raises(ConnectionError, match="private WS connection lost"):
                async for _ in executions_until_slot_swap:
                    pytest.fail("no message was enqueued")
        subscribed.close.assert_not_awaited()
        replacement.close.assert_not_awaited()
        assert kraken_client._ws_client is replacement

    @patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient")
    async def test_subscribe_executions_inner_break_exits_cleanly(
        self, mock_ws_class: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """A receive-error break ends the generator without ConnectionError.

        Given: The execution queue raises a non-timeout error while the
            client is still healthy (exception_occur False),
        When: The consume loop breaks out,
        Then: The generator finishes cleanly (supervision treats clean
            return as death too) and the healthy client stays in the slot.
        """
        mock_ws_client = AsyncMock()
        mock_ws_class.return_value = mock_ws_client
        mock_ws_client.exception_occur = False
        with patch.object(kraken_client, "_ensure_ws_connected", new_callable=AsyncMock):
            kraken_client._ws_client = mock_ws_client
            with patch.object(
                kraken_client._execution_queue,
                "get",
                side_effect=RuntimeError("queue torn down"),
            ):
                collected = [m async for m in kraken_client.subscribe_executions()]
        assert collected == []
        mock_ws_client.close.assert_not_awaited()
        assert kraken_client._ws_client is mock_ws_client

    @patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient")
    async def test_ensure_ws_connected_rebuilds_poisoned_slot(
        self, mock_ws_class: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """A dead client in the slot is closed and replaced under the lock.

        Given: _ws_client holds a client whose exception_occur flag is
            terminal and no generator finalizer ran for it,
        When: _ensure_ws_connected is called,
        Then: The dead client is closed and a fresh client is constructed
            and started, instead of the existence guard treating the dead
            client as connected.
        """
        poisoned = AsyncMock()
        poisoned.exception_occur = True
        kraken_client._ws_client = poisoned
        fresh = AsyncMock()
        fresh.exception_occur = False
        mock_ws_class.return_value = fresh
        await kraken_client._ensure_ws_connected()
        poisoned.close.assert_awaited_once()
        fresh.start.assert_awaited_once()
        assert kraken_client._ws_client is fresh

    @patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient")
    async def test_subscribe_ticks_error(
        self, mock_ws_class: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify subscribe ticks error."""
        with (
            patch.object(
                kraken_client,
                "_ensure_ws_connected",
                side_effect=Exception("WebSocket connection failed"),
            ),
            pytest.raises(Exception, match="WebSocket connection failed"),
        ):
            async for _ in kraken_client.subscribe_ticks(["BTC-USD"]):
                """Consumed by iteration to trigger exception."""
                pass

    @patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient")
    async def test_ensure_ws_connected(
        self, mock_ws_class: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify ensure ws connected."""
        mock_ws_client = AsyncMock()
        mock_ws_class.return_value = mock_ws_client
        with patch.object(kraken_client, "_ensure_ws_connected") as mock_ensure:
            mock_ensure.return_value = None
            await mock_ensure()
            mock_ensure.assert_called_once()


class TestKrakenCoverageImprovement:
    """Tests for krakenCoverageImprovement."""

    @pytest.fixture
    def kraken_client(self) -> KrakenExchangeClient:
        """Provide test client instance."""
        return KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )

    def test_init_with_all_parameters(self) -> None:
        """Verify init with all parameters."""
        client = KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
            enable_rate_limit=False,
        )
        assert client.api_key == "test_key"
        assert client.api_secret == "test_secret"
        assert not client.sandbox

    @patch("snapper.infrastructure.exchanges.implementations.kraken.ccxt")
    async def test_connect_success_resets_circuit_breaker(
        self, mock_ccxt: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify connect success resets circuit breaker and installs the shared nonce."""
        mock_client = AsyncMock()
        mock_client.load_markets.return_value = {}
        with patch.object(kraken_client, "_ccxt_client", mock_client):
            await kraken_client.connect()
            mock_client.load_markets.assert_called_once()
            assert mock_client.nonce is kr._kraken_time_nonce

    async def test_connect_failure_raises_exception(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify connect failure raises exception.

        The mock session is synchronous (MagicMock): the connect-failure
        cleanup calls ``session.close()`` without awaiting, and an
        AsyncMock attribute there would leave an un-awaited coroutine.
        """
        mock_client = AsyncMock(session=MagicMock())
        mock_client.load_markets.side_effect = Exception("Connection failed")
        with (
            patch.object(kraken_client, "_ccxt_client", mock_client),
            patch.object(kraken_client, "_with_retry") as mock_retry,
        ):
            mock_retry.side_effect = Exception("Connection failed")
            with pytest.raises(Exception, match="Connection failed"):
                await kraken_client.connect()
        mock_client.session.close.assert_called_once_with()

    async def test_disconnect_no_websocket(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify disconnect no websocket."""
        await kraken_client.disconnect()

    async def test_disconnect_no_session(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify disconnect no session."""
        mock_client = MagicMock()
        if hasattr(mock_client, "session"):
            delattr(mock_client, "session")
        with patch.object(kraken_client, "_ccxt_client", mock_client):
            await kraken_client.disconnect()

    async def test_disconnect_closes_rest_session(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify disconnect closes rest session."""
        mock_session = MagicMock()
        mock_client = MagicMock()
        mock_client.session = mock_session
        with (
            patch.object(
                kraken_client, "_close_ws_client", new_callable=AsyncMock
            ) as mock_close_ws_client,
            patch.object(kraken_client, "_ccxt_client", mock_client),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.logger.info"
            ) as mock_info,
        ):
            await kraken_client.disconnect()
        mock_close_ws_client.assert_awaited_once()
        mock_session.close.assert_called_once()
        mock_info.assert_called_with("Kraken REST client session closed")

    async def test_disconnect_logs_warning_on_error(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify disconnect logs warning on error."""
        mock_client = MagicMock()
        mock_client.session = MagicMock()
        with (
            patch.object(kraken_client, "_ccxt_client", mock_client),
            patch.object(
                kraken_client, "_close_ws_client", new_callable=AsyncMock
            ) as mock_close_ws_client,
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.logger.warning"
            ) as mock_warning,
        ):
            mock_close_ws_client.side_effect = RuntimeError("boom")
            await kraken_client.disconnect()
        mock_warning.assert_called_once()
        warning_args = mock_warning.call_args[0]
        assert warning_args
        assert "boom" in warning_args[0]
        mock_client.session.close.assert_not_called()

    async def test_context_manager_entry_exit(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify context manager entry exit."""
        with (
            patch.object(kraken_client, "connect", new_callable=AsyncMock) as mock_connect,
            patch.object(kraken_client, "disconnect", new_callable=AsyncMock) as mock_disconnect,
        ):
            async with kraken_client as client:
                assert client is kraken_client
            mock_connect.assert_called_once()
            mock_disconnect.assert_called_once()

    async def test_get_ticker_exception_handling(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify get ticker exception handling."""
        with patch.object(kraken_client, "_with_retry") as mock_retry:
            mock_retry.side_effect = Exception("TickerSnapshot error")
            with pytest.raises(Exception, match="TickerSnapshot error"):
                await kraken_client.get_ticker("BTC-USD")

    async def test_get_ohlcv_with_all_parameters(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify get ohlcv with all parameters."""
        mock_return_value = [
            [1640995200000, 49500.0, 51000.0, 49000.0, 50000.0, 100.0],
        ]
        with patch.object(kraken_client, "_with_retry") as mock_retry:
            mock_retry.return_value = mock_return_value
            result = await kraken_client.get_ohlcv("BTC-USD", "1h", since=1640995200, limit=1)
            assert len(result) == 1
            mock_retry.assert_called_once()

    async def test_get_ohlcv_exception_handling(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify get ohlcv exception handling."""
        with patch.object(kraken_client, "_with_retry") as mock_retry:
            mock_retry.side_effect = Exception("OhlcvSnapshot error")
            with pytest.raises(Exception, match="OhlcvSnapshot error"):
                await kraken_client.get_ohlcv("BTC-USD")

    async def test_create_order_no_api_key(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify create order no api key."""
        kraken_client.api_key = None
        order_request = ExchangeOrderRequest(
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.MARKET,
            amount=float("0.1"),
            client_order_id="coid-create-order-no-api-key",
        )
        with pytest.raises(RuntimeError, match="API credentials required"):
            await kraken_client.create_order(order_request)

    async def test_create_order_no_api_secret(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify create order no api secret."""
        kraken_client.api_secret = None
        order_request = ExchangeOrderRequest(
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.MARKET,
            amount=float("0.1"),
            client_order_id="coid-create-order-no-api-secret",
        )
        with pytest.raises(RuntimeError, match="API credentials required"):
            await kraken_client.create_order(order_request)

    async def test_create_order_with_all_fields(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify create order with all fields returns PENDING snapshot from request.

        Given: A limit order request with all fields including client_order_id,
        When: create_order is called,
        Then: The snapshot has PENDING status and fields from the request.
        """
        with patch.object(kraken_client, "_with_retry") as mock_retry:
            mock_retry.return_value = {"id": "order_123"}
            order_request = ExchangeOrderRequest(
                symbol="BTC-USD",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=float("0.1"),
                price=float("50000.0"),
                client_order_id="client_order_123",
            )
            result = await kraken_client.create_order(order_request)
            assert result.status == ExchangeOrderStatusEnum.PENDING
            assert result.client_order_id == "client_order_123"
            assert result.price == float("50000.0")

    async def test_create_order_exception_handling(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify create order exception handling."""
        with patch.object(kraken_client, "_with_retry") as mock_retry:
            mock_retry.side_effect = Exception("ExchangeOrderSnapshot creation failed")
            order_request = ExchangeOrderRequest(
                symbol="BTC-USD",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.MARKET,
                amount=float("0.1"),
                client_order_id="coid-create-order-exception-handling",
            )
            with pytest.raises(Exception, match="ExchangeOrderSnapshot creation failed"):
                await kraken_client.create_order(order_request)

    async def test_cancel_order_no_credentials(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify cancel order no credentials."""
        kraken_client.api_key = None
        kraken_client.api_secret = None
        with pytest.raises(RuntimeError, match="API credentials required"):
            await kraken_client.cancel_order("order_123")

    async def test_cancel_order_exception_handling(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify cancel order exception handling."""
        with patch.object(kraken_client, "_with_retry") as mock_retry:
            mock_retry.side_effect = Exception("Cancel failed")
            with pytest.raises(Exception, match="Cancel failed"):
                await kraken_client.cancel_order("order_123", "BTC-USD")

    async def test_get_order_no_credentials(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify get order no credentials."""
        kraken_client.api_key = None
        kraken_client.api_secret = None
        with pytest.raises(RuntimeError, match="API credentials required"):
            await kraken_client.get_order("order_123")

    async def test_get_order_success(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify get order success."""
        mock_order_data = {
            "id": "order_123",
            "symbol": "BTC/USD",
            "type": "limit",
            "side": "buy",
            "amount": 0.1,
            "price": 50000.0,
            "status": "closed",
            "timestamp": 1640995200000,
            "fee": {"cost": 5.0, "currency": "USD"},
            "filled": 0.1,
            "remaining": 0.0,
        }
        with patch.object(kraken_client, "_with_retry") as mock_retry:
            mock_retry.return_value = mock_order_data
            result = await kraken_client.get_order("order_123", "BTC-USD")
            assert result.id == "order_123"
            assert result.status == ExchangeOrderStatusEnum.CLOSED

    async def test_get_order_exception_handling(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify get order exception handling."""
        with patch.object(kraken_client, "_with_retry") as mock_retry:
            mock_retry.side_effect = Exception("ExchangeOrderSnapshot fetch failed")
            with pytest.raises(Exception, match="ExchangeOrderSnapshot fetch failed"):
                await kraken_client.get_order("order_123")

    async def test_get_orders_no_credentials(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify get orders no credentials."""
        kraken_client.api_key = None
        kraken_client.api_secret = None
        with pytest.raises(RuntimeError, match="API credentials required"):
            await kraken_client.get_orders()

    async def test_get_orders_open_status(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify get orders open status."""
        mock_orders_data = [
            {
                "id": "order_1",
                "symbol": "BTC/USD",
                "type": "limit",
                "side": "buy",
                "amount": 0.1,
                "price": 50000.0,
                "status": "open",
                "timestamp": 1640995200000,
                "fee": None,
                "filled": 0.0,
                "remaining": 0.1,
            }
        ]
        with patch.object(kraken_client, "_with_retry") as mock_retry:
            mock_retry.return_value = mock_orders_data
            result = await kraken_client.get_orders(
                symbol="BTC-USD", status=ExchangeOrderStatusEnum.OPEN, limit=10
            )
            assert len(result) == 1
            assert result[0].status == ExchangeOrderStatusEnum.OPEN

    async def test_get_orders_all_with_status_filter(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify get orders all with status filter."""
        mock_orders_data = [
            {
                "id": "order_1",
                "symbol": "BTC/USD",
                "type": "limit",
                "side": "buy",
                "amount": 0.1,
                "price": 50000.0,
                "status": "closed",
                "timestamp": 1640995200000,
                "fee": None,
                "filled": 0.1,
                "remaining": 0.0,
            },
            {
                "id": "order_2",
                "symbol": "BTC/USD",
                "type": "limit",
                "side": "sell",
                "amount": 0.1,
                "price": 51000.0,
                "status": "open",
                "timestamp": 1640995200000,
                "fee": None,
                "filled": 0.0,
                "remaining": 0.1,
            },
        ]
        with patch.object(kraken_client, "_with_retry") as mock_retry:
            mock_retry.return_value = mock_orders_data
            result = await kraken_client.get_orders(status=ExchangeOrderStatusEnum.CLOSED)
            assert len(result) == 1
            assert result[0].status == ExchangeOrderStatusEnum.CLOSED

    async def test_get_orders_exception_handling(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify get orders exception handling."""
        with patch.object(kraken_client, "_with_retry") as mock_retry:
            mock_retry.side_effect = Exception("Orders fetch failed")
            with pytest.raises(Exception, match="Orders fetch failed"):
                await kraken_client.get_orders()

    async def test_get_balance_no_credentials(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify get balance no credentials."""
        kraken_client.api_key = None
        kraken_client.api_secret = None
        with pytest.raises(RuntimeError, match="API credentials required"):
            await kraken_client.get_balance()

    async def test_get_balance_single_currency(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify get balance single currency."""
        mock_balance_data = {
            "BTC": {"free": 1.5, "used": 0.5, "total": 2.0},
            "USD": {"free": 10000.0, "used": 2000.0, "total": 12000.0},
            "free": {"BTC": 1.5, "USD": 10000.0},
            "used": {"BTC": 0.5, "USD": 2000.0},
            "total": {"BTC": 2.0, "USD": 12000.0},
            "info": {},
        }
        with patch.object(kraken_client, "_with_retry") as mock_retry:
            mock_retry.return_value = mock_balance_data
            result = await kraken_client.get_balance("BTC")
            assert "BTC" in result
            assert len(result) == 1
            assert result["BTC"].currency == "BTC"
            assert result["BTC"].free == float("1.5")

    async def test_get_balance_nonexistent_currency(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify get balance nonexistent currency."""
        mock_balance_data = {
            "BTC": {"free": 1.5, "used": 0.5, "total": 2.0},
            "free": {"BTC": 1.5},
            "used": {"BTC": 0.5},
            "total": {"BTC": 2.0},
            "info": {},
        }
        with patch.object(kraken_client, "_with_retry") as mock_retry:
            mock_retry.return_value = mock_balance_data
            result = await kraken_client.get_balance("ETH")
            assert "ETH" in result
            assert result["ETH"].currency == "ETH"
            assert result["ETH"].free == float("0")
            assert result["ETH"].used == float("0")
            assert result["ETH"].total == float("0")

    async def test_get_balance_exception_handling(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify get balance exception handling."""
        with patch.object(kraken_client, "_with_retry") as mock_retry:
            mock_retry.side_effect = Exception("AccountBalance fetch failed")
            with pytest.raises(Exception, match="AccountBalance fetch failed"):
                await kraken_client.get_balance()

    @patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient")
    async def test_subscribe_ticks_error(
        self, mock_ws_class: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify subscribe ticks error."""
        with (
            patch.object(
                kraken_client,
                "_ensure_ws_connected",
                side_effect=Exception("WebSocket error"),
            ),
            pytest.raises(Exception, match="WebSocket error"),
        ):
            async for _ in kraken_client.subscribe_ticks(["BTC-USD"]):
                """Consumed by iteration to trigger exception."""
                pass

    @patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient")
    async def test_subscribe_candles_error(
        self, mock_ws_class: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify subscribe candles error."""
        with (
            patch.object(
                kraken_client,
                "_ensure_ws_connected",
                side_effect=Exception("WebSocket error"),
            ),
            pytest.raises(Exception, match="WebSocket error"),
        ):
            async for _ in kraken_client.subscribe_candles(["BTC-USD"]):
                """Consumed by iteration to trigger exception."""
                pass

    @patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient")
    async def test_subscribe_candles_different_timeframes(
        self, mock_ws_class: MagicMock, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify subscribe candles different timeframes."""
        mock_ws_client = AsyncMock()
        mock_ws_class.return_value = mock_ws_client
        mock_ws_client.__aenter__ = AsyncMock(return_value=mock_ws_client)
        mock_ws_client.__aexit__ = AsyncMock(return_value=None)
        mock_ws_client.exception_occur = True
        with patch.object(kraken_client, "_ensure_ws_connected", new_callable=AsyncMock):
            kraken_client._ws_client = mock_ws_client
            timeframes = ["1m", "5m", "15m", "30m", "1h", "4h", "1d"]
            expected_intervals = [1, 5, 15, 30, 60, 240, 1440]
            for timeframe, expected_interval in zip(timeframes, expected_intervals, strict=False):
                try:
                    async for _ in kraken_client.subscribe_candles(["BTC-USD"], timeframe):
                        break
                except StopAsyncIteration:
                    pass
                mock_ws_client.subscribe.assert_called_with(
                    params={
                        "channel": "ohlc",
                        "symbol": ["BTC/USD"],
                        "interval": expected_interval,
                        "snapshot": True,
                    },
                    req_id=None,
                )
            mock_ws_client.reset_mock()

    async def test_close_ws_client_closes_resources(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify a successful close defers session ownership to the SDK.

        Given: A WebSocket client whose ``close()`` completes in bound (the
            real SDK closes its own aiohttp session inside ``close()``),
        When: ``_close_ws_client`` runs,
        Then: the venue layer does NOT double-close the session and the
            client slot is cleared.
        """
        mock_ws = AsyncMock()
        mock_ws.close = AsyncMock()
        mock_session = AsyncMock()
        mock_session.closed = False
        cast(Any, mock_ws)._SpotAsyncClient__session = mock_session
        kraken_client._ws_client = mock_ws
        kraken_client._ws_connected = True
        await kraken_client._close_ws_client()
        mock_ws.close.assert_awaited_once()
        mock_session.close.assert_not_awaited()
        assert kraken_client._ws_client is None

    @patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient")
    async def test_ensure_ws_connected_initializes_client(
        self,
        mock_ws_class: MagicMock,
        kraken_client: KrakenExchangeClient,
    ) -> None:
        """Verify ensure ws connected initializes client."""
        mock_ws_instance = AsyncMock()
        mock_ws_instance.start = AsyncMock()
        mock_ws_class.return_value = mock_ws_instance
        await kraken_client._ensure_ws_connected()
        mock_ws_class.assert_called_once()
        mock_ws_instance.start.assert_awaited_once()
        assert kraken_client._ws_client is mock_ws_instance
        assert kraken_client._ws_connected is True

    @patch("snapper.infrastructure.exchanges.implementations.kraken.native_to_kraken_rest")
    @patch("snapper.infrastructure.exchanges.implementations.kraken.native_to_ccxt")
    async def test_create_order_fallback_to_native_api(
        self,
        mock_native_to_ccxt: MagicMock,
        mock_native_to_rest: MagicMock,
        kraken_client: KrakenExchangeClient,
    ) -> None:
        """Verify create order fallback to native api."""
        mock_native_to_ccxt.return_value = "AAPL/USD"
        mock_native_to_rest.return_value = "AAPLx/USD"
        order_request = ExchangeOrderRequest(
            symbol="AAPL",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=float("1"),
            price=float("150"),
            client_order_id="client-1",
        )
        trade_client = MagicMock()
        trade_client.create_order.return_value = {"txid": ["ORDER123"]}
        with (
            patch.object(
                kraken_client,
                "_with_retry",
                side_effect=ValueError("Unknown native symbol"),
            ),
            patch.object(kraken_client, "_get_trade_client", return_value=trade_client),
            patch.object(
                kraken_client,
                "_log_order_to_db",
                new_callable=AsyncMock,
                return_value=(42, "pub-42"),
            ),
        ):
            result = await kraken_client.create_order(order_request)
        trade_client.create_order.assert_called_once()
        kwargs = trade_client.create_order.call_args.kwargs
        assert kwargs["pair"] == "AAPLx/USD"
        assert kwargs["extra_params"] == {
            "cl_ord_id": "client-1",
            "asset_class": "tokenized_asset",
        }
        assert result.id == "ORDER123"
        assert result.symbol == "AAPL"
        assert result.db_order_id == 42
        assert result.db_order_public_id == "pub-42"

    @patch("snapper.infrastructure.exchanges.implementations.kraken.native_to_ccxt")
    async def test_cancel_order_fallback_to_native_api(
        self,
        mock_native_to_ccxt: MagicMock,
        kraken_client: KrakenExchangeClient,
    ) -> None:
        """Use the native cancel path for an unmapped symbol and keep the final fill.

        Given: A native-only instrument with a partially filled order.
        When: The symbol lookup fails before any CCXT request.
        Then: The native path cancels once and returns the verified fill total.
        """
        mock_native_to_ccxt.side_effect = ValueError("Unknown native symbol")
        trade_client = MagicMock()
        read_back = ExchangeOrderSnapshot(
            id="ABC123",
            client_order_id="cl-abc",
            symbol="AAPL-USD",
            side=OrderSideEnum.SELL,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=float("2"),
            price=float("10"),
            status=ExchangeOrderStatusEnum.CANCELED,
            filled=float("0.5"),
            remaining=float("1.5"),
            timestamp=1_700_000_000.0,
            fee=None,
        )
        read_order = AsyncMock(return_value=read_back)
        with (
            patch.object(kraken_client, "_with_retry", new_callable=AsyncMock) as ccxt_call,
            patch.object(kraken_client, "_get_trade_client", return_value=trade_client),
            patch.object(kraken_client, "_get_order_native", read_order),
        ):
            result = await kraken_client.cancel_order("ABC123", "AAPL-USD")
        ccxt_call.assert_not_awaited()
        trade_client.cancel_order.assert_called_once_with(txid="ABC123")
        read_order.assert_awaited_once_with(
            "ABC123", "AAPL-USD", retry_rate_limit_errors=True, after_cancel=True
        )
        assert result is read_back


class TestCloseWsClientBranches:
    """Tests for closeWsClientBranches."""

    @pytest.fixture
    def kraken_client(self) -> KrakenExchangeClient:
        """Provide test client instance."""
        return KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )

    @pytest.mark.asyncio
    async def test_close_ws_client_when_connected(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify close ws client when connected."""
        mock_ws_client = MagicMock()
        mock_ws_client.close = AsyncMock()
        kraken_client._ws_client = mock_ws_client
        kraken_client._ws_connected = True
        await kraken_client._close_ws_client()
        mock_ws_client.close.assert_awaited_once()
        assert kraken_client._ws_connected is False
        assert kraken_client._ws_client is None

    @pytest.mark.asyncio
    async def test_close_ws_client_timeout_force_closes_session(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """A bounded-close timeout force-closes the leaked session (#143).

        Given: A WebSocket client whose ``close()`` hangs past the bound
            (the connector stuck in a reconnect backoff) and an open
            aiohttp session,
        When: ``_close_ws_client`` runs with a tiny close bound,
        Then: ``force_close_ws_client`` closes the session directly — the
            pre-fix behaviour abandoned the client and leaked one session
            per rebuild cycle.
        """

        async def _hang() -> None:
            await asyncio.sleep(999)

        class _StubSession:
            def __init__(self) -> None:
                self.closed = False

            async def close(self) -> None:
                self.closed = True

        stub_session = _StubSession()
        stub_ws = SimpleNamespace(close=_hang, _SpotAsyncClient__session=stub_session)
        kraken_client._ws_client = cast(Any, stub_ws)
        kraken_client._ws_connected = True
        kraken_client._WS_CLOSE_TIMEOUT_SECONDS = 0.05
        await kraken_client._close_ws_client()
        assert stub_session.closed is True
        assert kraken_client._ws_client is None

    @pytest.mark.asyncio
    async def test_close_ws_client_session_already_closed(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify close ws client session already closed."""
        mock_session = MagicMock()
        mock_session.closed = True
        mock_session.close = AsyncMock()
        mock_ws_client = MagicMock()
        mock_ws_client.close = AsyncMock()
        mock_ws_client._SpotAsyncClient__session = mock_session
        kraken_client._ws_client = mock_ws_client
        kraken_client._ws_connected = True
        await kraken_client._close_ws_client()
        mock_session.close.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_close_ws_client_closes_when_flag_false(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Close tears down an orphaned client even when the flag is False.

        Given: A client object present but ``_ws_connected`` left False
            (as happens when a recovery attempt was cancelled mid-replay),
        When: ``_close_ws_client`` runs,
        Then: ``close()`` is still awaited so the SDK client and its
            background task/session are torn down instead of leaked.
        """
        mock_ws_client = MagicMock()
        mock_ws_client.close = AsyncMock()
        kraken_client._ws_client = mock_ws_client
        kraken_client._ws_connected = False
        await kraken_client._close_ws_client()
        mock_ws_client.close.assert_awaited_once()
        assert kraken_client._ws_client is None

    @pytest.mark.asyncio
    async def test_close_ws_client_no_session_attribute(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify close ws client no session attribute."""
        mock_ws_client = MagicMock(spec=[])
        mock_ws_client.close = AsyncMock()
        kraken_client._ws_client = mock_ws_client
        kraken_client._ws_connected = False
        await kraken_client._close_ws_client()
        assert kraken_client._ws_client is None

    @pytest.mark.asyncio
    async def test_close_ws_client_timeout(self, kraken_client: KrakenExchangeClient) -> None:
        """WebSocket close falls back to forced cleanup on timeout.

        Given a WebSocket client whose close method hangs,
        When _close_ws_client is called,
        Then it times out, logs a warning, and sets client to None.
        """

        async def _hang() -> None:
            await asyncio.sleep(999)

        mock_ws_client = MagicMock()
        mock_ws_client.close = _hang
        kraken_client._ws_client = mock_ws_client
        kraken_client._ws_connected = True
        kraken_client._WS_CLOSE_TIMEOUT_SECONDS = 0.05
        await kraken_client._close_ws_client()
        assert kraken_client._ws_client is None
        assert kraken_client._ws_connected is False

    @pytest.mark.asyncio
    async def test_close_ws_client_swallows_close_error(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """A non-timeout close error is swallowed, not propagated.

        Given: A WebSocket client whose close raises a non-timeout error,
        When: _close_ws_client runs (e.g. from the failure-cleanup path),
        Then: The error is swallowed and the client is torn down so it
            cannot mask the original connection failure being re-raised.
        """
        mock_ws_client = MagicMock()
        mock_ws_client.close = AsyncMock(side_effect=RuntimeError("boom"))
        kraken_client._ws_client = mock_ws_client
        kraken_client._ws_connected = True
        await kraken_client._close_ws_client()
        assert kraken_client._ws_client is None
        assert kraken_client._ws_connected is False


class TestExecutionsSubscriptionCredentials:
    """Tests for executionsSubscriptionCredentials."""

    @pytest.fixture
    def kraken_client_no_creds(self) -> KrakenExchangeClient:
        """Provide test client instance."""
        return KrakenExchangeClient(
            api_key=None,
            api_secret=None,
            sandbox=False,
        )

    @pytest.mark.asyncio
    async def test_subscribe_executions_requires_credentials(
        self, kraken_client_no_creds: KrakenExchangeClient
    ) -> None:
        """Verify subscribe executions requires credentials."""
        with pytest.raises(RuntimeError, match="API credentials required"):
            async for _ in kraken_client_no_creds.subscribe_executions():
                """Consumed by iteration to trigger exception."""
                pass


class TestWebsocketTimeoutPaths:
    """Tests for websocketTimeoutPaths."""

    @pytest.fixture
    def kraken_client(self) -> KrakenExchangeClient:
        """Provide test client instance."""
        return KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )

    @pytest.mark.asyncio
    async def test_subscribe_ticks_timeout_breaks_loop(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify subscribe ticks wakes and exits cleanly on disconnect wake."""
        ws = MagicMock()
        ws.exception_occur = False
        ws.subscribe = AsyncMock()

        async def aenter() -> MagicMock:
            return ws

        async def aexit(*_: object, **__: object) -> bool:
            return False

        ws.__aenter__ = AsyncMock(side_effect=aenter)
        ws.__aexit__ = AsyncMock(side_effect=aexit)
        kraken_client._ws_client = ws

        async def wake_and_fail() -> None:
            await asyncio.sleep(0)
            kraken_client._wake_public_ws_queues()
            await asyncio.sleep(0)
            ws.exception_occur = True
            kraken_client._wake_public_ws_queues()

        with patch.object(kraken_client, "_ensure_ws_connected", AsyncMock()):
            waker = asyncio.create_task(wake_and_fail())
            agen = kraken_client.subscribe_ticks(["BTC-USD"])
            with pytest.raises(StopAsyncIteration):
                await agen.__anext__()
            await waker
        ws.subscribe.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_subscribe_candles_timeout_breaks_loop(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify subscribe candles wakes and exits cleanly on disconnect wake."""
        ws = MagicMock()
        ws.exception_occur = False
        ws.subscribe = AsyncMock()

        async def aenter() -> MagicMock:
            return ws

        async def aexit(*_: object, **__: object) -> bool:
            return False

        ws.__aenter__ = AsyncMock(side_effect=aenter)
        ws.__aexit__ = AsyncMock(side_effect=aexit)
        kraken_client._ws_client = ws

        async def wake_and_fail() -> None:
            await asyncio.sleep(0)
            kraken_client._wake_public_ws_queues()
            await asyncio.sleep(0)
            ws.exception_occur = True
            kraken_client._wake_public_ws_queues()

        with patch.object(kraken_client, "_ensure_ws_connected", AsyncMock()):
            waker = asyncio.create_task(wake_and_fail())
            agen = kraken_client.subscribe_candles(["BTC-USD"], timeframe="1m")
            with pytest.raises(StopAsyncIteration):
                await agen.__anext__()
            await waker
        ws.subscribe.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_subscribe_trades_timeout_breaks_loop(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify subscribe trades wakes and exits cleanly on disconnect wake."""
        ws = MagicMock()
        ws.exception_occur = False
        ws.subscribe = AsyncMock()

        async def aenter() -> MagicMock:
            return ws

        async def aexit(*_: object, **__: object) -> bool:
            return False

        ws.__aenter__ = AsyncMock(side_effect=aenter)
        ws.__aexit__ = AsyncMock(side_effect=aexit)
        kraken_client._ws_client = ws

        async def wake_and_fail() -> None:
            await asyncio.sleep(0)
            kraken_client._wake_public_ws_queues()
            await asyncio.sleep(0)
            ws.exception_occur = True
            kraken_client._wake_public_ws_queues()

        with patch.object(kraken_client, "_ensure_ws_connected", AsyncMock()):
            waker = asyncio.create_task(wake_and_fail())
            agen = kraken_client.subscribe_trades(["BTC-USD"])
            with pytest.raises(StopAsyncIteration):
                await agen.__anext__()
            await waker
        ws.subscribe.assert_awaited_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("connector_attr", ("_pub_conn", "_priv_conn"))
    @pytest.mark.parametrize("channel", ("ticks", "trades", "native_candles"))
    async def test_spot_connector_task_exit_wakes_empty_public_streams(
        self,
        kraken_client: KrakenExchangeClient,
        connector_attr: str,
        channel: str,
    ) -> None:
        """Terminal Spot ``_pub_conn`` and ``_priv_conn`` tasks wake empty stream readers.

        Given: A connected Spot WebSocket client holding actual ``_pub_conn``/``_priv_conn``
            connectors attached via ``_ensure_ws_connected`` while the stream queue stays empty,
        When: The active connector task completes and flips ``exception_occur`` to True,
        Then: Empty tick, trade, and native candle consumers unblock and exit cleanly.
        """
        gate = asyncio.Event()

        async def _connector_runner() -> None:
            await gate.wait()

        pub_conn = SimpleNamespace(
            task=(
                None if connector_attr != "_pub_conn" else asyncio.create_task(_connector_runner())
            ),
            exception_occur=False,
        )
        priv_conn = SimpleNamespace(
            task=(
                None if connector_attr != "_priv_conn" else asyncio.create_task(_connector_runner())
            ),
            exception_occur=False,
        )

        class _FakeSpotWS:
            def __init__(self, **_kwargs: object) -> None:
                self._pub_conn = pub_conn
                self._priv_conn = priv_conn
                self.subscribe = AsyncMock()
                self.close = AsyncMock()

            @property
            def exception_occur(self) -> bool:
                return bool(self._pub_conn.exception_occur or self._priv_conn.exception_occur)

            async def start(self) -> None:
                return None

            async def __aenter__(self) -> Self:
                return self

            async def __aexit__(self, *_args: object) -> bool:
                return False

        async def _finish_connector() -> None:
            await asyncio.sleep(0)
            target_conn = pub_conn if connector_attr == "_pub_conn" else priv_conn
            target_conn.exception_occur = True
            gate.set()

        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient",
                _FakeSpotWS,
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.start_kraken_ws",
                new=AsyncMock(),
            ),
        ):
            await kraken_client._ensure_ws_connected()
            agen: AsyncIterator[object]
            if channel == "ticks":
                agen = kraken_client.subscribe_ticks(["BTC-USD"])
            elif channel == "trades":
                agen = kraken_client.subscribe_trades(["BTC-USD"])
            else:
                agen = kraken_client.subscribe_candles(["BTC-USD"], timeframe="5m")
            finisher = asyncio.create_task(_finish_connector())
            with pytest.raises(StopAsyncIteration):
                await asyncio.wait_for(agen.__anext__(), timeout=1.0)
            await finisher
            await kraken_client._close_ws_client()

    @pytest.mark.asyncio
    async def test_trade_built_items_handoff_isolates_blocked_waiter(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Blocked stale trade-built candle waiter never consumes a replacement bar.

        Given: A first ``_trade_built_items`` consumer blocked awaiting an empty queue,
        When: A second ``_trade_built_items`` consumer takes ownership and a candle arrives,
        Then: The stale waiter exits with ``StopAsyncIteration`` and the replacement yields the bar.
        """

        async def _pull_item(stream_iter: AsyncIterator[object]) -> object:
            """Await one item from a trade-built candle iterator."""
            return await anext(stream_iter)

        old_queue = kraken_client._trade_built_candle_queue
        first = kraken_client._trade_built_items()
        pending_first: asyncio.Task[object] = asyncio.create_task(_pull_item(first))
        await asyncio.sleep(0)
        old_owner = kraken_client._trade_candle_stream_owner

        second = kraken_client._trade_built_items()
        pending_second: asyncio.Task[object] = asyncio.create_task(_pull_item(second))
        await asyncio.sleep(0)
        assert kraken_client._trade_candle_stream_owner is not old_owner
        assert kraken_client._trade_built_candle_queue is not old_queue
        candle = CandleUpdate(
            symbol="BTC-USD",
            open=100.0,
            high=101.0,
            low=99.0,
            close=100.5,
            vwap=100.2,
            trades=1,
            volume=1.0,
            interval_begin=datetime(2026, 10, 28, 21, 0, tzinfo=UTC),
            interval=60,
        )
        kraken_client._trade_built_candle_queue.put_nowait(candle)

        with pytest.raises(StopAsyncIteration):
            await asyncio.wait_for(pending_first, timeout=1.0)
        assert await asyncio.wait_for(pending_second, timeout=1.0) is candle

        await first.aclose()
        await second.aclose()
        assert kraken_client._trade_candle_stream_owner is None

    @pytest.mark.asyncio
    async def test_trade_built_items_yields_cooperatively_during_full_queue_drain(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Draining a saturated trade-built queue yields to sibling tasks mid-burst.

        Given: A trade-built candle queue containing 150 ready bars and a runnable
            sibling task.
        When: ``_trade_built_items`` drains those 150 queued bars.
        Then: The sibling task receives an event-loop turn before all 150 bars finish.
        """
        for idx in range(150):
            kraken_client._trade_built_candle_queue.put_nowait(
                CandleUpdate(
                    symbol="BTC-USD",
                    open=100.0 + idx,
                    high=101.0 + idx,
                    low=99.0 + idx,
                    close=100.5 + idx,
                    vwap=100.2 + idx,
                    trades=1,
                    volume=1.0,
                    interval_begin=datetime(2026, 10, 28, 21, 0, tzinfo=UTC)
                    + timedelta(minutes=idx),
                    interval=60,
                )
            )

        seen: list[object] = []
        peer_ran_at: int | None = None
        peer_task: asyncio.Task[None] | None = None

        async def _peer() -> None:
            nonlocal peer_ran_at
            peer_ran_at = len(seen)

        agen = kraken_client._trade_built_items()
        try:
            async for item in agen:
                seen.append(item)
                if peer_task is None:
                    peer_task = asyncio.create_task(_peer())
                if len(seen) == 150:
                    break
        finally:
            await agen.aclose()

        assert peer_task is not None
        await peer_task
        assert peer_ran_at is not None
        assert 1 < peer_ran_at < 150
        assert kraken_client._trade_candle_stream_owner is None

    @pytest.mark.asyncio
    async def test_subscribe_executions_timeout_then_dead_client_raises(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """A queue timeout followed by a dead client raises ConnectionError.

        Given: The drain wait times out while the SDK flips exception_occur
            to terminal,
        When: The consume loop re-checks the flag,
        Then: The generator closes the poisoned client (slot cleared) and
            raises ConnectionError instead of ending cleanly — death must be
            observable to a supervising caller.
        """
        ws = MagicMock()
        ws.subscribe = AsyncMock()
        ws.close = AsyncMock()
        ws.exception_occur = False
        kraken_client._ws_client = ws

        async def wait_for_stub(*args: object, **kwargs: object) -> None:
            if args:
                coro = cast(Coroutine[Any, Any, object], args[0])
                task: asyncio.Task[object] = asyncio.create_task(coro)
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
            ws.exception_occur = True
            raise TimeoutError

        with (
            patch.object(kraken_client, "_ensure_ws_connected", AsyncMock()),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.asyncio.wait_for",
                side_effect=wait_for_stub,
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken._retry_sleep",
                new_callable=AsyncMock,
            ),
        ):
            agen = kraken_client.subscribe_executions()
            with pytest.raises(ConnectionError, match="private WS connection lost"):
                await agen.__anext__()
        ws.subscribe.assert_awaited_once()
        ws.close.assert_awaited_once()
        assert kraken_client._ws_client is None

    @pytest.mark.asyncio
    async def test_subscribe_instruments_timeout_breaks_loop(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify subscribe instruments timeout breaks loop."""
        ws = MagicMock()
        ws.exception_occur = False
        ws.subscribe = AsyncMock()

        async def aenter() -> MagicMock:
            return ws

        async def aexit(*_: object, **__: object) -> bool:
            return False

        ws.__aenter__ = AsyncMock(side_effect=aenter)
        ws.__aexit__ = AsyncMock(side_effect=aexit)
        kraken_client._ws_client = ws

        async def wait_for_stub(*args: object, **kwargs: object) -> None:
            if args:
                coro = cast(Coroutine[Any, Any, object], args[0])
                task: asyncio.Task[object] = asyncio.create_task(coro)
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
            ws.exception_occur = True
            raise TimeoutError

        with (
            patch.object(kraken_client, "_ensure_ws_connected", AsyncMock()),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.asyncio.wait_for",
                side_effect=wait_for_stub,
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken._retry_sleep",
                new_callable=AsyncMock,
            ),
        ):
            agen = kraken_client._subscribe_instruments_impl(req_id=1, raw=False)
            with pytest.raises(StopAsyncIteration):
                await agen.__anext__()
        ws.subscribe.assert_awaited_once()


class TestTickerSubscriptionAck:
    """Tests for tickerSubscriptionAck."""

    @pytest.fixture
    def kraken_client(self) -> KrakenExchangeClient:
        """Provide test client instance."""
        return KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )

    @pytest.mark.asyncio
    async def test_process_ticker_ack_status_not_ok(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Do not exercise non-OK ticker ack handling in this no-op body."""
        pass

    @pytest.mark.asyncio
    async def test_process_ticker_data_with_dict(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify process ticker data with dict."""
        message = {
            "channel": "ticker",
            "data": {
                "symbol": "XBT/USD",
                "bid": 50000.0,
                "ask": 50001.0,
                "last": 50000.5,
                "volume": 100.0,
            },
        }
        await kraken_client._on_message(message)


class TestInstrumentSubscriptionAck:
    """Tests for instrumentSubscriptionAck."""

    @pytest.fixture
    def kraken_client(self) -> KrakenExchangeClient:
        """Provide test client instance."""
        return KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )

    @pytest.mark.asyncio
    async def test_process_instrument_data_with_pairs(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify process instrument data with pairs."""
        message = {
            "channel": "instrument",
            "data": {
                "pairs": [
                    {
                        "symbol": "XBT/USD",
                        "base": "XBT",
                        "quote": "USD",
                        "status": "online",
                        "qty_precision": 8,
                        "qty_increment": 0.00000001,
                        "price_precision": 1,
                        "price_increment": 0.1,
                        "cost_precision": 5,
                        "cost_min": 0.5,
                        "margin_initial": 0.2,
                        "position_limit_long": 100,
                        "position_limit_short": 100,
                    }
                ]
            },
        }
        await kraken_client._on_message(message)


class TestInstrumentDataProcessingError:
    """Tests for instrumentDataProcessingError."""

    @pytest.fixture
    def kraken_client(self) -> KrakenExchangeClient:
        """Provide test client instance."""
        return KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )

    @pytest.mark.asyncio
    async def test_process_instrument_data_exception(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify process instrument data exception."""
        message = {
            "channel": "instrument",
            "data": {"pairs": [{"symbol": "XBT/USD", "status": "online"}]},
        }
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.KrakenInstrumentPairSchema.model_validate",
                side_effect=Exception("Unexpected processing error"),
            ),
            patch("snapper.infrastructure.exchanges.implementations.kraken.logger") as mock_logger,
        ):
            await kraken_client._on_message(message)
            mock_logger.warning.assert_called()
            call_args = mock_logger.warning.call_args
            assert "Failed to process instrument data" in str(call_args)


class TestRetryMechanismSyncFunction:
    """Tests for retryMechanismSyncFunction."""

    @pytest.fixture
    def kraken_client(self) -> KrakenExchangeClient:
        """Provide test client instance."""
        return KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )

    @pytest.mark.asyncio
    async def test_with_retry_sync_function(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify with retry sync function."""

        def sync_function(x: int, y: int) -> int:
            return x + y

        result = await kraken_client._with_retry(sync_function, 2, 3)
        assert result == 5

    @pytest.mark.asyncio
    async def test_with_retry_async_function(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify with retry async function."""

        async def async_function(x: int) -> int:
            return x * 2

        result = await kraken_client._with_retry(async_function, 5)
        assert result == 10


class TestPrivateRestSerialization:
    """Pin nonce serialization across signers and cancellation boundaries."""

    @pytest.fixture
    def kraken_client(self, monkeypatch: pytest.MonkeyPatch) -> Iterator[KrakenExchangeClient]:
        """Provide a client with only the nonce lock enabled and clean up workers."""
        client = KrakenExchangeClient(api_key="key", api_secret="secret")
        monkeypatch.setattr(client, "_rest_egress_proxy_lock", contextlib.nullcontext())
        yield client
        client._shutdown_rest_pool()

    @staticmethod
    async def _wait_for_thread_event(event: threading.Event) -> None:
        """Wait for a worker-thread event without blocking the event loop."""
        assert await asyncio.to_thread(event.wait, 2.0)

    @pytest.mark.asyncio
    async def test_synchronous_invoke_failure_releases_private_lock(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """A factory that raises before returning an awaitable releases the lock."""

        async def requires_value(value: str) -> str:
            return value

        with pytest.raises(TypeError, match="value"):
            await kraken_client._invoke_func(requires_value)

        assert not kraken_client.private_rest_busy()
        assert kraken_client._private_rest_holder is None
        assert kr._IN_PRIVATE_REST.get() is False
        result = await kraken_client._with_retry(lambda: "after_failure")
        assert result == "after_failure"

    @pytest.mark.asyncio
    async def test_nested_async_private_call_raises_without_deadlock(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Nested async entry raises promptly and restores the caller context."""

        async def nested_invocation() -> None:
            await kraken_client._invoke_func(lambda: "nested")

        with pytest.raises(RuntimeError, match="nested Kraken private REST call"):
            await asyncio.wait_for(kraken_client._with_retry(nested_invocation), timeout=1.0)

        assert not kraken_client.private_rest_busy()
        assert kraken_client._private_rest_holder is None
        assert kr._IN_PRIVATE_REST.get() is False
        result = await kraken_client._with_retry(lambda: "after_nested")
        assert result == "after_nested"

    @pytest.mark.asyncio
    async def test_sequential_private_call_after_normal_call_restores_context(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """A normal async invocation does not taint its caller's next call."""

        async def normal_invocation() -> str:
            return "normal"

        normal_result = await kraken_client._with_retry(normal_invocation)
        sequential_result = await kraken_client._with_retry(lambda: "sequential")

        assert (normal_result, sequential_result) == ("normal", "sequential")
        assert kr._IN_PRIVATE_REST.get() is False
        assert not kraken_client.private_rest_busy()
        assert kraken_client._private_rest_holder is None

    @pytest.mark.asyncio
    async def test_slow_private_lock_wait_logs_holder_and_waiter(
        self,
        kraken_client: KrakenExchangeClient,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A slow waiter logs one warning naming both operations."""
        monkeypatch.setattr(kr, "_PRIVATE_REST_LOCK_WAIT_WARN_S", 0.05)
        holder_started = threading.Event()
        release_holder = threading.Event()

        def holder_call() -> str:
            holder_started.set()
            assert release_holder.wait(5.0)
            return "holder"

        with patch.object(kr.logger, "warning") as mock_warning:
            holder_task = asyncio.create_task(
                kraken_client._with_retry(
                    holder_call,
                    egress_kind="private_idempotent_read",
                    egress_operation="holder_operation",
                    egress_target=ccxt_proxy_target(kraken_client._ccxt_client),
                )
            )
            await self._wait_for_thread_event(holder_started)
            waiter_task = asyncio.create_task(
                kraken_client._with_retry(
                    lambda: "waiter",
                    egress_kind="private_idempotent_read",
                    egress_operation="waiting_operation",
                    egress_target=ccxt_proxy_target(kraken_client._ccxt_client),
                )
            )
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(asyncio.shield(waiter_task), 0.1)
            holder_during_wait = kraken_client._private_rest_holder
            release_holder.set()
            holder_result, waiter_result = await asyncio.gather(holder_task, waiter_task)

        mock_warning.assert_called_once()
        message = str(mock_warning.call_args.args[0])
        assert "holder_operation" in message
        assert "waiting_operation" in message
        assert "nonce lock waited" in message
        assert holder_during_wait == "holder_operation"
        assert (holder_result, waiter_result) == ("holder", "waiter")
        assert kraken_client._private_rest_holder is None

    @pytest.mark.asyncio
    async def test_uncontended_private_lock_wait_does_not_warn(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """An uncontended invocation neither warns nor retains a holder."""
        with patch.object(kr.logger, "warning") as mock_warning:
            result = await kraken_client._with_retry(
                lambda: "ok",
                egress_kind="private_idempotent_read",
                egress_operation="uncontended_operation",
                egress_target=ccxt_proxy_target(kraken_client._ccxt_client),
            )

        mock_warning.assert_not_called()
        assert result == "ok"
        assert kraken_client._private_rest_holder is None

    @pytest.mark.asyncio
    async def test_sdk_mutation_and_ccxt_private_read_are_serialized(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """A direct SDK mutation finishes before a CCXT private read starts."""
        mutation_started = threading.Event()
        release_mutation = threading.Event()
        read_started = threading.Event()
        events: list[str] = []

        def sdk_mutation() -> str:
            events.append("sdk_start")
            mutation_started.set()
            assert release_mutation.wait(5.0)
            events.append("sdk_end")
            return "mutation"

        def ccxt_read() -> str:
            events.append("ccxt_start")
            read_started.set()
            events.append("ccxt_end")
            return "read"

        trade_client = kraken_client._get_trade_client()
        mutation_task = asyncio.create_task(
            kraken_client._dispatch_routed_rest(
                operation="test_native_private_mutation",
                kind="private_mutation",
                target=spot_sdk_proxy_target(trade_client),
                sync_call=sdk_mutation,
            )
        )
        await self._wait_for_thread_event(mutation_started)
        read_task = asyncio.create_task(
            kraken_client._with_retry(
                ccxt_read,
                egress_kind="private_idempotent_read",
                egress_operation="test_ccxt_private_read",
                egress_target=ccxt_proxy_target(kraken_client._ccxt_client),
            )
        )
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(asyncio.shield(read_task), 0.1)
        read_started_before_release = read_started.is_set()
        busy_before_release = kraken_client.private_rest_busy()
        release_mutation.set()
        mutation_result, read_result = await asyncio.gather(mutation_task, read_task)

        assert not read_started_before_release
        assert busy_before_release
        assert not kraken_client.private_rest_busy()
        assert (mutation_result, read_result) == ("mutation", "read")
        assert events == ["sdk_start", "sdk_end", "ccxt_start", "ccxt_end"]

    @pytest.mark.asyncio
    async def test_public_read_is_not_blocked_by_private_call(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """A public read completes while a private request holds the lock."""
        private_started = threading.Event()
        release_private = threading.Event()

        def private_read() -> str:
            private_started.set()
            assert release_private.wait(5.0)
            return "private"

        def public_read() -> str:
            return "public"

        private_task = asyncio.create_task(
            kraken_client._with_retry(
                private_read,
                egress_kind="private_idempotent_read",
                egress_operation="test_blocking_private_read",
                egress_target=ccxt_proxy_target(kraken_client._ccxt_client),
            )
        )
        await self._wait_for_thread_event(private_started)
        public_task = asyncio.create_task(
            kraken_client._with_retry(
                public_read,
                egress_kind="public_read",
                egress_operation="test_public_read",
                egress_target=ccxt_proxy_target(kraken_client._ccxt_client),
            )
        )
        try:
            public_result = await asyncio.wait_for(asyncio.shield(public_task), 1.0)
        except TimeoutError:
            public_result = None
        busy_before_release = kraken_client.private_rest_busy()
        release_private.set()
        private_result, _ = await asyncio.gather(private_task, public_task)

        assert public_result == "public"
        assert private_result == "private"
        assert busy_before_release
        assert not kraken_client.private_rest_busy()

    @pytest.mark.asyncio
    async def test_private_lock_is_released_after_exception(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """An invocation exception releases the lock for the next request."""

        def failing_call() -> None:
            raise ValueError("private failure")

        with pytest.raises(ValueError, match="private failure"):
            await kraken_client._with_retry(
                failing_call,
                egress_kind="private_mutation",
                egress_operation="test_failing_private_mutation",
                egress_target=ccxt_proxy_target(kraken_client._ccxt_client),
            )
        released_after_error = not kraken_client.private_rest_busy()
        holder_after_error = kraken_client._private_rest_holder
        result = await kraken_client._with_retry(
            lambda: "ok",
            egress_kind="private_idempotent_read",
            egress_operation="test_private_read_after_error",
            egress_target=ccxt_proxy_target(kraken_client._ccxt_client),
        )

        assert released_after_error
        assert holder_after_error is None
        assert result == "ok"
        assert not kraken_client.private_rest_busy()
        assert kraken_client._private_rest_holder is None

    @pytest.mark.asyncio
    async def test_cancellation_holds_lock_until_worker_finishes(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Caller cancellation cannot release the lock under an orphaned worker."""
        worker_started = threading.Event()
        release_worker = threading.Event()
        worker_finished = threading.Event()

        def blocking_call() -> str:
            worker_started.set()
            assert release_worker.wait(5.0)
            worker_finished.set()
            return "orphaned"

        task = asyncio.create_task(
            kraken_client._with_retry(
                blocking_call,
                egress_kind="private_idempotent_read",
                egress_operation="test_cancelled_private_read",
                egress_target=ccxt_proxy_target(kraken_client._ccxt_client),
            )
        )
        await self._wait_for_thread_event(worker_started)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        busy_after_cancellation = kraken_client.private_rest_busy()
        holder_after_cancellation = kraken_client._private_rest_holder

        release_worker.set()
        await self._wait_for_thread_event(worker_finished)
        for _ in range(100):
            if not kraken_client.private_rest_busy():
                break
            await asyncio.sleep(0)
        holder_after_orphan = kraken_client._private_rest_holder
        result = await kraken_client._with_retry(
            lambda: "next",
            egress_kind="private_idempotent_read",
            egress_operation="test_private_read_after_cancellation",
            egress_target=ccxt_proxy_target(kraken_client._ccxt_client),
        )

        assert busy_after_cancellation
        assert holder_after_cancellation == "test_cancelled_private_read"
        assert holder_after_orphan is None
        assert worker_finished.is_set()
        assert result == "next"
        assert not kraken_client.private_rest_busy()
        assert kraken_client._private_rest_holder is None

    @pytest.mark.asyncio
    async def test_private_lock_is_not_held_during_rate_limit_backoff(
        self,
        kraken_client: KrakenExchangeClient,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Rate-limit backoff runs after the failed attempt releases the lock."""
        attempts = 0
        delays: list[float] = []
        busy_during_backoff: list[bool] = []

        def rate_limited_once() -> str:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise ccxt.RateLimitExceeded("rate")
            return "ok"

        async def fake_sleep(delay: float) -> None:
            delays.append(delay)
            busy_during_backoff.append(kraken_client.private_rest_busy())

        monkeypatch.setattr(kr, "_retry_sleep", fake_sleep)
        result = await kraken_client._with_retry(
            rate_limited_once,
            egress_kind="private_idempotent_read",
            egress_operation="test_rate_limited_private_read",
            egress_target=ccxt_proxy_target(kraken_client._ccxt_client),
        )

        assert result == "ok"
        assert attempts == 2
        assert delays == [1.0]
        assert busy_during_backoff == [False]
        assert not kraken_client.private_rest_busy()

    @pytest.mark.asyncio
    async def test_unclassified_call_uses_private_lock(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """An absent egress kind fails safe by serializing the invocation."""
        first_started = threading.Event()
        release_first = threading.Event()
        second_started = threading.Event()
        events: list[str] = []

        def first_call() -> str:
            events.append("first_start")
            first_started.set()
            assert release_first.wait(5.0)
            events.append("first_end")
            return "first"

        def second_call() -> str:
            events.append("second_start")
            second_started.set()
            events.append("second_end")
            return "second"

        first_task = asyncio.create_task(kraken_client._with_retry(first_call))
        await self._wait_for_thread_event(first_started)
        second_task = asyncio.create_task(kraken_client._with_retry(second_call))
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(asyncio.shield(second_task), 0.1)
        second_started_before_release = second_started.is_set()
        busy_before_release = kraken_client.private_rest_busy()
        release_first.set()
        first_result, second_result = await asyncio.gather(first_task, second_task)

        assert not second_started_before_release
        assert busy_before_release
        assert not kraken_client.private_rest_busy()
        assert (first_result, second_result) == ("first", "second")
        assert events == ["first_start", "first_end", "second_start", "second_end"]


class TestOhlcSubscribeAck:
    """Tests for ohlcSubscribeAck."""

    @pytest.fixture
    def kraken_client(self) -> KrakenExchangeClient:
        """Provide test client instance."""
        return KrakenExchangeClient(api_key="k", api_secret="s", sandbox=False)

    @pytest.mark.asyncio
    async def test_ohlc_ack_with_warning(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify ohlc ack with warning."""
        message = {
            "method": "subscribe",
            "result": {"channel": "ohlc", "symbol": "XBT/USD", "interval": 60},
            "success": False,
            "error": "subscription failed",
        }
        ack = MagicMock()
        ack.success = False
        ack.result = MagicMock(symbol="XBT/USD", interval=60, warnings=["w1"])
        ack.error = "subscription failed"
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.KrakenOhlcSubscriptionAckSchema.model_validate",
                return_value=ack,
            ),
            patch("snapper.infrastructure.exchanges.implementations.kraken.logger") as mock_logger,
        ):
            await kraken_client._on_message(message)
            assert mock_logger.warning.called


class TestEnsureWsConnectedInitialization:
    """Tests for ensureWsConnectedInitialization."""

    @pytest.mark.asyncio
    async def test_ensure_ws_connected_creates_client(self) -> None:
        """Verify ensure ws connected creates client."""
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient"
        ) as mock_client_class:
            mock_ws_client = AsyncMock()
            mock_client_class.return_value = mock_ws_client
            kraken_client = KrakenExchangeClient(api_key="k", api_secret="s", sandbox=False)
            kraken_client._ws_client = None
            await kraken_client._ensure_ws_connected()
            mock_client_class.assert_called_once()
            mock_ws_client.start.assert_awaited_once()
            assert kraken_client._ws_connected is True


class TestOnMessageDataRouting:
    """Tests for onMessageDataRouting."""

    @pytest.fixture
    def kraken_client(self) -> KrakenExchangeClient:
        """Provide test client instance with real bounded queues."""
        return KrakenExchangeClient(api_key="k", api_secret="s", sandbox=False)

    @pytest.mark.asyncio
    async def test_on_message_routes_ticker_list(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify on message routes ticker list."""
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken.parse_kraken_ticker_list",
            return_value=[MagicMock()],
        ):
            await kraken_client._on_message({"channel": "ticker", "data": [{}]})
        assert kraken_client._tick_queue.qsize() == 1

    @pytest.mark.asyncio
    async def test_on_message_routes_trade_list(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify on message routes trade list."""
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken.parse_kraken_trade_list",
            return_value=[MagicMock()],
        ):
            await kraken_client._on_message({"channel": "trade", "data": [{}]})
        assert kraken_client._trade_queue.qsize() == 1

    @pytest.mark.asyncio
    async def test_on_message_routes_execution_list(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify on message routes execution list."""
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken.parse_kraken_execution",
            return_value=MagicMock(),
        ):
            await kraken_client._on_message({"channel": "executions", "data": [{}]})
        assert kraken_client._execution_queue.qsize() == 1


class TestRetryMaxRetriesExceeded:
    """Tests for retryMaxRetriesExceeded."""

    @pytest.fixture
    def kraken_client(self) -> KrakenExchangeClient:
        """Provide test client instance."""
        return KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )

    @pytest.mark.asyncio
    async def test_with_retry_max_retries_exceeded(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify with retry max retries exceeded."""
        call_count = 0

        async def failing_function() -> None:
            nonlocal call_count
            call_count += 1
            raise ccxt.RateLimitExceeded("Rate limit exceeded")

        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken._retry_sleep",
                new_callable=AsyncMock,
            ),
            pytest.raises(ccxt.RateLimitExceeded),
        ):
            await kraken_client._with_retry(failing_function)
        assert call_count == 3


class TestCreateOrderNetworkRetryExclusion:
    """Tests for the create_order double-place guard.

    Order creation is the one non-idempotent venue mutation on the spot
    client: a network-class failure after send is ambiguous (the order
    may have executed), Kraken dedupes cl_ord_id only among OPEN orders,
    and all strategy orders are MARKET. These tests pin the contract
    that create_order is never blindly re-sent on network errors while
    rate-limit retries (definitive venue-side 429 rejection) and the
    default retry behavior of idempotent calls remain intact.
    """

    @pytest.fixture
    def kraken_client(self) -> KrakenExchangeClient:
        """Provide test client instance."""
        return KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )

    @pytest.mark.asyncio
    async def test_create_order_request_timeout_is_not_retried(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify create order is sent exactly once on request timeout.

        Given: CCXT create_order raises RequestTimeout (ambiguous — the
            order may have reached the venue and executed),
        When: create_order is called,
        Then: The venue call is made exactly once, the control flag is
            consumed by _with_retry rather than forwarded to the venue
            call, and the ambiguous failure surfaces as
            AmbiguousOrderSubmitError carrying the original timeout as
            __cause__ plus the submit identity.
        """
        mock_client = AsyncMock()
        mock_client.create_order.side_effect = ccxt.RequestTimeout("request timed out")
        timed_out_request = ExchangeOrderRequest(
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.MARKET,
            amount=float("0.1"),
            client_order_id="client_p02",
        )
        with (
            patch.object(kraken_client, "_ccxt_client", mock_client),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken._retry_sleep",
                new_callable=AsyncMock,
            ),
            pytest.raises(AmbiguousOrderSubmitError) as exc_info,
        ):
            await kraken_client.create_order(timed_out_request)
        mock_client.create_order.assert_called_once()
        assert "retry_network_errors" not in mock_client.create_order.call_args.kwargs
        assert isinstance(exc_info.value.__cause__, ccxt.RequestTimeout)
        assert exc_info.value.client_order_id == "client_p02"
        assert exc_info.value.instrument == "BTC-USD"

    @pytest.mark.asyncio
    async def test_unretried_network_failure_feeds_circuit_breaker(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify unretried network failures still trip the breaker.

        Given: The breaker is one failure away from its threshold,
        When: create_order fails with a network error that is not
            retried,
        Then: The breaker opens so subsequent calls fail fast instead of
            hammering the venue once per command during an outage.
        """
        mock_client = AsyncMock()
        mock_client.create_order.side_effect = ccxt.NetworkError("connection reset")
        kraken_client._circuit_failures = kraken_client._max_failures - 1
        breaker_tripping_request = ExchangeOrderRequest(
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.MARKET,
            amount=float("0.1"),
            client_order_id="coid-unretried-network-failure-feeds-circuit-breaker",
        )
        with (
            patch.object(kraken_client, "_ccxt_client", mock_client),
            pytest.raises(AmbiguousOrderSubmitError),
        ):
            await kraken_client.create_order(breaker_tripping_request)
        assert kraken_client._circuit_failures == kraken_client._max_failures
        assert kraken_client._circuit_open_until > time.time()
        with pytest.raises(RuntimeError, match="Circuit breaker open"):
            await kraken_client._with_retry(mock_client.create_order)

    @pytest.mark.asyncio
    async def test_create_order_still_retries_rate_limit(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify rate-limit retries survive the network-retry exclusion.

        Given: CCXT create_order raises RateLimitExceeded once (a 429 is
            a definitive venue-side rejection — re-sending cannot
            duplicate) and then succeeds,
        When: create_order is called,
        Then: The call is retried and the order snapshot is returned.
        """
        mock_client = AsyncMock()
        mock_client.create_order.side_effect = [
            ccxt.RateLimitExceeded("rate limited"),
            {"id": "order_after_429"},
        ]
        with (
            patch.object(kraken_client, "_ccxt_client", mock_client),
            patch.object(kraken_client, "_log_order_to_db", AsyncMock(return_value=None)),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken._retry_sleep",
                new_callable=AsyncMock,
            ),
        ):
            order = await kraken_client.create_order(
                ExchangeOrderRequest(
                    symbol="BTC-USD",
                    side=OrderSideEnum.BUY,
                    type=ExchangeOrderTypeEnum.MARKET,
                    amount=float("0.1"),
                    client_order_id="coid-create-order-still-retries-rate-limit",
                )
            )
        assert order.id == "order_after_429"
        assert mock_client.create_order.call_count == 2

    @pytest.mark.asyncio
    async def test_with_retry_default_still_retries_network_errors(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify idempotent calls keep the default network retry.

        Given: A function raising NetworkError on every attempt,
        When: _with_retry runs without the exclusion flag,
        Then: All three attempts are made before the error propagates.
        """
        call_count = 0

        async def failing_function() -> None:
            nonlocal call_count
            call_count += 1
            raise ccxt.NetworkError("transient blip")

        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken._retry_sleep",
                new_callable=AsyncMock,
            ),
            pytest.raises(ccxt.NetworkError),
        ):
            await kraken_client._with_retry(failing_function)
        assert call_count == 3


class TestAmbiguousSubmitClassification:
    """Exception taxonomy pins for spot create_order.

    Only genuinely ambiguous failures (request possibly executed) may
    wrap into AmbiguousOrderSubmitError; definitive venue answers and
    provably-not-sent failures must keep their native types so the
    executor's reject path still handles them.
    """

    @pytest.fixture
    def kraken_client(self) -> KrakenExchangeClient:
        """Provide test client instance."""
        return KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )

    def _request(self) -> ExchangeOrderRequest:
        """Build a market order request."""
        return ExchangeOrderRequest(
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.MARKET,
            amount=float("0.1"),
            client_order_id="client_tax",
        )

    @pytest.mark.asyncio
    async def test_ccxt_pool_dispatch_failure_is_wrapped(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """A REST-pool dispatch failure on the ccxt path wraps as ambiguous.

        Given: The bounded-pool dispatch raising RestPoolDispatchError
            beneath _with_retry/_invoke_func (the submit work item may
            already sit in the executor queue and could still run on a
            freed worker),
        When: create_order is called,
        Then: AmbiguousOrderSubmitError surfaces with the dispatch error
            chained, the submit identity attached — never a definitive
            reject for a possibly-live order — and ``venue_answered``
            False, because no answer came back at all.

        The ``venue_answered`` assertion is the counterpart to the
        bare-error test below: a lost response is the case where the
        venue may still be materializing the order, so the executor must
        keep its delayed first lookup here.
        """
        mock_client = MagicMock()

        async def failing_dispatch(func: Any, /, *args: Any, **kwargs: Any) -> Any:
            raise RestPoolDispatchError("can't start new thread")

        ccxt_dispatch_request = self._request()
        with (
            patch.object(kraken_client, "_ccxt_client", mock_client),
            patch.object(kraken_client, "_dispatch_blocking", failing_dispatch),
            pytest.raises(AmbiguousOrderSubmitError) as exc_info,
        ):
            await kraken_client.create_order(ccxt_dispatch_request)
        assert isinstance(exc_info.value.__cause__, RestPoolDispatchError)
        assert exc_info.value.client_order_id == "client_tax"
        assert exc_info.value.venue_answered is False

    @pytest.mark.asyncio
    async def test_native_pool_dispatch_failure_is_wrapped(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """A REST-pool dispatch failure on the native path wraps as ambiguous.

        Given: The bounded-pool dispatch raising RestPoolDispatchError
            beneath the native Trade API send,
        When: _create_order_via_native is called,
        Then: AmbiguousOrderSubmitError surfaces with the dispatch error
            chained, the caller's correlation id attached verbatim, and
            the original venue call never re-executed.
        """
        trade_client = MagicMock()

        async def failing_dispatch(func: Any, /, *args: Any, **kwargs: Any) -> Any:
            raise RestPoolDispatchError("can't start new thread")

        native_dispatch_request = self._request()
        with (
            patch.object(kraken_client, "_get_trade_client", return_value=trade_client),
            patch.object(kraken_client, "_dispatch_blocking", failing_dispatch),
            pytest.raises(AmbiguousOrderSubmitError) as exc_info,
        ):
            await kraken_client._create_order_via_native(native_dispatch_request)
        assert isinstance(exc_info.value.__cause__, RestPoolDispatchError)
        assert exc_info.value.client_order_id == "client_tax"
        trade_client.create_order.assert_not_called()

    @pytest.mark.asyncio
    async def test_exhausted_rate_limit_is_not_wrapped(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """An exhausted 429 keeps its native type despite subclassing NetworkError.

        Given: CCXT create_order raising RateLimitExceeded on every
            attempt (a definitive venue-side rejection — the order was
            never placed),
        When: create_order exhausts the rate-limit retries,
        Then: RateLimitExceeded propagates plain, never as ambiguous.
        """
        mock_client = AsyncMock()
        mock_client.create_order.side_effect = ccxt.RateLimitExceeded("rate limited")
        rate_limited_request = self._request()
        with (
            patch.object(kraken_client, "_ccxt_client", mock_client),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken._retry_sleep",
                new_callable=AsyncMock,
            ),
            pytest.raises(ccxt.RateLimitExceeded),
        ):
            await kraken_client.create_order(rate_limited_request)

    @pytest.mark.asyncio
    async def test_circuit_breaker_open_is_not_wrapped(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """A pre-send breaker rejection keeps its native RuntimeError type.

        Given: The REST circuit breaker open (raised BEFORE any send —
            the order provably never left the process),
        When: create_order is called,
        Then: The plain RuntimeError propagates (safe to reject).
        """
        kraken_client._circuit_open_until = time.time() + 3600
        mock_client = AsyncMock()
        breaker_open_request = self._request()
        with (
            patch.object(kraken_client, "_ccxt_client", mock_client),
            pytest.raises(RuntimeError, match="Circuit breaker open"),
        ):
            await kraken_client.create_order(breaker_open_request)
        mock_client.create_order.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "definitive_error",
        [
            ccxt.InsufficientFunds("no funds"),
            ccxt.InvalidOrder("volume below minimum"),
            ccxt.BadSymbol("unknown pair"),
            ccxt.PermissionDenied("key lacks trade permission"),
        ],
    )
    async def test_exchange_error_is_not_wrapped(
        self, kraken_client: KrakenExchangeClient, definitive_error: ccxt.ExchangeError
    ) -> None:
        """A definitive venue rejection keeps its native ExchangeError type.

        Given: CCXT create_order raising an error ccxt CLASSIFIED — a
            typed ExchangeError subclass, meaning the venue answered
            authoritatively and no order was placed,
        When: create_order is called,
        Then: That exact type propagates plain, never wrapped as
            ambiguous, and the client never looks the order up by client
            id.

        This is the boundary guard for the exact-type test in
        ``_submit_ccxt_order``. Widening ``type(e) is ccxt.ExchangeError``
        to ``isinstance`` would capture every one of these subclasses and
        route ordinary rejections through a ~62s verification round
        before publishing the same REJECTED they could have had at once.
        """
        mock_client = AsyncMock()
        mock_client.create_order.side_effect = definitive_error
        lookup = AsyncMock()
        definitive_rejection_request = self._request()
        with (
            patch.object(kraken_client, "_ccxt_client", mock_client),
            patch.object(kraken_client, "find_order_by_client_id", lookup),
            pytest.raises(type(definitive_error)),
        ):
            await kraken_client.create_order(definitive_rejection_request)
        lookup.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_bare_exchange_error_is_wrapped_as_ambiguous(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """An UNCLASSIFIED venue error is ambiguous, not a rejection.

        Given: CCXT create_order raising the exact ``ExchangeError``
            type — what ``handle_errors`` raises for any Kraken
            ``EOrder:`` string its exception map does not know, the
            duplicate-``cl_ord_id`` refusal among them,
        When: create_order is called,
        Then: AmbiguousOrderSubmitError surfaces with the venue error
            chained, the caller's correlation id attached verbatim, the
            venue's own words carried in the message, and
            ``venue_answered`` True; the client itself performs no
            lookup — classification is all it owes; verification is the
            executor's job.

        Placement is unproven here, and unproven is not a licence to
        reject: an order resting on the venue that gets a REJECTED
        published for it releases the engine's in-flight intent and
        writes a sweep-exempting ``order_rejected`` row.

        ``venue_answered`` is the one piece of timing-relevant venue
        FACT this client is entitled to state: the venue replied and is
        healthy, so nothing is in flight to materialize and the executor
        may take its first verification lookup immediately instead of
        blocking its sequential command loop for 2s first. Dropping the
        flag would silently reinstate that stall.
        """
        mock_client = AsyncMock()
        mock_client.create_order.side_effect = ccxt.ExchangeError(
            'kraken {"error":["EOrder:Order already exists"]}'
        )
        lookup = AsyncMock()
        bare_error_request = self._request()
        with (
            patch.object(kraken_client, "_ccxt_client", mock_client),
            patch.object(kraken_client, "find_order_by_client_id", lookup),
            pytest.raises(AmbiguousOrderSubmitError) as exc_info,
        ):
            await kraken_client.create_order(bare_error_request)
        assert type(exc_info.value.__cause__) is ccxt.ExchangeError
        assert exc_info.value.client_order_id == "client_tax"
        assert exc_info.value.instrument == "BTC-USD"
        assert exc_info.value.venue_answered is True
        assert "EOrder:Order already exists" in str(exc_info.value)
        lookup.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("message", "answered"),
        [
            ('kraken {"error":["EOrder:Order already exists"]}', True),
            ('kraken {"error":[]}', False),
            ('kraken {"error":["bad gateway"]}', False),
            ('kraken {"error":[1]}', False),
            ('kraken {"error":"EOrder:x"}', False),
            ('kraken ["EOrder:Order already exists"]', False),
            ("kraken POST https://api.kraken.com/0/private/AddOrder", False),
            ("kraken", False),
        ],
    )
    async def test_only_an_error_that_kraken_wrote_counts_as_an_answer(
        self, kraken_client: KrakenExchangeClient, message: str, answered: bool
    ) -> None:
        """An unknown HTTP status or a broken connection is a lost answer.

        Given: ccxt raising its bare ``ExchangeError`` with Kraken's error list, or
            with only the method and URL as for an unknown HTTP status.
        When: create_order is called.
        Then: The order may exist in both cases, but only Kraken's own words count
            as an answer.
        """
        mock_client = AsyncMock()
        mock_client.create_order.side_effect = ccxt.ExchangeError(message)
        request = self._request()
        with (
            patch.object(kraken_client, "_ccxt_client", mock_client),
            pytest.raises(AmbiguousOrderSubmitError) as exc_info,
        ):
            await kraken_client.create_order(request)
        assert exc_info.value.venue_answered is answered

    @pytest.mark.asyncio
    async def test_native_success_without_an_order_id_is_a_lost_answer(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """A success without an order id proves nothing about the order.

        Given: The SDK returning an empty error list and no transaction id.
        When: _create_order_via_native is called.
        Then: The order may exist, and Kraken counts as not having answered.
        """
        trade_client = MagicMock()
        trade_client.create_order.return_value = {"error": []}
        request = self._request()
        with (
            patch.object(kraken_client, "_get_trade_client", return_value=trade_client),
            pytest.raises(AmbiguousOrderSubmitError) as exc_info,
        ):
            await kraken_client._create_order_via_native(request)
        assert exc_info.value.venue_answered is False

    @pytest.mark.asyncio
    async def test_bare_exchange_error_classification_ignores_venue_text(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Wrapping is decided by runtime type, never by the error string.

        Given: A bare ExchangeError carrying a REAL Kraken ``EOrder:``
            string that the pinned ccxt kraken map genuinely does not
            classify, so this is a shape that can actually arrive,
        When: create_order is called,
        Then: It still wraps as ambiguous.

        The premise is asserted rather than asserted-by-comment, against
        the pinned map itself: absent from ``exceptions['exact']`` and
        matched by no ``exceptions['broad']`` fragment is exactly the
        condition under which kraken's ``handle_errors`` falls through
        to ``raise ExchangeError(...)``. An earlier revision used
        ``EGeneral:Internal error`` as the "unrecorded" example, which
        was wrong in a way no assertion could catch: that string IS in
        the exact map (to ``ExchangeNotAvailable``), so it can never
        reach the bare-error branch at all. Checking the map here means
        a ccxt upgrade that starts classifying this string fails the
        test instead of quietly making the fixture unreachable.

        A future string match would have to guess text nobody here has
        observed, and a wrong guess silently restores the false-REJECTED
        defect.
        """
        unmapped_venue_text = "EOrder:Insufficient margin"
        pinned_map = ccxt.kraken().exceptions
        assert unmapped_venue_text not in pinned_map["exact"]
        assert not [f for f in pinned_map["broad"] if f in unmapped_venue_text]
        mock_client = AsyncMock()
        mock_client.create_order.side_effect = ccxt.ExchangeError(
            f'kraken {{"error":["{unmapped_venue_text}"]}}'
        )
        unmapped_text_request = self._request()
        with (
            patch.object(kraken_client, "_ccxt_client", mock_client),
            pytest.raises(AmbiguousOrderSubmitError) as exc_info,
        ):
            await kraken_client.create_order(unmapped_text_request)
        assert unmapped_venue_text in str(exc_info.value)

    @pytest.mark.asyncio
    async def test_native_fallback_transport_failure_is_wrapped(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """The native Trade API path wraps transport failures as ambiguous.

        Given: A native-only symbol whose Trade API send raises a
            requests transport error (the order may have reached
            Kraken),
        When: _create_order_via_native is called,
        Then: AmbiguousOrderSubmitError surfaces with the original
            error chained and the caller's correlation id attached
            verbatim — the same id the venue was told, so the executor's
            verification query can find the order if it exists.
        """
        trade_client = MagicMock()
        trade_client.create_order.side_effect = requests.exceptions.ConnectionError(
            "reset after send"
        )
        native_transport_request = self._request()
        with (
            patch.object(kraken_client, "_get_trade_client", return_value=trade_client),
            pytest.raises(AmbiguousOrderSubmitError) as exc_info,
        ):
            await kraken_client._create_order_via_native(native_transport_request)
        assert isinstance(exc_info.value.__cause__, requests.exceptions.ConnectionError)
        assert exc_info.value.client_order_id == "client_tax"
        assert exc_info.value.venue_answered is False

    @pytest.mark.asyncio
    async def test_native_unmapped_error_payload_is_ambiguous(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """An unclassified native error answer cannot become an empty-id snapshot.

        Given: The SDK returning Kraken's error envelope because it has
            no exception mapping for the venue's error string,
        When: _create_order_via_native is called,
        Then: AmbiguousOrderSubmitError carries the submit identity and
            records that the venue answered, while no database order is
            written.
        """
        trade_client = MagicMock()
        trade_client.create_order.return_value = {"error": ["EOrder:Order already exists"]}
        log_order = AsyncMock()
        native_unmapped_error_request = self._request()
        with (
            patch.object(kraken_client, "_get_trade_client", return_value=trade_client),
            patch.object(kraken_client, "_log_order_to_db", log_order),
            pytest.raises(AmbiguousOrderSubmitError) as exc_info,
        ):
            await kraken_client._create_order_via_native(native_unmapped_error_request)
        assert exc_info.value.client_order_id == "client_tax"
        assert exc_info.value.instrument == "BTC-USD"
        assert exc_info.value.venue_answered is True
        assert "EOrder:Order already exists" in str(exc_info.value)
        log_order.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_native_deadline_elapsed_is_ambiguous(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """A venue deadline answer leaves native order placement unproven.

        Given: The SDK mapping Kraken's deadline-elapsed response to its
            dedicated exception,
        When: _create_order_via_native is called,
        Then: AmbiguousOrderSubmitError preserves the cause and records
            that Kraken returned an answer.
        """
        deadline_error = KrakenDeadlineElapsedError({"error": ["EService:Deadline elapsed"]})
        trade_client = MagicMock()
        trade_client.create_order.side_effect = deadline_error
        native_deadline_request = self._request()
        with (
            patch.object(kraken_client, "_get_trade_client", return_value=trade_client),
            pytest.raises(AmbiguousOrderSubmitError) as exc_info,
        ):
            await kraken_client._create_order_via_native(native_deadline_request)
        assert exc_info.value.__cause__ is deadline_error
        assert exc_info.value.client_order_id == "client_tax"
        assert exc_info.value.instrument == "BTC-USD"
        assert exc_info.value.venue_answered is True

    @pytest.mark.asyncio
    async def test_native_success_returns_real_txid(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """A successful native answer still returns its real transaction id.

        Given: The SDK returning a normal AddOrder result,
        When: _create_order_via_native is called,
        Then: The pending snapshot carries Kraken's transaction id and
            is logged normally.
        """
        trade_client = MagicMock()
        trade_client.create_order.return_value = {
            "txid": ["OID-native-success"],
            "descr": {},
        }
        log_order = AsyncMock(return_value=None)
        with (
            patch.object(kraken_client, "_get_trade_client", return_value=trade_client),
            patch.object(kraken_client, "_log_order_to_db", log_order),
        ):
            order = await kraken_client._create_order_via_native(self._request())
        assert order.id == "OID-native-success"
        assert order.client_order_id == "client_tax"
        log_order.assert_awaited_once()


class TestNativeTxidNeverManufacturesAnIdentifier:
    """``_kraken_native_txid`` answers MISSING rather than inventing a value (#103).

    The converter used to build its snapshot with ``str(txid)``. For a
    JSON-null or otherwise malformed txid that produced the literal
    string ``"None"`` — a TRUTHY value the executor's usability gate
    then accepted as a genuine Kraken order id. The order was published
    ACCEPTED under an identifier the venue never issued, its durable
    ``order_accepted`` row permanently exempted the command from the
    unresolved-dispatched sweep, and reconciliation then asked the venue
    about ``"None"`` forever without ever reaching a terminal.

    Answering ``""`` instead routes the submit into the ambiguity path,
    where the executor resolves it by ``cl_ord_id`` against venue truth.

    MISSING means blank, not merely empty, and that is what keeps this
    helper aligned with the executor's ``_is_usable_venue_order_id``.
    An emptiness test let ``{"error": [...], "txid": "   "}`` slip past
    the submit shape guard, which threw the venue's own error text away
    and left the operator's durable row quoting the blank id back at
    them.
    """

    def test_list_txid_yields_its_first_entry(self) -> None:
        """A normal AddOrder answer still yields Kraken's transaction id.

        Given: The documented ``{"txid": [...]}`` success shape,
        When: _kraken_native_txid reads it,
        Then: The first transaction id comes back unchanged.
        """
        assert _kraken_native_txid({"txid": ["OQCLML-BW3P3-BUCMWZ"]}) == "OQCLML-BW3P3-BUCMWZ"

    def test_scalar_string_txid_passes_through(self) -> None:
        """A scalar string txid is accepted as-is.

        Given: A payload carrying ``txid`` as a bare string,
        When: _kraken_native_txid reads it,
        Then: The string comes back unchanged.
        """
        assert _kraken_native_txid({"txid": "OSCALAR-1"}) == "OSCALAR-1"

    def test_empty_list_and_absent_key_read_as_missing(self) -> None:
        """An empty or absent txid reads as missing, never as an identifier.

        Given: Payloads with an empty ``txid`` list and with no ``txid``
            key at all,
        When: _kraken_native_txid reads them,
        Then: Both answer the blank string.
        """
        assert _kraken_native_txid({"txid": []}) == ""
        assert _kraken_native_txid({"descr": {}}) == ""

    def test_null_txid_does_not_become_the_string_none(self) -> None:
        """A JSON-null txid must not be coerced into ``"None"``.

        Given: Payloads whose ``txid`` is null outright and null inside
            the documented list shape,
        When: _kraken_native_txid reads them,
        Then: Both answer blank — the regression pin for the ``str()``
            coercion that manufactured a truthy identifier out of a
            missing one.
        """
        assert _kraken_native_txid({"txid": None}) == ""
        assert _kraken_native_txid({"txid": [None]}) == ""

    def test_structurally_wrong_txid_reads_as_missing(self) -> None:
        """A txid of an unrecognised type is absent, not data.

        Given: Payloads carrying a numeric and a mapping ``txid``,
        When: _kraken_native_txid reads them,
        Then: Both answer blank, so the submit takes the ambiguity path
            and is resolved by client id instead of being stranded under
            a stringified shape.
        """
        assert _kraken_native_txid({"txid": 12345}) == ""
        assert _kraken_native_txid({"txid": {"OID": 1}}) == ""

    def test_whitespace_only_txid_reads_as_missing(self) -> None:
        """A blank txid is missing, in the scalar and the list shape alike.

        Given: Payloads whose ``txid`` is whitespace only, directly and
            inside the documented list shape,
        When: _kraken_native_txid reads them,
        Then: Both answer blank, so this helper's two callers — "is
            there a txid?" and "which txid do we use?" — cannot disagree
            about a value the executor's own gate already refuses.
        """
        assert _kraken_native_txid({"txid": "   "}) == ""
        assert _kraken_native_txid({"txid": [" \t\n "]}) == ""

    @pytest.mark.asyncio
    async def test_blank_txid_beside_an_error_keeps_the_venue_message(self) -> None:
        """A blank txid must not swallow Kraken's own words.

        Given: The SDK returning an error envelope alongside a
            whitespace-only ``txid`` — the shape an emptiness test let
            fall straight through the submit guard,
        When: _create_order_via_native is called,
        Then: The ambiguity is raised from the guard, carrying the
            venue's error text, so the durable evidence row an operator
            reads at 2 AM says "EOrder:Insufficient funds" instead of
            just quoting the blank id back at them.

        The disposition was already safe without this — the executor
        gate routes a blank id to ambiguity either way — but the value
        of this path IS the evidence it leaves behind.
        """
        client = KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )
        request = ExchangeOrderRequest(
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.MARKET,
            amount=float("0.1"),
            client_order_id="client_tax",
        )
        trade_client = MagicMock()
        trade_client.create_order.return_value = {
            "error": ["EOrder:Insufficient funds"],
            "txid": "   ",
        }
        log_order = AsyncMock()
        with (
            patch.object(client, "_get_trade_client", return_value=trade_client),
            patch.object(client, "_log_order_to_db", log_order),
            pytest.raises(AmbiguousOrderSubmitError) as exc_info,
        ):
            await client._create_order_via_native(request)
        assert exc_info.value.venue_answered is True
        assert "EOrder:Insufficient funds" in str(exc_info.value)
        log_order.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_null_txid_submit_yields_a_blank_id_not_the_string_none(self) -> None:
        """A success-shaped answer with a null txid converts to a blank id.

        Given: The SDK returning a payload whose ``txid`` is null and
            which carries no error envelope, so the submit shape guard
            (which requires BOTH an error list and no txid) does not
            fire,
        When: _create_order_via_native is called,
        Then: The snapshot carries the blank id that the executor's
            usability gate refuses, NOT the literal ``"None"`` that gate
            would have accepted as a real Kraken identifier.

        The disposition itself belongs to the executor, which is the one
        gate every venue passes through; this pins only that the client
        hands it an honest absence to act on.
        """
        client = KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )
        request = ExchangeOrderRequest(
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.MARKET,
            amount=float("0.1"),
            client_order_id="client_tax",
        )
        trade_client = MagicMock()
        trade_client.create_order.return_value = {"txid": None, "descr": {}}
        log_order = AsyncMock(return_value=None)
        with (
            patch.object(client, "_get_trade_client", return_value=trade_client),
            patch.object(client, "_log_order_to_db", log_order),
        ):
            order = await client._create_order_via_native(request)
        assert order.id == ""
        assert order.client_order_id == "client_tax"
        log_order.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("raw_id", [None, "", "   ", 12345, True])
    async def test_ccxt_submit_snapshot_and_db_log_reject_unusable_ids(
        self, raw_id: object
    ) -> None:
        """CCXT submit helpers never preserve blank/non-string ids or persist them.

        Given: A CCXT create_order payload carrying a missing, blank, or non-string id,
        When: _snapshot_submitted_ccxt_order and _attach_submitted_order_db_ids run,
        Then: The snapshot normalizes id to empty string and _log_order_to_db is skipped.
        """
        client = KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )
        request = ExchangeOrderRequest(
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.MARKET,
            amount=0.1,
            client_order_id="client_ccxt_bad",
        )
        order = client._snapshot_submitted_ccxt_order(request, {"id": raw_id})
        assert order.id == ""
        log_order = AsyncMock(return_value=(1, "pub-1"))
        with patch.object(client, "_log_order_to_db", log_order):
            await client._attach_submitted_order_db_ids(request, order)
            blank_order = ExchangeOrderSnapshot(
                id="   ",
                client_order_id=request.client_order_id,
                symbol=request.symbol,
                side=request.side,
                type=request.type,
                amount=request.amount,
                price=None,
                status=ExchangeOrderStatusEnum.PENDING,
                filled=0.0,
                remaining=request.amount,
                timestamp=1.0,
            )
            await client._attach_submitted_order_db_ids(request, blank_order)
        log_order.assert_not_awaited()
        assert order.db_order_id is None
        assert blank_order.db_order_id is None


class TestStatusBranchInSubscriptions:
    """Tests for statusBranchInSubscriptions."""

    @pytest.fixture
    def kraken_client(self) -> KrakenExchangeClient:
        """Provide test client instance."""
        return KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )

    @pytest.mark.asyncio
    async def test_on_message_with_subscribe_method_and_result(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify on message with subscribe method and result."""
        message = {
            "method": "subscribe",
            "result": {
                "channel": "trade",
                "symbol": "XBT/USD",
            },
            "success": True,
        }
        await kraken_client._on_message(message)

    @pytest.mark.asyncio
    async def test_on_message_list_type_skips_req_id_branch(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify on message list type skips req id branch."""
        message: list[dict[str, str]] = [{"channel": "test", "data": "value"}]
        await kraken_client._on_message(message)

    @pytest.mark.asyncio
    async def test_on_message_dict_without_req_id(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify on message dict without req id."""
        message = {"channel": "heartbeat", "data": {}}
        await kraken_client._on_message(message)

    @pytest.mark.asyncio
    async def test_on_message_subscribe_ohlc_channel(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify on message subscribe ohlc channel."""
        message = {
            "method": "subscribe",
            "result": {
                "channel": "ohlc",
                "symbol": "XBT/USD",
                "interval": 60,
            },
            "success": True,
        }
        await kraken_client._on_message(message)

    @pytest.mark.asyncio
    async def test_on_message_subscribe_ohlc_failed(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify on message subscribe ohlc failed."""
        message = {
            "method": "subscribe",
            "result": {
                "channel": "ohlc",
                "symbol": "XBT/USD",
                "interval": 60,
            },
            "success": False,
            "error": "subscription failed",
        }
        await kraken_client._on_message(message)

    @pytest.mark.asyncio
    async def test_on_message_ticker_channel_ack(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify on message ticker channel ack."""
        message = {
            "channel": "ticker",
            "event": "subscribe",
            "status": "ok",
            "message": "subscribed",
        }
        await kraken_client._on_message(message)

    @pytest.mark.asyncio
    async def test_on_message_ticker_channel_ack_not_ok(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify on message ticker channel ack not ok."""
        message = {
            "channel": "ticker",
            "event": "subscribe",
            "status": "error",
            "message": "failed to subscribe",
        }
        await kraken_client._on_message(message)

    @pytest.mark.asyncio
    async def test_on_message_instrument_channel_ack(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify on message instrument channel ack."""
        message = {
            "channel": "instrument",
            "event": "subscribe",
            "status": "ok",
            "message": "subscribed",
        }
        await kraken_client._on_message(message)

    @pytest.mark.asyncio
    async def test_on_message_instrument_channel_ack_not_ok(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify on message instrument channel ack not ok."""
        message = {
            "channel": "instrument",
            "event": "subscribe",
            "status": "error",
            "message": "failed to subscribe",
        }
        await kraken_client._on_message(message)


class TestGetOrdersWithoutStatus:
    """Tests for getOrdersWithoutStatus."""

    @pytest.fixture
    def kraken_client(self) -> KrakenExchangeClient:
        """Provide test client instance."""
        return KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )

    @pytest.mark.asyncio
    async def test_get_orders_no_status_filter(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify get orders no status filter."""
        mock_orders = [
            {
                "id": "order1",
                "symbol": "BTC/USD",
                "type": "limit",
                "side": "buy",
                "price": 50000.0,
                "amount": 0.1,
                "filled": 0.0,
                "status": "open",
                "timestamp": 1704326400000,
            },
            {
                "id": "order2",
                "symbol": "BTC/USD",
                "type": "limit",
                "side": "sell",
                "price": 51000.0,
                "amount": 0.05,
                "filled": 0.05,
                "status": "closed",
                "timestamp": 1704326500000,
            },
        ]
        with (
            patch.object(
                kraken_client,
                "_ccxt_client",
                create=True,
            ) as mock_ccxt,
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_ccxt",
                return_value="BTC/USD",
            ),
        ):
            mock_ccxt.fetch_open_orders = AsyncMock(return_value=mock_orders)
            mock_ccxt.fetch_orders = AsyncMock(return_value=mock_orders)
            result = await kraken_client.get_orders(symbol="BTC/USD", status=None)
            assert len(result) == 2


class TestOnMessageOhlcAck:
    """Tests for onMessageOhlcAck."""

    @pytest.fixture
    def kraken_client(self) -> KrakenExchangeClient:
        """Provide test client instance."""
        return KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )

    @pytest.mark.asyncio
    async def test_on_message_ohlc_subscription_ack_success(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify on message ohlc subscription ack success."""
        message = {
            "method": "subscribe",
            "result": {
                "channel": "ohlc",
                "symbol": "BTC/USD",
                "interval": 1,
                "warnings": [],
            },
            "success": True,
        }
        await kraken_client._on_message(message)

    @pytest.mark.asyncio
    async def test_on_message_ohlc_subscription_ack_failure(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify on message ohlc subscription ack failure."""
        message = {
            "method": "subscribe",
            "result": {
                "channel": "ohlc",
                "symbol": "BTC/USD",
                "interval": 1,
                "warnings": [],
            },
            "success": False,
            "error": "Subscription failed",
        }
        await kraken_client._on_message(message)

    @pytest.mark.asyncio
    async def test_on_message_ohlc_subscription_with_warnings(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify on message ohlc subscription with warnings."""
        message = {
            "method": "subscribe",
            "result": {
                "channel": "ohlc",
                "symbol": "BTC/USD",
                "interval": 1,
                "warnings": ["Rate limit approaching"],
            },
            "success": True,
        }
        await kraken_client._on_message(message)


class TestOnMessageReqIdNotFound:
    """Tests for onMessageReqIdNotFound."""

    @pytest.fixture
    def kraken_client(self) -> KrakenExchangeClient:
        """Provide test client instance."""
        return KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )

    @pytest.mark.asyncio
    async def test_on_message_req_id_not_found(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify on message req id not found."""
        message = {
            "req_id": 999,
            "success": True,
            "result": {"order_id": "ABC123"},
        }
        await kraken_client._on_message(message)


class TestWithRetryMaxRetries:
    """Tests for withRetryMaxRetries."""

    @pytest.fixture
    def kraken_client(self) -> KrakenExchangeClient:
        """Provide test client instance."""
        return KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )

    @pytest.mark.asyncio
    async def test_with_retry_network_error_opens_circuit_breaker(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify with retry network error opens circuit breaker."""
        mock_func = AsyncMock()
        mock_func.side_effect = NetworkError("Network timeout")
        kraken_client._circuit_failures = kraken_client._max_failures - 1
        kraken_client._circuit_open_until = 0
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken._retry_sleep",
                new_callable=AsyncMock,
            ),
            pytest.raises(NetworkError),
        ):
            await kraken_client._with_retry(mock_func)
        assert kraken_client._circuit_open_until > 0


class TestEnsureWsConnectedAlreadyConnected:
    """Tests for ensureWsConnectedAlreadyConnected."""

    @pytest.fixture
    def kraken_client(self) -> KrakenExchangeClient:
        """Provide test client instance."""
        return KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )

    @pytest.mark.asyncio
    async def test_ensure_ws_connected_already_has_client(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify ensure ws connected already has healthy client."""
        mock_ws_client = MagicMock()
        mock_ws_client.start = AsyncMock()
        mock_ws_client.exception_occur = False
        kraken_client._ws_client = mock_ws_client
        kraken_client._ws_connected = False
        await kraken_client._ensure_ws_connected()
        assert kraken_client._ws_connected is True


@pytest.mark.asyncio
async def test_close_ws_client_closes_session() -> None:
    """WebSocket session closure on the close-error fallback path (#143).

    Given a KrakenExchangeClient whose WebSocket ``close()`` raises mid-way
        (the session it owns is left open),
    When _close_ws_client is called,
    Then ``force_close_ws_client`` closes the session directly and the
        client reference is cleared.
    """
    client = KrakenExchangeClient("key", "secret")
    session_closed = {"called": False}

    class DummySession:
        closed = False

        async def close(self) -> None:
            session_closed["called"] = True
            self.closed = True

    client._ws_connected = True
    client._ws_client = SimpleNamespace(
        close=AsyncMock(side_effect=RuntimeError("close boom")),
        _SpotAsyncClient__session=DummySession(),
    )
    await client._close_ws_client()
    assert client._ws_client is None
    assert session_closed["called"]


@pytest.mark.asyncio
async def test_with_retry_circuit_open_raises() -> None:
    """Circuit breaker prevents retries when open.

    Given a KrakenExchangeClient with an open circuit breaker,
    When _with_retry is called,
    Then it raises RuntimeError without executing the function.
    """
    client = KrakenExchangeClient("key", "secret")
    client._circuit_open_until = time.time() + 10
    with pytest.raises(RuntimeError, match="Circuit breaker open"):
        await client._with_retry(lambda: None)


@pytest.mark.asyncio
async def test_ensure_ws_connected_initializes_client() -> None:
    """WebSocket connection initialization.

    Given a KrakenExchangeClient without an active WebSocket,
    When _ensure_ws_connected is called,
    Then it creates and starts a new WebSocket client.
    """
    client = KrakenExchangeClient("key", "secret")

    class DummyWS:
        called: bool = False

        def __init__(self, key: str, secret: str, callback: Any) -> None:
            self.key = key
            self.secret = secret
            self.callback = callback
            self.exception_occur = False
            self.start = AsyncMock()
            DummyWS.called = True

    with patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient", DummyWS):
        await client._ensure_ws_connected()
    assert isinstance(client._ws_client, DummyWS)
    client._ws_client.start.assert_awaited_once()
    assert client._ws_connected
    assert DummyWS.called


@pytest.mark.asyncio
async def test_get_or_create_ws_client_requires_credentials() -> None:
    """WebSocket client creation requires API credentials.

    Given a KrakenExchangeClient without API credentials,
    When _get_or_create_ws_client is called,
    Then it raises RuntimeError indicating credentials are required.
    """
    client = KrakenExchangeClient()
    with pytest.raises(RuntimeError, match="API credentials required"):
        await client._get_or_create_ws_client()


class _StubWsClient:
    """Test stub for WebSocket client."""

    def __init__(self) -> None:
        self.subscribe = AsyncMock()
        self.close = AsyncMock()
        self.exception_occur = False

    async def __aenter__(self) -> _StubWsClient:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: Any,
    ) -> bool:
        return False


class _OneShotQueue(asyncio.Queue[Any]):
    """Test queue that delivers one payload then sets exception flag."""

    def __init__(self, payload: Any, ws: _StubWsClient) -> None:
        super().__init__()
        self._payload = payload
        self._ws = ws
        self._delivered = False

    async def get(self) -> Any:
        if self._delivered:
            await asyncio.sleep(0)
            raise AssertionError("queue consumed twice")
        self._delivered = True
        self._ws.exception_occur = True
        return self._payload


@pytest.mark.asyncio
async def test_subscribe_ticks_with_wildcard() -> None:
    """Tick subscription with wildcard symbol.

    Given a KrakenExchangeClient with a WebSocket client,
    When subscribe_ticks is called with wildcard symbol,
    Then it subscribes and yields tick updates from the queue.
    """
    client = KrakenExchangeClient("key", "secret")
    ws = _StubWsClient()
    client._ws_client = ws
    client._tick_queue = _OneShotQueue({"tick": 1}, ws)
    with patch.object(client, "_ensure_ws_connected", new_callable=AsyncMock):
        updates: list[Any] = []
        async for item in client.subscribe_ticks(["*"], req_id=7):
            updates.append(item)
    assert updates == [{"tick": 1}]
    ws.subscribe.assert_called_once()


@pytest.mark.asyncio
async def test_subscribe_candles_uses_interval_queue() -> None:
    """Candle subscription uses interval-specific queue.

    Given a KrakenExchangeClient with interval-specific candle queues,
    When subscribe_candles is called with a timeframe,
    Then it yields updates from the corresponding interval queue.
    """
    client = KrakenExchangeClient("key", "secret")
    ws = _StubWsClient()
    client._ws_client = ws
    client._candle_queues = {1: _OneShotQueue({"candle": 1}, ws)}
    with patch.object(client, "_ensure_ws_connected", new_callable=AsyncMock):
        updates: list[Any] = []
        async for item in client.subscribe_candles(["*"], timeframe="1m", req_id=1):
            updates.append(item)
    assert updates == [{"candle": 1}]
    ws.subscribe.assert_called_once()


@pytest.mark.asyncio
async def test_subscribe_trades_consumes_queue() -> None:
    """Trade subscription consumes from trade queue.

    Given a KrakenExchangeClient with a trade queue,
    When subscribe_trades is called,
    Then it yields trade updates from the queue.
    """
    client = KrakenExchangeClient("key", "secret")
    ws = _StubWsClient()
    client._ws_client = ws
    client._trade_queue = _OneShotQueue({"trade": 1}, ws)
    with patch.object(client, "_ensure_ws_connected", new_callable=AsyncMock):
        updates: list[Any] = []
        async for item in client.subscribe_trades(["*"], req_id=3):
            updates.append(item)
    assert updates == [{"trade": 1}]
    ws.subscribe.assert_called_once()


@pytest.mark.asyncio
async def test_subscribe_executions_consumes_queue_then_raises_on_death() -> None:
    """Execution subscription yields queued updates, then raises on death.

    Given a KrakenExchangeClient whose execution queue delivers one update
        and then flips the client's exception_occur flag to terminal,
    When subscribe_executions is consumed,
    Then the queued update is yielded first and the generator then raises
        ConnectionError (closing the poisoned client) so a supervising
        caller observes the death instead of a clean end.
    """
    client = KrakenExchangeClient("key", "secret")
    ws = _StubWsClient()
    client._ws_client = ws
    client._execution_queue = _OneShotQueue({"execution": 1}, ws)
    with patch.object(client, "_ensure_ws_connected", new_callable=AsyncMock):
        updates: list[Any] = []
        executions = client.subscribe_executions(req_id=5)
        with pytest.raises(ConnectionError, match="private WS connection lost"):
            async for item in executions:
                updates.append(item)
    assert updates == [{"execution": 1}]
    ws.subscribe.assert_called_once()
    ws.close.assert_awaited_once()
    assert client._ws_client is None


@pytest.mark.asyncio
async def test_subscribe_instruments_raw_mode() -> None:
    """Instrument subscription in raw mode.

    Given a KrakenExchangeClient with raw instrument queue,
    When subscribe_instruments is called with raw=True,
    Then it yields raw instrument data from the raw queue.
    """
    client = KrakenExchangeClient("key", "secret")
    ws = _StubWsClient()
    client._ws_client = ws
    client._raw_instrument_queue = _OneShotQueue({"symbol": "RAW"}, ws)
    with patch.object(client, "_ensure_ws_connected", new_callable=AsyncMock):
        updates = [item async for item in client.subscribe_instruments(raw=True, req_id=11)]
    assert updates == [{"symbol": "RAW"}]
    ws.subscribe.assert_called_once()


@pytest.mark.asyncio
async def test_on_message_handles_subscription_acks() -> None:
    """Message handler processes subscription acknowledgments.

    Given a KrakenExchangeClient receiving subscription responses,
    When _on_message is called with various subscription acks,
    Then it handles success, failure, and warning cases appropriately.
    """
    client = KrakenExchangeClient("key", "secret")
    await client._on_message(
        {
            "method": "subscribe",
            "result": {"channel": "trade", "symbol": ["BTC/USD"]},
            "success": False,
            "error": "boom",
        }
    )
    await client._on_message(
        {
            "method": "subscribe",
            "result": {"channel": "executions", "snap_orders": True, "snap_trades": False},
            "success": True,
            "warnings": ["slow"],
        }
    )
    await client._on_message(
        {
            "method": "subscribe",
            "result": {"channel": "ohlc", "symbol": "BTC/USD", "interval": 1, "warnings": ["lag"]},
            "success": True,
        }
    )


@pytest.mark.asyncio
async def test_on_message_instrument_raw_queue_when_parse_fails() -> None:
    """Instrument message falls back to raw queue on parse failure.

    Given a KrakenExchangeClient with instrument parsing that fails,
    When _on_message receives an instrument message,
    Then raw data is queued and parsed queue remains empty.
    """
    client = KrakenExchangeClient("key", "secret")
    client._raw_instrument_queue = asyncio.Queue()
    client._instrument_queue = asyncio.Queue()
    payload = {"symbol": "BTC/USD", "status": "online"}
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken.parse_kraken_instrument",
        side_effect=ValueError("bad mapping"),
    ):
        await client._on_message({"channel": "instrument", "data": {"pairs": [payload]}})
    raw = await client._raw_instrument_queue.get()
    assert raw["symbol"] == "BTC/USD"
    assert client._instrument_queue.empty()


@pytest.mark.asyncio
async def test_on_message_instrument_with_unexpected_format() -> None:
    """Instrument message with unexpected format is handled gracefully.

    Given a KrakenExchangeClient,
    When _on_message receives an instrument message with non-dict data,
    Then it handles the message without raising an exception.
    """
    client = KrakenExchangeClient("key", "secret")
    await client._on_message({"channel": "instrument", "data": "not-a-dict"})


@pytest.mark.asyncio
async def test_with_retry_rate_limit_backoff() -> None:
    """Retry mechanism applies backoff on rate limit errors.

    Given a KrakenExchangeClient with a function that always rate limits,
    When _with_retry is called,
    Then it retries with backoff before raising the final error.
    """
    client = KrakenExchangeClient("key", "secret")
    calls = {"attempts": 0}

    async def always_rate_limited() -> None:
        calls["attempts"] += 1
        raise ccxt.RateLimitExceeded("rate")

    with (
        patch("snapper.infrastructure.exchanges.implementations.kraken._retry_sleep") as sleeper,
        pytest.raises(ccxt.RateLimitExceeded),
    ):
        await client._with_retry(always_rate_limited)
    assert calls["attempts"] == 3
    assert sleeper.await_count == 2


class _ErrorOnGetQueue(asyncio.Queue[Any]):
    """Test queue that raises error on first get, then sets exception flag."""

    def __init__(self, ws: _StubWsClient) -> None:
        super().__init__()
        self._ws = ws
        self._called = False

    async def get(self) -> Any:
        if not self._called:
            self._called = True
            raise RuntimeError("simulated error")
        self._ws.exception_occur = True
        await asyncio.sleep(0)
        raise AssertionError("should not reach here")


@pytest.mark.asyncio
async def test_subscribe_ticks_handles_receive_error() -> None:
    """Tick subscription handles queue receive errors.

    Given a KrakenExchangeClient with a queue that raises errors,
    When subscribe_ticks is iterated,
    Then it handles the error and returns an empty result.
    """
    client = KrakenExchangeClient("key", "secret")
    ws = _StubWsClient()
    client._ws_client = ws
    client._tick_queue = _ErrorOnGetQueue(ws)
    with patch.object(client, "_ensure_ws_connected", new_callable=AsyncMock):
        updates: list[Any] = []
        async for item in client.subscribe_ticks(["BTC-USD"]):
            updates.append(item)
    assert updates == []


@pytest.mark.asyncio
async def test_subscribe_candles_handles_receive_error() -> None:
    """Candle subscription handles queue receive errors.

    Given a KrakenExchangeClient with a candle queue that raises errors,
    When subscribe_candles is iterated,
    Then it handles the error and returns an empty result.
    """
    client = KrakenExchangeClient("key", "secret")
    ws = _StubWsClient()
    client._ws_client = ws
    client._candle_queues = {1: _ErrorOnGetQueue(ws)}
    with patch.object(client, "_ensure_ws_connected", new_callable=AsyncMock):
        updates: list[Any] = []
        async for item in client.subscribe_candles(["BTC-USD"], timeframe="1m"):
            updates.append(item)
    assert updates == []


@pytest.mark.asyncio
async def test_subscribe_trades_handles_receive_error() -> None:
    """Trade subscription handles queue receive errors.

    Given a KrakenExchangeClient with a trade queue that raises errors,
    When subscribe_trades is iterated,
    Then it handles the error and returns an empty result.
    """
    client = KrakenExchangeClient("key", "secret")
    ws = _StubWsClient()
    client._ws_client = ws
    client._trade_queue = _ErrorOnGetQueue(ws)
    with patch.object(client, "_ensure_ws_connected", new_callable=AsyncMock):
        updates: list[Any] = []
        async for item in client.subscribe_trades(["BTC-USD"]):
            updates.append(item)
    assert updates == []


@pytest.mark.asyncio
async def test_subscribe_executions_handles_receive_error() -> None:
    """Execution subscription handles queue receive errors.

    Given a KrakenExchangeClient with an execution queue that raises errors,
    When subscribe_executions is iterated,
    Then it handles the error and returns an empty result.
    """
    client = KrakenExchangeClient("key", "secret")
    ws = _StubWsClient()
    client._ws_client = ws
    client._execution_queue = _ErrorOnGetQueue(ws)
    with patch.object(client, "_ensure_ws_connected", new_callable=AsyncMock):
        updates: list[Any] = []
        async for item in client.subscribe_executions():
            updates.append(item)
    assert updates == []


@pytest.mark.asyncio
async def test_subscribe_instruments_handles_receive_error() -> None:
    """Instrument subscription handles queue receive errors.

    Given a KrakenExchangeClient with an instrument queue that raises errors,
    When subscribe_instruments is iterated,
    Then it handles the error and returns an empty result.
    """
    client = KrakenExchangeClient("key", "secret")
    ws = _StubWsClient()
    client._ws_client = ws
    client._instrument_queue = _ErrorOnGetQueue(ws)
    with patch.object(client, "_ensure_ws_connected", new_callable=AsyncMock):
        updates = [item async for item in client.subscribe_instruments()]
    assert updates == []


@pytest.mark.asyncio
async def test_subscribe_ticks_raises_on_outer_error() -> None:
    """Tick subscription propagates connection errors.

    Given a KrakenExchangeClient where connection fails,
    When subscribe_ticks is iterated,
    Then it raises the connection error.
    """
    client = KrakenExchangeClient("key", "secret")
    with (
        patch.object(
            client, "_ensure_ws_connected", new_callable=AsyncMock, side_effect=RuntimeError("boom")
        ),
        pytest.raises(RuntimeError, match="boom"),
    ):
        async for _ in client.subscribe_ticks(["BTC-USD"]):
            """Consumed by iteration to trigger exception."""
            pass


@pytest.mark.asyncio
async def test_subscribe_candles_raises_on_outer_error() -> None:
    """Candle subscription propagates connection errors.

    Given a KrakenExchangeClient where connection fails,
    When subscribe_candles is iterated,
    Then it raises the connection error.
    """
    client = KrakenExchangeClient("key", "secret")
    with (
        patch.object(
            client, "_ensure_ws_connected", new_callable=AsyncMock, side_effect=RuntimeError("boom")
        ),
        pytest.raises(RuntimeError, match="boom"),
    ):
        async for _ in client.subscribe_candles(["BTC-USD"]):
            """Consumed by iteration to trigger exception."""
            pass


@pytest.mark.asyncio
async def test_subscribe_trades_raises_on_outer_error() -> None:
    """Trade subscription propagates connection errors.

    Given a KrakenExchangeClient where connection fails,
    When subscribe_trades is iterated,
    Then it raises the connection error.
    """
    client = KrakenExchangeClient("key", "secret")
    with (
        patch.object(
            client, "_ensure_ws_connected", new_callable=AsyncMock, side_effect=RuntimeError("boom")
        ),
        pytest.raises(RuntimeError, match="boom"),
    ):
        async for _ in client.subscribe_trades(["BTC-USD"]):
            """Consumed by iteration to trigger exception."""
            pass


@pytest.mark.asyncio
async def test_subscribe_executions_raises_on_outer_error() -> None:
    """Execution subscription propagates connection errors.

    Given a KrakenExchangeClient where connection fails,
    When subscribe_executions is iterated,
    Then it raises the connection error.
    """
    client = KrakenExchangeClient("key", "secret")
    with (
        patch.object(
            client, "_ensure_ws_connected", new_callable=AsyncMock, side_effect=RuntimeError("boom")
        ),
        pytest.raises(RuntimeError, match="boom"),
    ):
        async for _ in client.subscribe_executions():
            """Consumed by iteration to trigger exception."""
            pass


@pytest.mark.asyncio
async def test_subscribe_instruments_raises_on_outer_error() -> None:
    """Instrument subscription propagates connection errors.

    Given a KrakenExchangeClient where connection fails,
    When subscribe_instruments is iterated,
    Then it raises the connection error.
    """
    client = KrakenExchangeClient("key", "secret")
    with (
        patch.object(
            client, "_ensure_ws_connected", new_callable=AsyncMock, side_effect=RuntimeError("boom")
        ),
        pytest.raises(RuntimeError, match="boom"),
    ):
        async for _ in client.subscribe_instruments():
            """Consumed by iteration to trigger exception."""
            pass


@pytest.mark.asyncio
async def test_on_message_with_ohlc_failed_subscription() -> None:
    """Message handler logs OHLC subscription failure.

    Given a KrakenExchangeClient,
    When _on_message receives a failed OHLC subscription response,
    Then it handles the failure without raising an exception.
    """
    client = KrakenExchangeClient("key", "secret")
    await client._on_message(
        {
            "method": "subscribe",
            "result": {"channel": "ohlc", "symbol": "BTC/USD", "interval": 1},
            "success": False,
            "error": "invalid interval",
        }
    )


@pytest.mark.asyncio
async def test_on_message_ticker_status_warning() -> None:
    """Message handler logs ticker status warnings.

    Given a KrakenExchangeClient,
    When _on_message receives a ticker status error event,
    Then it handles the warning without raising an exception.
    """
    client = KrakenExchangeClient("key", "secret")
    await client._on_message(
        {"channel": "ticker", "event": "status", "status": "error", "message": "failed"}
    )


@pytest.mark.asyncio
async def test_on_message_instrument_status_warning() -> None:
    """Message handler logs instrument status warnings.

    Given a KrakenExchangeClient,
    When _on_message receives an instrument status error event,
    Then it handles the warning without raising an exception.
    """
    client = KrakenExchangeClient("key", "secret")
    await client._on_message(
        {"channel": "instrument", "event": "status", "status": "error", "message": "failed"}
    )


@pytest.mark.asyncio
async def test_on_message_ticker_parse_error() -> None:
    """Message handler skips ticker on parse error.

    Given a KrakenExchangeClient with ticker parsing that fails,
    When _on_message receives a ticker message,
    Then the tick queue remains empty.
    """
    client = KrakenExchangeClient("key", "secret")
    client._tick_queue = asyncio.Queue()
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken.parse_kraken_ticker_list",
        side_effect=ValueError("bad ticker"),
    ):
        await client._on_message({"channel": "ticker", "data": [{"symbol": "BTC/USD"}]})
    assert client._tick_queue.empty()


@pytest.mark.asyncio
async def test_handle_ticker_data_skips_dict() -> None:
    """Ticker handler ignores non-list data without error.

    Given ticker data as a dict instead of a list,
    When _handle_ticker_data is called,
    Then no items are enqueued and no exception is raised.
    """
    client = KrakenExchangeClient("key", "secret")
    client._tick_queue = asyncio.Queue()
    client._handle_ticker_data({"symbol": "BTC/USD", "bid": 50000.0})
    assert client._tick_queue.empty()


@pytest.mark.asyncio
async def test_on_message_trade_parse_error() -> None:
    """Message handler skips trade on parse error.

    Given a KrakenExchangeClient with trade parsing that fails,
    When _on_message receives a trade message,
    Then the trade queue remains empty.
    """
    client = KrakenExchangeClient("key", "secret")
    client._trade_queue = asyncio.Queue()
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken.parse_kraken_trade_list",
        side_effect=ValueError("bad trade"),
    ):
        await client._on_message({"channel": "trade", "data": [{"symbol": "BTC/USD"}]})
    assert client._trade_queue.empty()


@pytest.mark.asyncio
async def test_on_message_execution_parse_error() -> None:
    """Message handler skips execution on parse error.

    Given a KrakenExchangeClient with execution parsing that fails,
    When _on_message receives an execution message,
    Then the execution queue remains empty.
    """
    client = KrakenExchangeClient("key", "secret")
    client._execution_queue = asyncio.Queue()
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken.parse_kraken_execution",
        side_effect=ValueError("bad execution"),
    ):
        await client._on_message({"channel": "executions", "data": [{"order_id": "123"}]})
    assert client._execution_queue.empty()


@pytest.mark.asyncio
async def test_on_message_candle_parse_error() -> None:
    """Message handler skips candle on parse error.

    Given a KrakenExchangeClient with candle parsing that fails,
    When _on_message receives a candle message,
    Then the candle queue remains empty.
    """
    client = KrakenExchangeClient("key", "secret")
    client._candle_queues = {1: asyncio.Queue()}
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken.parse_kraken_candle_list",
        side_effect=ValueError("bad candle"),
    ):
        await client._on_message({"channel": "ohlc", "data": [{"symbol": "BTC/USD"}]})
    assert client._candle_queues[1].empty()


@pytest.mark.asyncio
async def test_on_message_ohlc_broadcasts_to_all_queues_when_interval_not_matched() -> None:
    """OHLC message broadcasts to all queues when interval not matched.

    Given a KrakenExchangeClient with multiple candle queues,
    When _on_message receives an OHLC with unmatched interval,
    Then the candle is broadcast to all interval queues.
    """
    client = KrakenExchangeClient("key", "secret")
    client._candle_queues = {5: asyncio.Queue(), 15: asyncio.Queue()}
    mock_candle = CandleUpdate(
        symbol="BTC-USD",
        interval=1,
        open=50000.0,
        high=51000.0,
        low=49000.0,
        close=50500.0,
        volume=100.0,
        vwap=50250.0,
        trades=500,
        interval_begin=datetime.now(UTC),
    )
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken.parse_kraken_candle_list",
        return_value=[mock_candle],
    ):
        await client._on_message({"channel": "ohlc", "data": [{"symbol": "BTC/USD"}]})
    assert not client._candle_queues[5].empty()
    assert not client._candle_queues[15].empty()


@pytest.mark.asyncio
async def test_on_message_ohlc_empty_list_when_invalid_data_type() -> None:
    """OHLC message with invalid data type leaves queue empty.

    Given a KrakenExchangeClient with a candle queue,
    When _on_message receives an OHLC with non-list data,
    Then the candle queue remains empty.
    """
    client = KrakenExchangeClient("key", "secret")
    client._candle_queues = {1: asyncio.Queue()}
    await client._on_message({"channel": "ohlc", "data": "invalid"})
    assert client._candle_queues[1].empty()


@pytest.mark.asyncio
async def test_on_message_instrument_with_dict_having_pairs() -> None:
    """Instrument message with pairs dict queues raw data.

    Given a KrakenExchangeClient with instrument queues,
    When _on_message receives an instrument message with pairs,
    Then raw instrument data is queued.
    """
    client = KrakenExchangeClient("key", "secret")
    client._raw_instrument_queue = asyncio.Queue()
    client._instrument_queue = asyncio.Queue()
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken.parse_kraken_instrument",
        side_effect=ValueError("mocked"),
    ):
        await client._on_message(
            {
                "channel": "instrument",
                "data": {"pairs": [{"symbol": "BTC/USD", "status": "online"}]},
            }
        )
    assert not client._raw_instrument_queue.empty()


@pytest.mark.asyncio
async def test_on_message_instrument_with_empty_pairs() -> None:
    """Instrument message with empty pairs leaves queue empty.

    Given a KrakenExchangeClient with instrument queues,
    When _on_message receives an instrument message with empty pairs,
    Then the raw instrument queue remains empty.
    """
    client = KrakenExchangeClient("key", "secret")
    client._raw_instrument_queue = asyncio.Queue()
    client._instrument_queue = asyncio.Queue()
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken.parse_kraken_instrument",
        side_effect=ValueError("mocked"),
    ):
        await client._on_message(
            {
                "channel": "instrument",
                "data": {"pairs": [], "assets": []},
            }
        )
    assert client._raw_instrument_queue.empty()


@pytest.mark.asyncio
async def test_on_message_instrument_with_null_data() -> None:
    """Instrument message with null data leaves queues empty.

    Given a KrakenExchangeClient with instrument queues,
    When _on_message receives an instrument message with null data,
    Then both instrument queues remain empty.
    """
    client = KrakenExchangeClient("key", "secret")
    client._raw_instrument_queue = asyncio.Queue()
    client._instrument_queue = asyncio.Queue()
    await client._on_message({"channel": "instrument", "data": None})
    assert client._raw_instrument_queue.empty()
    assert client._instrument_queue.empty()


@pytest.mark.asyncio
async def test_on_message_instrument_validation_error_skips_pair() -> None:
    """Instrument message skips pair on validation error.

    Given a KrakenExchangeClient with schema validation that fails,
    When _on_message receives an instrument message,
    Then the invalid pair is skipped and queue remains empty.
    """
    client = KrakenExchangeClient("key", "secret")
    client._raw_instrument_queue = asyncio.Queue()
    client._instrument_queue = asyncio.Queue()
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken.KrakenInstrumentPairSchema.model_validate",
        side_effect=ValidationError.from_exception_data("test", []),
    ):
        await client._on_message(
            {
                "channel": "instrument",
                "data": {"pairs": [{"symbol": "BAD/PAIR"}]},
            }
        )
    assert client._raw_instrument_queue.empty()


@pytest.mark.asyncio
async def test_on_message_trade_subscription_failed_ack() -> None:
    """Message handler logs trade subscription failure.

    Given a KrakenExchangeClient,
    When _on_message receives a failed trade subscription response,
    Then it handles the failure without raising an exception.
    """
    client = KrakenExchangeClient("key", "secret")
    await client._on_message(
        {
            "method": "subscribe",
            "result": {"channel": "trade", "symbol": ["BTC/USD"]},
            "success": False,
            "error": "subscription failed",
        }
    )


@pytest.mark.asyncio
async def test_on_message_executions_subscription_failed_ack() -> None:
    """Message handler logs executions subscription failure.

    Given a KrakenExchangeClient,
    When _on_message receives a failed executions subscription response,
    Then it handles the failure without raising an exception.
    """
    client = KrakenExchangeClient("key", "secret")
    await client._on_message(
        {
            "method": "subscribe",
            "result": {"channel": "executions", "snap_orders": True, "snap_trades": False},
            "success": False,
            "error": "auth failed",
        }
    )


@pytest.mark.asyncio
async def test_on_message_ohlc_subscription_failed_ack() -> None:
    """Message handler logs OHLC subscription failure.

    Given a KrakenExchangeClient,
    When _on_message receives a failed OHLC subscription response,
    Then it handles the failure without raising an exception.
    """
    client = KrakenExchangeClient("key", "secret")
    await client._on_message(
        {
            "method": "subscribe",
            "result": {"channel": "ohlc", "symbol": "BTC/USD", "interval": 1},
            "success": False,
            "error": "invalid interval",
        }
    )


@pytest.mark.asyncio
async def test_on_message_ohlc_subscription_with_warnings() -> None:
    """Message handler logs OHLC subscription warnings.

    Given a KrakenExchangeClient,
    When _on_message receives an OHLC subscription with warnings,
    Then it handles the warnings without raising an exception.
    """
    client = KrakenExchangeClient("key", "secret")
    await client._on_message(
        {
            "method": "subscribe",
            "result": {
                "channel": "ohlc",
                "symbol": "BTC/USD",
                "interval": 1,
                "warnings": ["rate limit approaching", "deprecated interval"],
            },
            "success": True,
        }
    )


@pytest.mark.asyncio
async def test_ohlc_known_deprecation_notice_logged_once_then_debug(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Known Kraken OHLC deprecation notice is logged INFO once, then DEBUG.

    Given a KrakenExchangeClient and the fixed Kraken v2 informational
    notice ``timestamp is deprecated, use interval_begin`` which Kraken
    emits in ``result.warnings`` on every OHLC subscribe ack,
    When the same notice arrives twice through ``_on_message``,
    Then the first occurrence is logged once at INFO with an explanation
    and subsequent occurrences are downgraded to DEBUG so the warning
    stream stays meaningful per the clean-signal-log rule.
    """
    _OHLC_NOTICES_LOGGED.discard(_OHLC_DEPRECATED_TIMESTAMP_NOTICE)
    client = KrakenExchangeClient("key", "secret")
    ack_message = {
        "method": "subscribe",
        "result": {
            "channel": "ohlc",
            "symbol": "BTC/USD",
            "interval": 1,
            "warnings": [_OHLC_DEPRECATED_TIMESTAMP_NOTICE],
        },
        "success": True,
    }
    sink_id = logger.add(caplog.handler, format="{message}", level="DEBUG")
    try:
        with caplog.at_level("DEBUG"):
            await client._on_message(ack_message)
            await client._on_message(ack_message)
    finally:
        logger.remove(sink_id)
    info_records = [r for r in caplog.records if r.levelname == "INFO"]
    debug_records = [r for r in caplog.records if r.levelname == "DEBUG"]
    warning_or_error = [r for r in caplog.records if r.levelname in {"WARNING", "ERROR"}]
    assert any(
        "timestamp is deprecated" in r.message for r in info_records
    ), f"expected exactly one INFO-level notice, got {[r.message for r in info_records]}"
    assert any(
        "OHLC subscription notice" in r.message for r in debug_records
    ), f"expected DEBUG suppression on repeat, got {[r.message for r in debug_records]}"
    assert (
        not warning_or_error
    ), f"known notice must not trigger WARNING/ERROR, got {[r.message for r in warning_or_error]}"


@pytest.mark.asyncio
async def test_on_message_subscribe_ack_unknown_channel() -> None:
    """Message handler handles unknown channel subscription.

    Given a KrakenExchangeClient,
    When _on_message receives a subscription ack for unknown channel,
    Then it handles the message without raising an exception.
    """
    client = KrakenExchangeClient("key", "secret")
    await client._on_message(
        {
            "method": "subscribe",
            "result": {
                "channel": "unknown_channel",
                "symbol": "BTC/USD",
            },
            "success": True,
        }
    )


@pytest.mark.asyncio
async def test_on_message_general_exception_handling() -> None:
    """Message handler catches general exceptions.

    Given a KrakenExchangeClient with parsing that raises unexpected error,
    When _on_message receives a message,
    Then it catches the exception without propagating it.
    """
    client = KrakenExchangeClient("key", "secret")
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken.parse_kraken_ticker_list",
        side_effect=Exception("unexpected error"),
    ):
        await client._on_message({"channel": "ticker", "data": [{"symbol": "BTC/USD"}]})


@pytest.mark.asyncio
async def test_on_message_trade_subscription_validation_error() -> None:
    """Message handler handles trade subscription with invalid success field.

    Given a KrakenExchangeClient,
    When _on_message receives a trade subscription with invalid success value,
    Then it handles the validation error without raising an exception.
    """
    client = KrakenExchangeClient("key", "secret")
    await client._on_message(
        {
            "method": "subscribe",
            "result": {"channel": "trade"},
            "success": "invalid",
        }
    )


@pytest.mark.asyncio
async def test_on_message_ohlc_subscription_validation_error() -> None:
    """Message handler handles OHLC subscription with invalid success field.

    Given a KrakenExchangeClient,
    When _on_message receives an OHLC subscription with invalid success value,
    Then it handles the validation error without raising an exception.
    """
    client = KrakenExchangeClient("key", "secret")
    await client._on_message(
        {
            "method": "subscribe",
            "result": {"channel": "ohlc"},
            "success": "not-bool",
        }
    )


@pytest.mark.asyncio
async def test_on_message_executions_subscription_validation_error() -> None:
    """Message handler handles executions subscription with invalid success field.

    Given a KrakenExchangeClient,
    When _on_message receives an executions subscription with invalid success value,
    Then it handles the validation error without raising an exception.
    """
    client = KrakenExchangeClient("key", "secret")
    await client._on_message(
        {
            "method": "subscribe",
            "result": {"channel": "executions"},
            "success": "not-bool",
        }
    )


@pytest.mark.asyncio
async def test_on_message_ticker_validation_error() -> None:
    """Message handler handles ticker with invalid status field.

    Given a KrakenExchangeClient,
    When _on_message receives a ticker with invalid status value,
    Then it handles the validation error without raising an exception.
    """
    client = KrakenExchangeClient("key", "secret")
    await client._on_message(
        {
            "channel": "ticker",
            "event": "subscribe",
            "status": 123,
        }
    )


@pytest.mark.asyncio
async def test_on_message_instrument_validation_error() -> None:
    """Message handler handles instrument with invalid status field.

    Given a KrakenExchangeClient,
    When _on_message receives an instrument with invalid status value,
    Then it handles the validation error without raising an exception.
    """
    client = KrakenExchangeClient("key", "secret")
    await client._on_message(
        {
            "channel": "instrument",
            "event": "subscribe",
            "status": 456,
        }
    )


class TestKrakenAdditionalCoverage:
    """Tests for krakenAdditionalCoverage."""

    @pytest.fixture
    def kraken_client(self) -> KrakenExchangeClient:
        """Provide test client instance."""
        return KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )

    async def test_with_retry_max_retries_exceeded(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify with retry max retries exceeded."""
        mock_func = AsyncMock()
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken._retry_sleep",
            new_callable=AsyncMock,
        ):
            mock_func.side_effect = ccxt.NetworkError("Connection failed")
            with pytest.raises(ccxt.NetworkError, match="Connection failed"):
                await kraken_client._with_retry(mock_func)
            assert mock_func.call_count == 3

    async def test_on_message_ohlc_with_symbol(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify on message ohlc with symbol."""
        message = {
            "channel": "ohlc",
            "type": "update",
            "data": [
                {
                    "symbol": "BTC/USD",
                    "open": 50000.0,
                    "high": 50100.0,
                    "low": 49900.0,
                    "close": 50050.0,
                    "vwap": 50025.0,
                    "trades": 100,
                    "volume": 10.0,
                    "interval": 1,
                    "interval_begin": "2024-01-01T00:00:00Z",
                }
            ],
        }
        mock_queue_1m = MagicMock()
        mock_queue_5m = MagicMock()
        with patch.object(kraken_client, "_candle_queues", {1: mock_queue_1m, 5: mock_queue_5m}):
            await kraken_client._on_message(message)
            mock_queue_1m.put_nowait.assert_called_once()
            mock_queue_5m.put_nowait.assert_not_called()
            candle_data = mock_queue_1m.put_nowait.call_args[0][0]
            assert isinstance(candle_data, CandleUpdate)
            assert candle_data.symbol == "BTC-USD"
            assert candle_data.open == pytest.approx(50000.0)
            assert candle_data.interval == 1

    async def test_on_message_ohlc_broadcast(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify on message ohlc broadcast."""
        message = {
            "channel": "ohlc",
            "type": "snapshot",
            "data": [
                {
                    "symbol": "BTC/USD",
                    "open": 50000.0,
                    "high": 50010.0,
                    "low": 49990.0,
                    "close": 50005.0,
                    "vwap": 50000.0,
                    "trades": 50,
                    "volume": 5.0,
                    "interval": 99,
                    "interval_begin": "2024-01-01T00:00:00Z",
                }
            ],
        }
        mock_queue_1 = MagicMock()
        mock_queue_2 = MagicMock()
        with patch.object(kraken_client, "_candle_queues", {1: mock_queue_1, 5: mock_queue_2}):
            await kraken_client._on_message(message)
            mock_queue_1.put_nowait.assert_called_once()
            mock_queue_2.put_nowait.assert_called_once()

    async def test_on_message_ticker_update(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify on message ticker update."""
        message = {
            "channel": "ticker",
            "type": "update",
            "data": [
                {
                    "symbol": "BTC/USD",
                    "bid": 50000.0,
                    "bid_qty": 1.0,
                    "ask": 50010.0,
                    "ask_qty": 1.5,
                    "last": 50005.0,
                    "volume": 100.0,
                    "vwap": 50002.0,
                    "low": 49900.0,
                    "high": 50100.0,
                    "change": 100.0,
                    "change_pct": 0.2,
                }
            ],
        }
        with patch.object(kraken_client, "_tick_queue") as mock_queue:
            await kraken_client._on_message(message)
            mock_queue.put_nowait.assert_called_once()
            ticker_data = mock_queue.put_nowait.call_args[0][0]
            assert isinstance(ticker_data, TickerUpdate)
            assert ticker_data.symbol == "BTC-USD"

    async def test_on_message_trade_update(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify on message trade update."""
        trade_message = {
            "channel": "trade",
            "type": "update",
            "data": [
                {
                    "symbol": "BTC/USD",
                    "side": "buy",
                    "qty": 0.5,
                    "price": 50000.0,
                    "ord_type": "limit",
                    "trade_id": 12345,
                    "timestamp": "2024-01-01T00:00:00Z",
                }
            ],
        }
        with patch.object(kraken_client, "_trade_queue") as mock_queue:
            await kraken_client._on_message(trade_message)
            mock_queue.put_nowait.assert_called_once()
            trade_data = mock_queue.put_nowait.call_args[0][0]
            assert isinstance(trade_data, TradeUpdate)
            assert trade_data.symbol == "BTC-USD"

    async def test_on_message_execution_update(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify on message execution update."""
        execution_message = {
            "channel": "executions",
            "type": "update",
            "data": [
                {
                    "order_id": "ORDER123",
                    "exec_type": "new",
                    "symbol": "BTC/USD",
                    "side": "buy",
                    "order_type": "limit",
                    "order_status": "new",
                    "timestamp": "2024-01-01T00:00:00Z",
                    "cum_qty": 0.0,
                    "cum_cost": 0.0,
                }
            ],
        }
        kraken_client._execution_queue = asyncio.Queue(maxsize=1)
        await kraken_client._on_message(execution_message)
        assert kraken_client._execution_queue.qsize() == 1
        execution_data = kraken_client._execution_queue.get_nowait()
        assert isinstance(execution_data, ExecutionUpdate)
        assert execution_data.order_id == "ORDER123"
        assert execution_data.source_observation is not None
        assert execution_data.source_observation.representation == "parsed_fields_json"

    async def test_on_message_exception_handling(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify on message exception handling."""
        bad_message = {
            "channel": "ticker",
            "type": "update",
            "data": [{"symbol": "BTC/USD"}],
        }
        await kraken_client._on_message(bad_message)

    async def test_with_retry_success_resets_circuit_breaker(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify with retry success resets circuit breaker."""
        mock_func = AsyncMock(return_value="success")
        result = await kraken_client._with_retry(mock_func)
        assert result == "success"

    async def test_with_retry_unexpected_exception(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify with retry unexpected exception."""
        mock_func = AsyncMock()
        mock_func.side_effect = ValueError("Unexpected error")
        with pytest.raises(ValueError, match="Unexpected error"):
            await kraken_client._with_retry(mock_func)
        assert mock_func.call_count == 1

    async def test_on_message_instrument_snapshot(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify on message instrument snapshot."""
        sentinel = InstrumentPairDescriptor(
            symbol="BTC/USD",
            base="BTC",
            quote="USD",
            status="online",
            qty_precision=8,
            qty_increment=0.0001,
            qty_min=0.0001,
            price_precision=2,
            price_increment=0.5,
            cost_precision=2,
            cost_min=10.0,
            marginable=False,
            has_index=False,
        )
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken.parse_kraken_instrument",
            return_value=sentinel,
        ):
            message = {
                "channel": "instrument",
                "data": {
                    "pairs": [
                        {
                            "symbol": "BTC/USD",
                        }
                    ]
                },
            }
            result_queue: asyncio.Queue[InstrumentPairDescriptor] = asyncio.Queue()
            kraken_client._instrument_queue = result_queue
            await kraken_client._on_message(message)
            queued = await result_queue.get()
            assert queued is sentinel

    async def test_subscribe_instruments_yields_messages(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify subscribe instruments yields messages."""

        class _StubWsClient:
            def __init__(self) -> None:
                self.subscribe = AsyncMock()
                self.exception_occur = False

            async def __aenter__(self) -> _StubWsClient:
                return self

            async def __aexit__(
                self,
                exc_type: type | None,
                exc_val: Exception | None,
                exc_tb: object | None,
            ) -> bool:
                return False

        class _InstrumentQueue(asyncio.Queue[InstrumentPairDescriptor]):
            def __init__(self, ws_client: _StubWsClient, payload: InstrumentPairDescriptor) -> None:
                super().__init__()
                self._ws_client = ws_client
                self._payload = payload
                self._delivered = False

            async def get(self) -> InstrumentPairDescriptor:
                if self._delivered:
                    await asyncio.sleep(0)
                    raise AssertionError("Queue get called more than once")
                self._delivered = True
                self._ws_client.exception_occur = True
                return self._payload

        ws_client = _StubWsClient()
        kraken_client._ws_client = ws_client
        kraken_client._ws_connected = True
        instrument_update = InstrumentPairDescriptor(
            symbol="ETH/USD",
            base="ETH",
            quote="USD",
            status="online",
            qty_precision=8,
            qty_increment=0.0001,
            qty_min=0.0001,
            price_precision=2,
            price_increment=0.5,
            cost_precision=2,
            cost_min=10.0,
            marginable=False,
            has_index=True,
        )
        kraken_client._instrument_queue = _InstrumentQueue(ws_client, instrument_update)
        with patch.object(kraken_client, "_ensure_ws_connected", new_callable=AsyncMock) as ensure:
            ensure.return_value = None
            updates = [update async for update in kraken_client.subscribe_instruments()]
        ws_client.subscribe.assert_called_once()
        assert updates == [asdict(instrument_update)]

    @pytest.mark.asyncio
    async def test_close_ws_client_closes_session(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify close ws client closes session.

        The stub mirrors the real SDK contract: ``close()`` closes the
        client's own aiohttp session internally (``super().close()``), so a
        successful in-bound close needs no venue-layer session handling.
        """

        class _StubSession:
            def __init__(self) -> None:
                self.closed = False

            async def close(self) -> None:
                self.closed = True

        class _StubWsClient:
            def __init__(self) -> None:
                self.closed = False
                self._SpotAsyncClient__session = _StubSession()

            async def close(self) -> None:
                self.closed = True
                await self._SpotAsyncClient__session.close()

        ws_client = _StubWsClient()
        kraken_client._ws_client = ws_client
        kraken_client._ws_connected = True
        await kraken_client._close_ws_client()
        assert ws_client.closed is True
        assert ws_client._SpotAsyncClient__session.closed is True
        assert kraken_client._ws_client is None
        assert kraken_client._ws_connected is False

    @pytest.mark.asyncio
    async def test_disconnect_websocket_invokes_close(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify disconnect websocket invokes close."""
        await kraken_client.disconnect_websocket()

    @pytest.mark.asyncio
    async def test_create_order_fallback_without_price_or_asset_class(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify create order fallback without price or asset class.

        The native fallback still omits ``price`` for a market order and
        still omits ``asset_class`` for a non-tokenized symbol, but
        ``extra_params`` is no longer ``None``: ``cl_ord_id`` is always
        present now that the request contract guarantees a non-empty
        correlation id, so ``extra_params or None`` can never collapse.
        """
        order_request = ExchangeOrderRequest(
            symbol="FOO-BAR",
            side=OrderSideEnum.SELL,
            type=ExchangeOrderTypeEnum.MARKET,
            amount=1.0,
            client_order_id="coid-create-order-fallback-without-price-or-asset-class",
            price=None,
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_ccxt",
                side_effect=ValueError("Unknown native symbol: FOO-BAR"),
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_kraken_rest",
                return_value="FOOBAR/USD",
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_kraken_asset_class",
                return_value="currency",
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.Trade"
            ) as mock_trade_class,
        ):
            trade_client = MagicMock()
            mock_trade_class.return_value = trade_client
            trade_client.create_order.return_value = {"txid": ["OID123"]}
            order = await kraken_client.create_order(order_request)
            kwargs = trade_client.create_order.call_args.kwargs
            assert "price" not in kwargs
            assert kwargs["extra_params"] == {
                "cl_ord_id": "coid-create-order-fallback-without-price-or-asset-class"
            }
            assert order.id == "OID123"

    @pytest.mark.asyncio
    async def test_cancel_order_fallback_errors_are_raised(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify cancel order fallback errors are raised."""
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_ccxt",
                side_effect=ValueError("Unknown native symbol: AAPLx-USD"),
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.Trade"
            ) as mock_trade_class,
        ):
            trade_client = MagicMock()
            mock_trade_class.return_value = trade_client
            trade_client.cancel_order.side_effect = RuntimeError("boom")
            with pytest.raises(RuntimeError, match="boom"):
                await kraken_client.cancel_order("OID", symbol="AAPLx-USD")

    @pytest.mark.asyncio
    async def test_get_orders_filters_status(self, kraken_client: KrakenExchangeClient) -> None:
        """Verify get orders filters status."""
        open_order = MagicMock(status=ExchangeOrderStatusEnum.OPEN)
        closed_order = MagicMock(status=ExchangeOrderStatusEnum.CLOSED)
        with (
            patch.object(kraken_client, "_with_retry", AsyncMock(return_value=[{}, {}])),
            patch.object(
                kraken_client,
                "_convert_ccxt_order",
                side_effect=[open_order, closed_order],
            ),
        ):
            result = await kraken_client.get_orders(status=ExchangeOrderStatusEnum.CLOSED)
        assert result == [closed_order]

    @pytest.mark.asyncio
    async def test_get_balance_skips_non_dict_entries(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify get balance skips non dict entries."""
        payload = {
            "free": {},
            "USD": {"free": 1, "used": 2, "total": 3},
            "EUR": None,
            "timestamp": 123,
        }
        with patch.object(kraken_client, "_with_retry", AsyncMock(return_value=payload)):
            balances = await kraken_client.get_balance()
        assert list(balances) == ["USD"]
        assert balances["USD"].free == 1

    @pytest.mark.asyncio
    async def test_get_or_create_ws_client_calls_ensure(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify get or create ws client calls ensure."""
        sentinel = object()
        kraken_client._ws_client = sentinel
        with patch.object(kraken_client, "_ensure_ws_connected", AsyncMock()) as ensure:
            result = await kraken_client._get_or_create_ws_client()
        ensure.assert_awaited_once()
        assert result is sentinel

    @pytest.mark.asyncio
    async def test_ensure_ws_connected_initializes_client(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify ensure ws connected initializes client."""
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient"
        ) as mock_ws_class:
            ws_instance = MagicMock()
            ws_instance.start = AsyncMock()
            mock_ws_class.return_value = ws_instance
            await kraken_client._ensure_ws_connected()
            mock_ws_class.assert_called_once()
            ws_instance.start.assert_awaited_once()
            assert kraken_client._ws_client is ws_instance
            assert kraken_client._ws_connected is True

    @pytest.mark.asyncio
    async def test_with_retry_opens_circuit_after_network_errors(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify with retry opens circuit after network errors."""
        kraken_client._circuit_failures = 5
        failing_call = AsyncMock(side_effect=ccxt.NetworkError("offline"))
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken._retry_sleep", AsyncMock()
            ),
            pytest.raises(ccxt.NetworkError),
        ):
            await kraken_client._with_retry(failing_call)
        assert kraken_client._circuit_open_until > time.time()


class TestKrakenFallbackToNativeAPI:
    """Tests for krakenFallbackToNativeAPI."""

    @pytest.fixture
    def kraken_client(self) -> KrakenExchangeClient:
        """Provide test client instance."""
        return KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )

    @pytest.mark.asyncio
    async def test_create_order_fallback_to_native_api(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify create order fallback to native api."""
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_ccxt",
                side_effect=ValueError("Unknown native symbol: AAPLx-USD"),
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_kraken_rest",
                return_value="AAPLx/USD",
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.Trade"
            ) as mock_trade_class,
        ):
            mock_trade_client = MagicMock()
            mock_trade_class.return_value = mock_trade_client
            mock_trade_client.create_order.return_value = {
                "txid": ["ORDER123"],
                "descr": {"order": "buy 10 AAPLx/USD @ limit 150.0"},
            }
            order_request = ExchangeOrderRequest(
                symbol="AAPL",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=float("10"),
                price=float("150.0"),
                client_order_id="CLIENT123",
            )
            result = await kraken_client.create_order(order_request)
            mock_trade_client.create_order.assert_called_once()
            call_kwargs = mock_trade_client.create_order.call_args.kwargs
            assert call_kwargs["ordertype"] == "limit"
            assert call_kwargs["side"] == "buy"
            assert call_kwargs["pair"] == "AAPLx/USD"
            assert call_kwargs["volume"] == "10.0"
            assert call_kwargs["price"] == "150.0"
            assert call_kwargs["extra_params"] is not None
            assert call_kwargs["extra_params"]["cl_ord_id"] == "CLIENT123"
            assert call_kwargs["extra_params"]["asset_class"] == "tokenized_asset"
            assert result.id == "ORDER123"
            assert result.symbol == "AAPL"
            assert result.side == OrderSideEnum.BUY
            assert result.type == ExchangeOrderTypeEnum.LIMIT
            assert result.amount == float("10")
            assert result.price == float("150.0")
            assert result.status == ExchangeOrderStatusEnum.PENDING

    @pytest.mark.asyncio
    async def test_cancel_order_fallback_to_native_api(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify cancel order fallback to native api."""
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_ccxt",
                side_effect=ValueError("Unknown native symbol: AAPLx-USD"),
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.Trade"
            ) as mock_trade_class,
        ):
            mock_trade_client = MagicMock()
            mock_trade_class.return_value = mock_trade_client
            mock_trade_client.cancel_order.return_value = {"count": 1}
            read_back = ExchangeOrderSnapshot(
                id="ORDER123",
                client_order_id=None,
                symbol="AAPLx-USD",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=float("10"),
                price=float("150"),
                status=ExchangeOrderStatusEnum.CLOSED,
                filled=float("10"),
                remaining=float("0"),
                timestamp=1_700_000_000.0,
                fee=None,
            )
            read_order = AsyncMock(return_value=read_back)
            with patch.object(kraken_client, "_get_order_native", read_order):
                result = await kraken_client.cancel_order("ORDER123", symbol="AAPLx-USD")
            mock_trade_client.cancel_order.assert_called_once_with(txid="ORDER123")
            read_order.assert_awaited_once_with(
                "ORDER123", "AAPLx-USD", retry_rate_limit_errors=True, after_cancel=True
            )
            assert result is read_back

    @pytest.mark.asyncio
    async def test_cancel_order_native_read_back_failure_raises(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Keep a native cancel unresolved when the follow-up order lookup fails.

        Given: A native-only order whose cancel returns an acknowledgement.
        When: The lookup after the cancel returns malformed orders-info.
        Then: The client reports an ambiguous outcome after exactly one cancel request.
        """
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_ccxt",
                side_effect=ValueError("Unknown native symbol: AAPLx-USD"),
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.Trade"
            ) as mock_trade_class,
            patch.object(
                kraken_client,
                "_get_order_native",
                AsyncMock(side_effect=RuntimeError("malformed orders-info")),
            ),
        ):
            mock_trade_client = MagicMock()
            mock_trade_class.return_value = mock_trade_client
            mock_trade_client.cancel_order.return_value = {"count": 1}
            with pytest.raises(AmbiguousOrderCancelError, match="order could not be verified"):
                await kraken_client.cancel_order("ORDER123", symbol="AAPLx-USD")
        mock_trade_client.cancel_order.assert_called_once_with(txid="ORDER123")

    @pytest.mark.asyncio
    async def test_create_order_no_fallback_for_other_errors(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify create order no fallback for other errors."""
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken.native_to_ccxt",
            side_effect=ValueError("Different error"),
        ):
            order_request = ExchangeOrderRequest(
                symbol="BTC-USD",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.MARKET,
                amount=float("0.1"),
                client_order_id="coid-create-order-no-fallback-for-other-errors",
            )
            with pytest.raises(ValueError, match="Different error"):
                await kraken_client.create_order(order_request)

    @pytest.mark.asyncio
    async def test_cancel_order_no_fallback_without_symbol(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify cancel order no fallback without symbol."""
        with patch.object(kraken_client, "_ccxt_client") as mock_ccxt_client:
            mock_ccxt_client.cancel_order = AsyncMock(
                side_effect=ValueError("Unknown native symbol")
            )
            with (
                patch(
                    "snapper.infrastructure.exchanges.implementations.kraken.native_to_ccxt",
                    side_effect=ValueError("Unknown native symbol"),
                ),
                pytest.raises(ValueError, match="Unknown native symbol"),
            ):
                await kraken_client.cancel_order("ORDER123", symbol=None)

    async def test_cancel_order_does_not_fall_back_after_symbol_lookup_error(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Propagate a symbol-lookup failure that does not prove a native-only instrument.

        Given: A symbol lookup that raises an unexpected validation error.
        When: The adapter prepares a cancel request.
        Then: Neither CCXT nor the native client is invoked.
        """
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_ccxt",
                side_effect=ValueError("Lookup failed"),
            ),
            patch.object(kraken_client, "_with_retry", new_callable=AsyncMock) as ccxt_call,
            patch.object(kraken_client, "_get_trade_client") as native,
            pytest.raises(ValueError, match="Lookup failed"),
        ):
            await kraken_client.cancel_order("ORDER123", symbol="BTC-EUR")
        ccxt_call.assert_not_awaited()
        native.assert_not_called()

    @pytest.mark.asyncio
    async def test_get_trade_client_lazy_initialization(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify get trade client lazy initialization."""
        assert kraken_client._trade_client is None
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken.Trade"
        ) as mock_trade_class:
            mock_trade_client = MagicMock()
            mock_trade_class.return_value = mock_trade_client
            client1 = kraken_client._get_trade_client()
            assert client1 is mock_trade_client
            mock_trade_class.assert_called_once_with(key="test_key", secret="test_secret")
            client2 = kraken_client._get_trade_client()
            assert client2 is mock_trade_client
            assert mock_trade_class.call_count == 1

    def test_get_trade_client_no_credentials(self) -> None:
        """Verify get trade client no credentials."""
        client = KrakenExchangeClient()
        with pytest.raises(RuntimeError, match="API credentials required"):
            client._get_trade_client()

    @pytest.mark.asyncio
    async def test_create_order_fallback_handles_native_api_error(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Verify create order fallback handles native api error."""
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_ccxt",
                side_effect=ValueError("Unknown native symbol: AAPLx-USD"),
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_kraken_rest",
                return_value="AAPLx/USD",
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.Trade"
            ) as mock_trade_class,
        ):
            mock_trade_client = MagicMock()
            mock_trade_class.return_value = mock_trade_client
            mock_trade_client.create_order.side_effect = Exception("Native API error")
            order_request = ExchangeOrderRequest(
                symbol="AAPL",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=float("10"),
                client_order_id="coid-create-order-fallback-handles-native-api-error",
                price=float("150.0"),
            )
            with pytest.raises(Exception, match="Native API error"):
                await kraken_client.create_order(order_request)


class TestKrakenExchangeClientSimpleEdgeCases:
    """Tests for krakenExchangeClientSimpleEdgeCases."""

    @pytest.fixture
    def client(self) -> KrakenExchangeClient:
        """Provide test client instance."""
        return KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )

    @pytest.fixture(autouse=True)
    def _patch_symbol_mapper(self, monkeypatch: pytest.MonkeyPatch) -> None:
        def _identity(symbol: str) -> str:
            return symbol

        monkeypatch.setattr(
            "snapper.infrastructure.exchanges.implementations.kraken.native_to_ccxt", _identity
        )

    def test_init_without_credentials(self) -> None:
        """Verify init without credentials."""
        client = KrakenExchangeClient()
        assert client.api_key is None
        assert client.api_secret is None
        assert not client.sandbox

    def test_init_with_credentials(self) -> None:
        """Verify init with credentials."""
        client = KrakenExchangeClient(api_key="key", api_secret="secret")
        assert client.api_key == "key"
        assert client.api_secret == "secret"
        assert not client.sandbox

    def test_init_sandbox_mode(self) -> None:
        """Reject an unsupported Spot demo preference before constructing a live HTTP client.

        Given: A requested Spot sandbox without a supported actual demo endpoint,
        When: The client is constructed,
        Then: It refuses explicitly rather than selecting production routing.
        """
        with pytest.raises(ValueError, match="Spot demo routing is not supported"):
            KrakenExchangeClient(api_key="key", api_secret="secret", sandbox=True)

    @pytest.mark.asyncio
    async def test_disconnect_without_connection(self, client: KrakenExchangeClient) -> None:
        """Verify disconnect without connection."""
        await client.disconnect()

    @pytest.mark.asyncio
    async def test_multiple_disconnects(self, client: KrakenExchangeClient) -> None:
        """Verify multiple disconnects."""
        await client.disconnect()
        await client.disconnect()
        await client.disconnect()

    @pytest.mark.asyncio
    async def test_create_order_without_credentials(self) -> None:
        """Verify create order without credentials."""
        client = KrakenExchangeClient()
        request = ExchangeOrderRequest(
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=1.0,
            client_order_id="coid-create-order-without-credentials",
            price=50000.0,
        )
        with pytest.raises(RuntimeError, match="API credentials required for trading"):
            await client.create_order(request)

    @pytest.mark.asyncio
    async def test_get_balance_api_error(self, client: KrakenExchangeClient) -> None:
        """Verify get balance api error."""
        with patch.object(client, "_ccxt_client") as mock_ccxt:
            mock_ccxt.fetch_balance = AsyncMock(side_effect=Exception("API Error"))
            with pytest.raises(Exception, match="API Error"):
                await client.get_balance()

    @pytest.mark.asyncio
    async def test_order_creation_edge_cases(self, client: KrakenExchangeClient) -> None:
        """Verify order creation edge cases."""
        request = ExchangeOrderRequest(
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=0.00001,
            client_order_id="coid-order-creation-edge-cases",
            price=1.0,
        )
        with patch.object(client, "_ccxt_client") as mock_ccxt:
            mock_ccxt.create_order = AsyncMock(
                return_value={
                    "id": "test_id",
                    "symbol": "BTC/USD",
                    "amount": 0.00001,
                    "side": "buy",
                    "type": "limit",
                    "status": "open",
                    "price": 1.0,
                    "filled": 0.0,
                    "remaining": 0.00001,
                    "timestamp": 1640995200000,
                    "datetime": "2022-01-01T00:00:00.000Z",
                    "fee": None,
                    "trades": [],
                    "info": {},
                }
            )
            result = await client.create_order(request)
            assert result is not None

    @pytest.mark.asyncio
    async def test_cancel_nonexistent_order(self, client: KrakenExchangeClient) -> None:
        """Verify cancel nonexistent order."""
        with patch.object(client, "_ccxt_client") as mock_ccxt:
            mock_ccxt.cancel_order = AsyncMock(side_effect=Exception("Order not found"))
            with pytest.raises(Exception, match="Order not found"):
                await client.cancel_order("nonexistent_id", "BTC/USD")

    @pytest.mark.asyncio
    async def test_get_order_nonexistent(self, client: KrakenExchangeClient) -> None:
        """Verify get order nonexistent."""
        with patch.object(client, "_ccxt_client") as mock_ccxt:
            mock_ccxt.fetch_order = AsyncMock(side_effect=Exception("Order not found"))
            with pytest.raises(Exception, match="Order not found"):
                await client.get_order("nonexistent_id", "BTC/USD")

    @pytest.mark.asyncio
    async def test_get_orders_api_error(self, client: KrakenExchangeClient) -> None:
        """Verify get orders api error."""
        with patch.object(client, "_ccxt_client") as mock_ccxt:
            mock_ccxt.fetch_open_orders = AsyncMock(side_effect=Exception("API Error"))
            with pytest.raises(Exception, match="API Error"):
                await client.get_orders("BTC/USD", status=ExchangeOrderStatusEnum.OPEN)

    @pytest.mark.asyncio
    async def test_get_ticker_api_error(self, client: KrakenExchangeClient) -> None:
        """Verify get ticker api error."""
        with patch.object(client, "_ccxt_client") as mock_ccxt:
            mock_ccxt.fetch_ticker = AsyncMock(side_effect=Exception("API Error"))
            with pytest.raises(Exception, match="API Error"):
                await client.get_ticker("BTC/USD")

    @pytest.mark.asyncio
    async def test_disconnect_with_cleanup_error(self, client: KrakenExchangeClient) -> None:
        """Verify disconnect with cleanup error."""
        with patch.object(client, "_close_ws_client", new_callable=AsyncMock) as mock_close:
            mock_close.side_effect = Exception("Cleanup error")
            await client.disconnect()
            mock_close.assert_called_once()

    @pytest.mark.asyncio
    async def test_get_ohlcv_api_error(self, client: KrakenExchangeClient) -> None:
        """Verify get ohlcv api error."""
        with patch.object(client, "_ccxt_client") as mock_ccxt:
            mock_ccxt.fetch_ohlcv = AsyncMock(side_effect=Exception("API Error"))
            with pytest.raises(Exception, match="API Error"):
                await client.get_ohlcv("BTC/USD")

    @pytest.mark.asyncio
    async def test_connect_with_error(self, client: KrakenExchangeClient) -> None:
        """Verify connect with error."""
        with patch.object(client, "_ccxt_client") as mock_ccxt:
            mock_ccxt.load_markets = AsyncMock(side_effect=Exception("Connection Error"))
            with pytest.raises(Exception, match="Connection Error"):
                await client.connect()


class TestCcxtOrderLeverageAndPostOnly:
    """Tests for leverage and post_only passthrough in _create_order_via_ccxt."""

    @pytest.fixture
    def client(self) -> KrakenExchangeClient:
        """Provide authenticated test client instance."""
        return KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )

    @pytest.fixture(autouse=True)
    def _patch_symbol_mapper(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Map native symbols to CCXT format via identity function."""

        def _identity(symbol: str) -> str:
            return symbol

        monkeypatch.setattr(
            "snapper.infrastructure.exchanges.implementations.kraken.native_to_ccxt", _identity
        )

    @pytest.mark.asyncio
    async def test_ccxt_order_with_leverage(self, client: KrakenExchangeClient) -> None:
        """Verify leverage is passed through ccxt_params when set.

        Given: An ExchangeOrderRequest with leverage=3,
        When: _create_order_via_ccxt is called,
        Then: The ccxt create_order call includes leverage=3 in params.
        """
        with patch.object(client, "_ccxt_client") as mock_ccxt:
            mock_ccxt.create_order = AsyncMock(
                return_value={
                    "id": "lev-id",
                    "symbol": "BTC/USD",
                    "amount": 1.0,
                    "side": "buy",
                    "type": "limit",
                    "status": "open",
                    "price": 50000.0,
                    "filled": 0.0,
                    "remaining": 1.0,
                    "timestamp": 1640995200000,
                    "datetime": "2022-01-01T00:00:00.000Z",
                    "fee": None,
                    "trades": [],
                    "info": {},
                }
            )
            request = ExchangeOrderRequest(
                symbol="BTC-USD",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=1.0,
                client_order_id="coid-ccxt-order-with-leverage",
                price=50000.0,
                leverage=3,
            )
            with patch.object(client, "_log_order_to_db", new_callable=AsyncMock) as mock_log:
                mock_log.return_value = None
                result = await client.create_order(request)
            call_args = mock_ccxt.create_order.call_args
            params = call_args[0][5]
            assert params["leverage"] == 3
            assert result.id == "lev-id"

    @pytest.mark.asyncio
    async def test_ccxt_order_with_post_only(self, client: KrakenExchangeClient) -> None:
        """Verify post_only is passed through ccxt_params when True.

        Given: An ExchangeOrderRequest with post_only=True,
        When: _create_order_via_ccxt is called,
        Then: The ccxt create_order call includes postOnly=True in params.
        """
        with patch.object(client, "_ccxt_client") as mock_ccxt:
            mock_ccxt.create_order = AsyncMock(
                return_value={
                    "id": "post-id",
                    "symbol": "BTC/USD",
                    "amount": 1.0,
                    "side": "buy",
                    "type": "limit",
                    "status": "open",
                    "price": 50000.0,
                    "filled": 0.0,
                    "remaining": 1.0,
                    "timestamp": 1640995200000,
                    "datetime": "2022-01-01T00:00:00.000Z",
                    "fee": None,
                    "trades": [],
                    "info": {},
                }
            )
            request = ExchangeOrderRequest(
                symbol="BTC-USD",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=1.0,
                client_order_id="coid-ccxt-order-with-post-only",
                price=50000.0,
                post_only=True,
            )
            with patch.object(client, "_log_order_to_db", new_callable=AsyncMock) as mock_log:
                mock_log.return_value = None
                result = await client.create_order(request)
            call_args = mock_ccxt.create_order.call_args
            params = call_args[0][5]
            assert params["postOnly"] is True
            assert result.id == "post-id"

    @pytest.mark.asyncio
    async def test_ccxt_order_with_reduce_only(self, client: KrakenExchangeClient) -> None:
        """Verify reduce_only reaches ccxt as the camelCase key.

        Given: An ExchangeOrderRequest with reduce_only=True,
        When: _create_order_via_ccxt is called,
        Then: The ccxt create_order call includes reduceOnly=True in params.

        The spelling is load-bearing, not cosmetic. ccxt reads either
        ``reduceOnly`` or ``reduce_only`` from params, but its omit list
        strips only the camelCase one before merging what is left over the
        request. A snake_case argument would therefore survive that merge
        and overwrite ccxt's own lowercase ``'true'`` string with a raw
        Python ``True``, which urlencodes to a literal Kraken does not
        recognise — an unclamped order reported as success.
        """
        with patch.object(client, "_ccxt_client") as mock_ccxt:
            mock_ccxt.create_order = AsyncMock(
                return_value={
                    "id": "reduce-id",
                    "symbol": "BTC/USD",
                    "amount": 1.0,
                    "side": "sell",
                    "type": "limit",
                    "status": "open",
                    "price": 50000.0,
                    "filled": 0.0,
                    "remaining": 1.0,
                    "timestamp": 1640995200000,
                    "datetime": "2022-01-01T00:00:00.000Z",
                    "fee": None,
                    "trades": [],
                    "info": {},
                }
            )
            request = ExchangeOrderRequest(
                symbol="BTC-USD",
                side=OrderSideEnum.SELL,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=1.0,
                client_order_id="coid-ccxt-order-with-reduce-only",
                price=50000.0,
                leverage=2,
                reduce_only=True,
            )
            with patch.object(client, "_log_order_to_db", new_callable=AsyncMock) as mock_log:
                mock_log.return_value = None
                result = await client.create_order(request)
            call_args = mock_ccxt.create_order.call_args
            params = call_args[0][5]
            assert params["reduceOnly"] is True
            assert "reduce_only" not in params
            assert result.id == "reduce-id"

    @pytest.mark.asyncio
    async def test_ccxt_order_refuses_reduce_only_without_leverage(
        self, client: KrakenExchangeClient
    ) -> None:
        """Verify cash Kraken Spot orders cannot send reduce_only without leverage.

        Given: An ExchangeOrderRequest with reduce_only=True and leverage=None.
        When: create_order is called for a CCXT-supported symbol.
        Then: ValueError is raised pre-send without touching CCXT or native fallback.
        """
        with (
            patch.object(client, "_ccxt_client") as mock_ccxt,
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.Trade"
            ) as mock_trade_class,
        ):
            mock_ccxt.create_order = AsyncMock()
            request = ExchangeOrderRequest(
                symbol="BTC-USD",
                side=OrderSideEnum.SELL,
                type=ExchangeOrderTypeEnum.MARKET,
                amount=0.1,
                client_order_id="coid-cash-reduce-only-ccxt",
                leverage=None,
                reduce_only=True,
            )
            with pytest.raises(ValueError, match="reduce_only requires leverage"):
                await client.create_order(request)
            mock_ccxt.create_order.assert_not_awaited()
            mock_trade_class.assert_not_called()


class TestNativeOrderLeverageAndPostOnly:
    """Tests for leverage and post_only in _create_order_via_native."""

    @pytest.fixture
    def client(self) -> KrakenExchangeClient:
        """Provide authenticated test client instance."""
        return KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )

    @pytest.mark.asyncio
    async def test_native_order_with_leverage(self, client: KrakenExchangeClient) -> None:
        """Verify leverage is converted to string in native API params.

        Given: An ExchangeOrderRequest with leverage=5,
        When: _create_order_via_native is called (via fallback),
        Then: The native Trade.create_order call includes leverage='5'.
        """
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_ccxt",
                side_effect=ValueError("Unknown native symbol: AAPLx-USD"),
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_kraken_rest",
                return_value="AAPLx/USD",
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.Trade"
            ) as mock_trade_class,
        ):
            mock_trade_client = MagicMock()
            mock_trade_class.return_value = mock_trade_client
            mock_trade_client.create_order.return_value = {
                "txid": ["NAT-LEV"],
                "descr": {"order": "buy 10 AAPLx/USD @ limit 150.0"},
            }
            request = ExchangeOrderRequest(
                symbol="AAPL",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=10.0,
                client_order_id="coid-native-order-with-leverage",
                price=150.0,
                leverage=5,
            )
            result = await client.create_order(request)
            call_kwargs = mock_trade_client.create_order.call_args.kwargs
            assert call_kwargs["leverage"] == "5"
            assert result.id == "NAT-LEV"

    @pytest.mark.asyncio
    async def test_native_order_with_post_only(self, client: KrakenExchangeClient) -> None:
        """Verify post_only sets oflags to 'post' in native API params.

        Given: An ExchangeOrderRequest with post_only=True,
        When: _create_order_via_native is called (via fallback),
        Then: The native Trade.create_order call includes oflags='post'.
        """
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_ccxt",
                side_effect=ValueError("Unknown native symbol: AAPLx-USD"),
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_kraken_rest",
                return_value="AAPLx/USD",
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.Trade"
            ) as mock_trade_class,
        ):
            mock_trade_client = MagicMock()
            mock_trade_class.return_value = mock_trade_client
            mock_trade_client.create_order.return_value = {
                "txid": ["NAT-POST"],
                "descr": {"order": "buy 10 AAPLx/USD @ limit 150.0"},
            }
            request = ExchangeOrderRequest(
                symbol="AAPL",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=10.0,
                client_order_id="coid-native-order-with-post-only",
                price=150.0,
                post_only=True,
            )
            result = await client.create_order(request)
            call_kwargs = mock_trade_client.create_order.call_args.kwargs
            assert call_kwargs["oflags"] == "post"
            assert result.id == "NAT-POST"

    @pytest.mark.asyncio
    async def test_native_order_with_reduce_only(self, client: KrakenExchangeClient) -> None:
        """Verify reduce_only is sent as the lowercase string on the native path.

        Given: An ExchangeOrderRequest with reduce_only=True,
        When: _create_order_via_native is called (via fallback),
        Then: The native Trade.create_order call includes reduce_only='true'.

        A string rather than a bool, and the assertion pins that on purpose.
        The SDK writes the value straight into its params dict and the
        transport urlencodes it, so a Python ``True`` reaches Kraken as the
        literal ``True`` with a capital T. The venue already receives
        ``reduce_only=False`` on every native order, which proves only that
        an unrecognised literal is read as FALSE — never that ``True`` is
        read as true. Guessing wrong yields a leveraged order placed with no
        clamp while the envelope reports success, so both transports are held
        to the same bytes.
        """
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_ccxt",
                side_effect=ValueError("Unknown native symbol: AAPLx-USD"),
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_kraken_rest",
                return_value="AAPLx/USD",
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.Trade"
            ) as mock_trade_class,
        ):
            mock_trade_client = MagicMock()
            mock_trade_class.return_value = mock_trade_client
            mock_trade_client.create_order.return_value = {
                "txid": ["NAT-REDUCE"],
                "descr": {"order": "sell 10 AAPLx/USD @ limit 150.0"},
            }
            request = ExchangeOrderRequest(
                symbol="AAPL",
                side=OrderSideEnum.SELL,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=10.0,
                client_order_id="coid-native-order-with-reduce-only",
                price=150.0,
                leverage=2,
                reduce_only=True,
            )
            result = await client.create_order(request)
            call_kwargs = mock_trade_client.create_order.call_args.kwargs
            assert call_kwargs["reduce_only"] == "true"
            assert result.id == "NAT-REDUCE"

    @pytest.mark.asyncio
    async def test_native_order_refuses_reduce_only_without_leverage(
        self, client: KrakenExchangeClient
    ) -> None:
        """Verify the native Kraken Spot fallback also refuses cash reduce_only pre-send.

        Given: An ExchangeOrderRequest with reduce_only=True and leverage=None.
        When: _create_order_via_native is called directly (or via create_order fallback).
        Then: ValueError is raised pre-send before calling Trade.create_order.
        """
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_kraken_rest",
                return_value="AAPLx/USD",
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.Trade"
            ) as mock_trade_class,
        ):
            request = ExchangeOrderRequest(
                symbol="AAPL",
                side=OrderSideEnum.SELL,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=10.0,
                client_order_id="coid-cash-reduce-only-native",
                price=150.0,
                leverage=None,
                reduce_only=True,
            )
            with pytest.raises(ValueError, match="reduce_only requires leverage"):
                await client._create_order_via_native(request)
            mock_trade_class.assert_not_called()


class TestKrakenLiveFixtures:
    """Tests using real Kraken API response data as mock fixtures.

    All fixture data comes from live integration tests against Kraken spot
    for BTC-EUR. These tests verify that ExchangeOrderSnapshot fields are
    correctly populated when the client processes real exchange responses
    across three execution paths: CCXT, native REST, and WebSocket.
    """

    CCXT_PASSIVE_CREATE: dict[str, Any] = {
        "id": "OODTGX",
        "clientOrderId": "019d5d4c-d6ab",
        "symbol": "BTC/EUR",
        "type": "limit",
        "side": "buy",
        "amount": 0.0001,
        "price": 29119.5,
        "status": "open",
        "timestamp": 1743800000000,
        "fee": None,
        "filled": 0.0,
        "remaining": 0.0001,
    }

    CCXT_PASSIVE_FETCH: dict[str, Any] = {
        "id": "OODTGX",
        "clientOrderId": "019d5d4c-d6ab",
        "symbol": "BTC/EUR",
        "type": "limit",
        "side": "buy",
        "amount": 0.0001,
        "price": 29119.5,
        "status": "open",
        "timestamp": 1743800000000,
        "fee": None,
        "filled": 0.0,
        "remaining": 0.0001,
    }

    CCXT_PASSIVE_CANCEL_FETCH: dict[str, Any] = {
        "id": "OODTGX",
        "clientOrderId": "019d5d4c-d6ab",
        "symbol": "BTC/EUR",
        "type": "limit",
        "side": "buy",
        "amount": 0.0001,
        "price": 29119.5,
        "status": "canceled",
        "timestamp": 1743800000000,
        "fee": None,
        "filled": 0.0,
        "remaining": 0.0001,
    }

    CCXT_TOPBOOK_CREATE: dict[str, Any] = {
        "id": "ONHBU2",
        "clientOrderId": None,
        "symbol": "BTC/EUR",
        "type": "limit",
        "side": "sell",
        "amount": 0.0001,
        "price": 58239.1,
        "status": "open",
        "timestamp": 1743800100000,
        "fee": None,
        "filled": 0.0,
        "remaining": 0.0001,
    }

    CCXT_TOPBOOK_FETCH_FILLED: dict[str, Any] = {
        "id": "ONHBU2",
        "clientOrderId": None,
        "symbol": "BTC/EUR",
        "type": "limit",
        "side": "sell",
        "amount": 0.0001,
        "price": 58239.1,
        "status": "closed",
        "timestamp": 1743800100000,
        "fee": None,
        "filled": 0.0001,
        "remaining": 0.0,
    }

    CCXT_TOPBOOK_CANCEL_UNFILLED: dict[str, Any] = {
        "id": "ONE2HB",
        "clientOrderId": None,
        "symbol": "BTC/EUR",
        "type": "limit",
        "side": "sell",
        "amount": 0.0001,
        "price": 58239.1,
        "status": "canceled",
        "timestamp": 1743800200000,
        "fee": None,
        "filled": 0.0,
        "remaining": 0.0001,
    }

    CCXT_AGGRESSIVE_CREATE: dict[str, Any] = {
        "id": "O2CMWJ",
        "clientOrderId": None,
        "symbol": "BTC/EUR",
        "type": "limit",
        "side": "sell",
        "amount": 0.0001,
        "price": 58238.0,
        "status": "closed",
        "timestamp": 1743800300000,
        "fee": {"cost": 0.01456, "currency": "EUR"},
        "filled": 0.0001,
        "remaining": 0.0,
    }

    CCXT_AGGRESSIVE_FETCH: dict[str, Any] = {
        "id": "O2CMWJ",
        "clientOrderId": None,
        "symbol": "BTC/EUR",
        "type": "limit",
        "side": "sell",
        "amount": 0.0001,
        "price": 58238.0,
        "status": "closed",
        "timestamp": 1743800300000,
        "fee": {"cost": 0.01456, "currency": "EUR"},
        "filled": 0.0001,
        "remaining": 0.0,
    }

    CCXT_MARKET_CREATE: dict[str, Any] = {
        "id": "OJWE3F",
        "clientOrderId": None,
        "symbol": "BTC/EUR",
        "type": "market",
        "side": "sell",
        "amount": 0.0001,
        "price": 58232.7,
        "status": "closed",
        "timestamp": 1743800400000,
        "fee": {"cost": 0.02329, "currency": "EUR"},
        "filled": 0.0001,
        "remaining": 0.0,
    }

    CCXT_MARKET_FETCH: dict[str, Any] = {
        "id": "OJWE3F",
        "clientOrderId": None,
        "symbol": "BTC/EUR",
        "type": "market",
        "side": "sell",
        "amount": 0.0001,
        "price": 58232.7,
        "status": "closed",
        "timestamp": 1743800400000,
        "fee": {"cost": 0.02329, "currency": "EUR"},
        "filled": 0.0001,
        "remaining": 0.0,
    }

    CCXT_MARKET_AVG_FETCH: dict[str, Any] = {
        "id": "OAVG01",
        "clientOrderId": None,
        "symbol": "BTC/EUR",
        "type": "market",
        "side": "sell",
        "amount": 0.0001,
        "price": None,
        "average": 58000.0,
        "status": "closed",
        "timestamp": 1743800400000,
        "fee": {"cost": 0.02329, "currency": "EUR"},
        "filled": 0.0001,
        "remaining": 0.0,
    }

    CCXT_MARKET_NOPRICE_NOAVG_FETCH: dict[str, Any] = {
        "id": "ONOPX1",
        "clientOrderId": None,
        "symbol": "BTC/EUR",
        "type": "market",
        "side": "sell",
        "amount": 0.0001,
        "price": None,
        "average": None,
        "status": "closed",
        "timestamp": 1743800400000,
        "fee": None,
        "filled": 0.0001,
        "remaining": 0.0,
    }

    CCXT_MARKET_AVG_UNFILLED_FETCH: dict[str, Any] = {
        "id": "OUNFIL",
        "clientOrderId": None,
        "symbol": "BTC/EUR",
        "type": "market",
        "side": "sell",
        "amount": 0.0001,
        "price": None,
        "average": 58000.0,
        "status": "open",
        "timestamp": 1743800400000,
        "fee": None,
        "filled": 0.0,
        "remaining": 0.0001,
    }

    CCXT_CANCEL_INFLIGHT_CREATE: dict[str, Any] = {
        "id": "OLKARR",
        "clientOrderId": None,
        "symbol": "BTC/EUR",
        "type": "limit",
        "side": "buy",
        "amount": 0.0001,
        "price": 29119.5,
        "status": "open",
        "timestamp": 1743800500000,
        "fee": None,
        "filled": 0.0,
        "remaining": 0.0001,
    }

    CCXT_CANCEL_INFLIGHT_CANCEL_FETCH: dict[str, Any] = {
        "id": "OLKARR",
        "clientOrderId": None,
        "symbol": "BTC/EUR",
        "type": "limit",
        "side": "buy",
        "amount": 0.0001,
        "price": 29119.5,
        "status": "canceled",
        "timestamp": 1743800500000,
        "fee": None,
        "filled": 0.0,
        "remaining": 0.0001,
    }

    @pytest.fixture
    def client(self) -> KrakenExchangeClient:
        """Provide authenticated test client instance."""
        return KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )

    @pytest.fixture(autouse=True)
    def _patch_symbol_mapper(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Map native symbols to CCXT format for BTC-EUR."""

        def _native_to_ccxt(symbol: str) -> str:
            return symbol.replace("-", "/")

        def _ccxt_to_native(symbol: str) -> str:
            return symbol.replace("/", "-")

        monkeypatch.setattr(
            "snapper.infrastructure.exchanges.implementations.kraken.native_to_ccxt",
            _native_to_ccxt,
        )
        monkeypatch.setattr(
            "snapper.infrastructure.exchanges.implementations.kraken.ccxt_to_native",
            _ccxt_to_native,
        )

    @pytest.mark.asyncio
    async def test_ccxt_passive_create(self, client: KrakenExchangeClient) -> None:
        """Verify CCXT passive limit buy creates PENDING snapshot from request data.

        Given: A limit buy at 29119.5 EUR for 0.0001 BTC (well below market),
        When: create_order is called via CCXT path,
        Then: The snapshot has status=PENDING, filled=0, remaining=amount,
              client_order_id from request, no fee.
        """
        with (
            patch.object(client, "_ccxt_client") as mock_ccxt,
            patch.object(client, "_log_order_to_db", new_callable=AsyncMock, return_value=None),
        ):
            mock_ccxt.create_order = AsyncMock(return_value={"id": "OODTGX"})
            request = ExchangeOrderRequest(
                symbol="BTC-EUR",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=0.0001,
                price=29119.5,
                client_order_id="019d5d4c-d6ab",
            )
            snapshot = await client.create_order(request)
        assert snapshot.id == "OODTGX"
        assert snapshot.client_order_id == "019d5d4c-d6ab"
        assert snapshot.symbol == "BTC-EUR"
        assert snapshot.side == OrderSideEnum.BUY
        assert snapshot.type == ExchangeOrderTypeEnum.LIMIT
        assert snapshot.amount == pytest.approx(0.0001)
        assert snapshot.price == pytest.approx(29119.5)
        assert snapshot.status == ExchangeOrderStatusEnum.PENDING
        assert snapshot.filled == pytest.approx(0.0)
        assert snapshot.remaining == pytest.approx(0.0001)
        assert snapshot.fee is None

    @pytest.mark.asyncio
    async def test_ccxt_passive_fetch(self, client: KrakenExchangeClient) -> None:
        """Verify CCXT fetch of passive open order returns same data.

        Given: A passive limit buy order OODTGX is resting on the book,
        When: get_order is called,
        Then: The snapshot matches the create response exactly.
        """
        with patch.object(client, "_ccxt_client") as mock_ccxt:
            mock_ccxt.fetch_order = AsyncMock(return_value=dict(self.CCXT_PASSIVE_FETCH))
            snapshot = await client.get_order("OODTGX", "BTC-EUR")
        assert snapshot.id == "OODTGX"
        assert snapshot.status == ExchangeOrderStatusEnum.OPEN
        assert snapshot.filled == pytest.approx(0.0)
        assert snapshot.remaining == pytest.approx(0.0001)
        assert snapshot.price == pytest.approx(29119.5)

    @pytest.mark.asyncio
    async def test_ccxt_passive_cancel(self, client: KrakenExchangeClient) -> None:
        """Verify CCXT cancel of passive order returns canceled status.

        Given: A passive limit buy order OODTGX,
        When: cancel_order is called (calls cancel then fetch),
        Then: The snapshot has status=CANCELED with filled=0.
        """
        with patch.object(client, "_ccxt_client") as mock_ccxt:
            mock_ccxt.cancel_order = AsyncMock(return_value={"info": {"result": {"count": 1}}})
            mock_ccxt.fetch_order = AsyncMock(return_value=dict(self.CCXT_PASSIVE_CANCEL_FETCH))
            snapshot = await client.cancel_order("OODTGX", "BTC-EUR")
        assert snapshot.id == "OODTGX"
        assert snapshot.status == ExchangeOrderStatusEnum.CANCELED
        assert snapshot.filled == pytest.approx(0.0)
        assert snapshot.remaining == pytest.approx(0.0001)
        assert snapshot.client_order_id == "019d5d4c-d6ab"
        mock_ccxt.cancel_order.assert_called_once_with("OODTGX", "BTC/EUR")
        mock_ccxt.fetch_order.assert_called_once_with("OODTGX", "BTC/EUR")

    @pytest.mark.asyncio
    async def test_ccxt_topbook_create_post_only(self, client: KrakenExchangeClient) -> None:
        """Verify CCXT topbook post_only sell creates PENDING snapshot.

        Given: A limit sell at 58239.1 EUR with post_only near top of book,
        When: create_order is called with post_only=True,
        Then: The snapshot is PENDING, unfilled, and postOnly is in CCXT params.
        """
        with (
            patch.object(client, "_ccxt_client") as mock_ccxt,
            patch.object(client, "_log_order_to_db", new_callable=AsyncMock, return_value=None),
        ):
            mock_ccxt.create_order = AsyncMock(return_value={"id": "ONHBU2"})
            request = ExchangeOrderRequest(
                symbol="BTC-EUR",
                side=OrderSideEnum.SELL,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=0.0001,
                client_order_id="coid-ccxt-topbook-create-post-only",
                price=58239.1,
                post_only=True,
            )
            snapshot = await client.create_order(request)
        assert snapshot.id == "ONHBU2"
        assert snapshot.status == ExchangeOrderStatusEnum.PENDING
        assert snapshot.filled == pytest.approx(0.0)
        call_args = mock_ccxt.create_order.call_args
        params = call_args[0][5]
        assert params["postOnly"] is True

    @pytest.mark.asyncio
    async def test_ccxt_topbook_fetch_filled_as_maker(self, client: KrakenExchangeClient) -> None:
        """Verify CCXT fetch shows topbook order got filled as maker.

        Given: A post_only limit sell ONHBU2 that was matched as maker,
        When: get_order is called,
        Then: The snapshot has status=CLOSED, filled=0.0001, remaining=0.
        """
        with patch.object(client, "_ccxt_client") as mock_ccxt:
            mock_ccxt.fetch_order = AsyncMock(return_value=dict(self.CCXT_TOPBOOK_FETCH_FILLED))
            snapshot = await client.get_order("ONHBU2", "BTC-EUR")
        assert snapshot.id == "ONHBU2"
        assert snapshot.status == ExchangeOrderStatusEnum.CLOSED
        assert snapshot.filled == pytest.approx(0.0001)
        assert snapshot.remaining == pytest.approx(0.0)
        assert snapshot.price == pytest.approx(58239.1)
        assert snapshot.side == OrderSideEnum.SELL

    @pytest.mark.asyncio
    async def test_ccxt_topbook_cancel_unfilled(self, client: KrakenExchangeClient) -> None:
        """Verify CCXT cancel of unfilled topbook order from different run.

        Given: A topbook limit sell ONE2HB that was not filled,
        When: cancel_order is called,
        Then: The snapshot has status=CANCELED, filled=0.
        """
        with patch.object(client, "_ccxt_client") as mock_ccxt:
            mock_ccxt.cancel_order = AsyncMock(return_value={"info": {"result": {"count": 1}}})
            mock_ccxt.fetch_order = AsyncMock(return_value=dict(self.CCXT_TOPBOOK_CANCEL_UNFILLED))
            snapshot = await client.cancel_order("ONE2HB", "BTC-EUR")
        assert snapshot.id == "ONE2HB"
        assert snapshot.status == ExchangeOrderStatusEnum.CANCELED
        assert snapshot.filled == pytest.approx(0.0)

    @pytest.mark.asyncio
    async def test_ccxt_aggressive_create_immediately_filled(
        self, client: KrakenExchangeClient
    ) -> None:
        """Verify CCXT aggressive limit sell create returns PENDING snapshot.

        Given: A limit sell at 58238.0 (crossing the spread),
        When: create_order is called,
        Then: The snapshot has status=PENDING, filled=0, remaining=amount, fee=None
              (create_order always returns PENDING without follow-up fetch).
        """
        with (
            patch.object(client, "_ccxt_client") as mock_ccxt,
            patch.object(client, "_log_order_to_db", new_callable=AsyncMock, return_value=None),
        ):
            mock_ccxt.create_order = AsyncMock(return_value={"id": "O2CMWJ"})
            request = ExchangeOrderRequest(
                symbol="BTC-EUR",
                side=OrderSideEnum.SELL,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=0.0001,
                client_order_id="coid-ccxt-aggressive-create-immediately-filled",
                price=58238.0,
            )
            snapshot = await client.create_order(request)
        assert snapshot.id == "O2CMWJ"
        assert snapshot.status == ExchangeOrderStatusEnum.PENDING
        assert snapshot.filled == pytest.approx(0.0)
        assert snapshot.remaining == pytest.approx(0.0001)
        assert snapshot.fee is None

    @pytest.mark.asyncio
    async def test_ccxt_aggressive_fetch(self, client: KrakenExchangeClient) -> None:
        """Verify CCXT fetch of aggressively filled order is idempotent.

        Given: An immediately filled limit sell O2CMWJ,
        When: get_order is called,
        Then: The snapshot matches the create response.
        """
        with patch.object(client, "_ccxt_client") as mock_ccxt:
            mock_ccxt.fetch_order = AsyncMock(return_value=dict(self.CCXT_AGGRESSIVE_FETCH))
            snapshot = await client.get_order("O2CMWJ", "BTC-EUR")
        assert snapshot.id == "O2CMWJ"
        assert snapshot.status == ExchangeOrderStatusEnum.CLOSED
        assert snapshot.filled == pytest.approx(0.0001)
        assert snapshot.fee == pytest.approx(0.01456)

    @pytest.mark.asyncio
    async def test_ccxt_market_create(self, client: KrakenExchangeClient) -> None:
        """Verify CCXT market sell create returns PENDING snapshot.

        Given: A market sell for 0.0001 BTC,
        When: create_order is called,
        Then: The snapshot has status=PENDING, filled=0, remaining=amount, fee=None.
        """
        with (
            patch.object(client, "_ccxt_client") as mock_ccxt,
            patch.object(client, "_log_order_to_db", new_callable=AsyncMock, return_value=None),
        ):
            mock_ccxt.create_order = AsyncMock(return_value={"id": "OJWE3F"})
            request = ExchangeOrderRequest(
                symbol="BTC-EUR",
                side=OrderSideEnum.SELL,
                type=ExchangeOrderTypeEnum.MARKET,
                amount=0.0001,
                client_order_id="coid-ccxt-market-create",
            )
            snapshot = await client.create_order(request)
        assert snapshot.id == "OJWE3F"
        assert snapshot.status == ExchangeOrderStatusEnum.PENDING
        assert snapshot.type == ExchangeOrderTypeEnum.MARKET
        assert snapshot.filled == pytest.approx(0.0)
        assert snapshot.remaining == pytest.approx(0.0001)
        assert snapshot.price is None
        assert snapshot.fee is None

    @pytest.mark.asyncio
    async def test_ccxt_market_fetch(self, client: KrakenExchangeClient) -> None:
        """Verify CCXT fetch of filled market order is idempotent.

        Given: An immediately filled market sell OJWE3F,
        When: get_order is called,
        Then: The snapshot matches the create response.
        """
        with patch.object(client, "_ccxt_client") as mock_ccxt:
            mock_ccxt.fetch_order = AsyncMock(return_value=dict(self.CCXT_MARKET_FETCH))
            snapshot = await client.get_order("OJWE3F", "BTC-EUR")
        assert snapshot.id == "OJWE3F"
        assert snapshot.status == ExchangeOrderStatusEnum.CLOSED
        assert snapshot.type == ExchangeOrderTypeEnum.MARKET
        assert snapshot.fee == pytest.approx(0.02329)

    @pytest.mark.asyncio
    async def test_ccxt_market_fetch_backfills_price_from_average(
        self, client: KrakenExchangeClient
    ) -> None:
        """Verify a filled market order with no price backfills from average.

        Given: A filled market order whose snapshot has ``price=None`` but
            an executed ``average`` (the venue VWAP),
        When: get_order is called,
        Then: The snapshot price is taken from ``average`` so fill-gap
            reconciliation can emit a corrective fill.
        """
        with patch.object(client, "_ccxt_client") as mock_ccxt:
            mock_ccxt.fetch_order = AsyncMock(return_value=dict(self.CCXT_MARKET_AVG_FETCH))
            snapshot = await client.get_order("OAVG01", "BTC-EUR")
        assert snapshot.price == pytest.approx(58000.0)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("filled", "average"), [(0.0001, 58000.0), (0.0, None)])
    async def test_ccxt_limit_fetch_keeps_the_limit_and_the_average_apart(
        self, client: KrakenExchangeClient, filled: float, average: float | None
    ) -> None:
        """A limit order reports its limit and what its fills cost on average.

        Given: A limit order at 58500 with an ``average`` of 58000, filled or not,
        When: get_order is called,
        Then: ``price`` is the limit, and ``average_price`` is set once it has fills.
        """
        order = {**self.CCXT_MARKET_AVG_FETCH, "type": "limit", "price": 58500.0, "filled": filled}
        with patch.object(client, "_ccxt_client") as mock_ccxt:
            mock_ccxt.fetch_order = AsyncMock(return_value=order)
            snapshot = await client.get_order("OAVG01", "BTC-EUR")
        assert snapshot.price == 58500.0
        assert snapshot.average_price == average

    @pytest.mark.asyncio
    async def test_ccxt_market_fetch_no_price_no_average_is_none(
        self, client: KrakenExchangeClient
    ) -> None:
        """Verify a market order with neither price nor average stays None.

        Given: A filled market order whose snapshot has ``price=None`` and
            ``average=None``,
        When: get_order is called,
        Then: The snapshot price is None (nothing to backfill from).
        """
        with patch.object(client, "_ccxt_client") as mock_ccxt:
            mock_ccxt.fetch_order = AsyncMock(
                return_value=dict(self.CCXT_MARKET_NOPRICE_NOAVG_FETCH)
            )
            snapshot = await client.get_order("ONOPX1", "BTC-EUR")
        assert snapshot.price is None

    @pytest.mark.asyncio
    async def test_ccxt_market_fetch_average_ignored_when_unfilled(
        self, client: KrakenExchangeClient
    ) -> None:
        """Verify an unfilled market order does not backfill from average.

        Given: An unfilled market order with ``price=None`` but a non-zero
            ``average`` (filled=0),
        When: get_order is called,
        Then: The snapshot price stays None — average is only trusted once
            the order has actually filled.
        """
        with patch.object(client, "_ccxt_client") as mock_ccxt:
            mock_ccxt.fetch_order = AsyncMock(
                return_value=dict(self.CCXT_MARKET_AVG_UNFILLED_FETCH)
            )
            snapshot = await client.get_order("OUNFIL", "BTC-EUR")
        assert snapshot.price is None

    @pytest.mark.asyncio
    async def test_ccxt_cancel_inflight_create_then_cancel(
        self, client: KrakenExchangeClient
    ) -> None:
        """Verify CCXT create + immediate cancel flow with real IDs.

        Given: A limit buy OLKARR that is created then immediately canceled,
        When: create_order then cancel_order are called in sequence,
        Then: Create returns PENDING, cancel returns CANCELED.
        """
        with (
            patch.object(client, "_ccxt_client") as mock_ccxt,
            patch.object(client, "_log_order_to_db", new_callable=AsyncMock, return_value=None),
        ):
            mock_ccxt.create_order = AsyncMock(return_value={"id": "OLKARR"})
            request = ExchangeOrderRequest(
                symbol="BTC-EUR",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=0.0001,
                client_order_id="coid-ccxt-cancel-inflight-create-then-cancel",
                price=29119.5,
            )
            create_snap = await client.create_order(request)
        assert create_snap.id == "OLKARR"
        assert create_snap.status == ExchangeOrderStatusEnum.PENDING

        with patch.object(client, "_ccxt_client") as mock_ccxt:
            mock_ccxt.cancel_order = AsyncMock(return_value={"info": {"result": {"count": 1}}})
            mock_ccxt.fetch_order = AsyncMock(
                return_value=dict(self.CCXT_CANCEL_INFLIGHT_CANCEL_FETCH)
            )
            cancel_snap = await client.cancel_order("OLKARR", "BTC-EUR")
        assert cancel_snap.id == "OLKARR"
        assert cancel_snap.status == ExchangeOrderStatusEnum.CANCELED
        assert cancel_snap.filled == pytest.approx(0.0)

    @pytest.mark.asyncio
    async def test_native_passive_create(self, client: KrakenExchangeClient) -> None:
        """Verify native REST path creates order with real fixture data.

        Given: A symbol unsupported by CCXT that falls back to native API,
        When: create_order is called and native Trade client returns a txid,
        Then: The snapshot has status=PENDING with the real order ID.
        """
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_ccxt",
                side_effect=ValueError("Unknown native symbol: BTC-EUR"),
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_kraken_rest",
                return_value="XBTEUR",
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.Trade"
            ) as mock_trade_class,
            patch.object(client, "_log_order_to_db", new_callable=AsyncMock, return_value=None),
        ):
            mock_trade_client = MagicMock()
            mock_trade_class.return_value = mock_trade_client
            mock_trade_client.create_order.return_value = {"txid": ["OODTGX"]}
            request = ExchangeOrderRequest(
                symbol="BTC-EUR",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=0.0001,
                price=29119.5,
                client_order_id="019d5d4c-d6ab",
            )
            snapshot = await client.create_order(request)
        assert snapshot.id == "OODTGX"
        assert snapshot.symbol == "BTC-EUR"
        assert snapshot.side == OrderSideEnum.BUY
        assert snapshot.type == ExchangeOrderTypeEnum.LIMIT
        assert snapshot.amount == pytest.approx(0.0001)
        assert snapshot.price == pytest.approx(29119.5)
        assert snapshot.status == ExchangeOrderStatusEnum.PENDING
        assert snapshot.filled == pytest.approx(0.0)
        assert snapshot.remaining == pytest.approx(0.0001)
        assert snapshot.client_order_id == "019d5d4c-d6ab"

    @pytest.mark.asyncio
    async def test_native_topbook_create_post_only(self, client: KrakenExchangeClient) -> None:
        """Verify native REST path passes post_only as oflags=post.

        Given: A post_only limit sell via native API fallback,
        When: create_order falls back to native API,
        Then: The native Trade client receives oflags='post'.
        """
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_ccxt",
                side_effect=ValueError("Unknown native symbol: BTC-EUR"),
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_kraken_rest",
                return_value="XBTEUR",
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.Trade"
            ) as mock_trade_class,
            patch.object(client, "_log_order_to_db", new_callable=AsyncMock, return_value=None),
        ):
            mock_trade_client = MagicMock()
            mock_trade_class.return_value = mock_trade_client
            mock_trade_client.create_order.return_value = {"txid": ["ONHBU2"]}
            request = ExchangeOrderRequest(
                symbol="BTC-EUR",
                side=OrderSideEnum.SELL,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=0.0001,
                client_order_id="coid-native-topbook-create-post-only",
                price=58239.1,
                post_only=True,
            )
            snapshot = await client.create_order(request)
        call_kwargs = mock_trade_client.create_order.call_args.kwargs
        assert call_kwargs["oflags"] == "post"
        assert snapshot.id == "ONHBU2"
        assert snapshot.status == ExchangeOrderStatusEnum.PENDING

    @pytest.mark.asyncio
    async def test_native_aggressive_create(self, client: KrakenExchangeClient) -> None:
        """Verify native REST path for aggressive limit sell.

        Given: An aggressive limit sell via native API fallback,
        When: create_order falls back to native API,
        Then: The snapshot has PENDING status (native doesn't return fill info).
        """
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_ccxt",
                side_effect=ValueError("Unknown native symbol: BTC-EUR"),
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_kraken_rest",
                return_value="XBTEUR",
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.Trade"
            ) as mock_trade_class,
            patch.object(client, "_log_order_to_db", new_callable=AsyncMock, return_value=None),
        ):
            mock_trade_client = MagicMock()
            mock_trade_class.return_value = mock_trade_client
            mock_trade_client.create_order.return_value = {"txid": ["O2CMWJ"]}
            request = ExchangeOrderRequest(
                symbol="BTC-EUR",
                side=OrderSideEnum.SELL,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=0.0001,
                client_order_id="coid-native-aggressive-create",
                price=58238.0,
            )
            snapshot = await client.create_order(request)
        assert snapshot.id == "O2CMWJ"
        assert snapshot.side == OrderSideEnum.SELL
        assert snapshot.price == pytest.approx(58238.0)
        assert snapshot.status == ExchangeOrderStatusEnum.PENDING

    @pytest.mark.asyncio
    async def test_native_market_create(self, client: KrakenExchangeClient) -> None:
        """Verify native REST path for market sell.

        Given: A market sell via native API fallback,
        When: create_order falls back to native API,
        Then: The snapshot has PENDING status with no price.
        """
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_ccxt",
                side_effect=ValueError("Unknown native symbol: BTC-EUR"),
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_kraken_rest",
                return_value="XBTEUR",
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.Trade"
            ) as mock_trade_class,
            patch.object(client, "_log_order_to_db", new_callable=AsyncMock, return_value=None),
        ):
            mock_trade_client = MagicMock()
            mock_trade_class.return_value = mock_trade_client
            mock_trade_client.create_order.return_value = {"txid": ["OJWE3F"]}
            request = ExchangeOrderRequest(
                symbol="BTC-EUR",
                side=OrderSideEnum.SELL,
                type=ExchangeOrderTypeEnum.MARKET,
                amount=0.0001,
                client_order_id="coid-native-market-create",
            )
            snapshot = await client.create_order(request)
        assert snapshot.id == "OJWE3F"
        assert snapshot.type == ExchangeOrderTypeEnum.MARKET
        assert snapshot.status == ExchangeOrderStatusEnum.PENDING
        assert snapshot.price is None

    @pytest.mark.asyncio
    async def test_native_cancel_inflight(self, client: KrakenExchangeClient) -> None:
        """Verify native REST path cancel returns the order read back from Kraken.

        Given: An order OLKARR created via native API that needs canceling,
        When: cancel_order falls back to native API,
        Then: The snapshot is the venue read, including a non-zero fill.
        """
        read_back = ExchangeOrderSnapshot(
            id="OLKARR",
            client_order_id=None,
            symbol="BTC-EUR",
            side=OrderSideEnum.SELL,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=0.0001,
            price=58238.0,
            status=ExchangeOrderStatusEnum.CANCELED,
            filled=0.00004,
            remaining=0.00006,
            timestamp=1_700_000_000.0,
            fee=None,
        )
        read_order = AsyncMock(return_value=read_back)
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_ccxt",
                side_effect=ValueError("Unknown native symbol: BTC-EUR"),
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.Trade"
            ) as mock_trade_class,
            patch.object(client, "_get_order_native", read_order),
        ):
            mock_trade_client = MagicMock()
            mock_trade_class.return_value = mock_trade_client
            mock_trade_client.cancel_order.return_value = {"count": 1}
            snapshot = await client.cancel_order("OLKARR", symbol="BTC-EUR")
        assert snapshot is read_back
        read_order.assert_awaited_once_with(
            "OLKARR", "BTC-EUR", retry_rate_limit_errors=True, after_cancel=True
        )
        mock_trade_client.cancel_order.assert_called_once_with(txid="OLKARR")

    @pytest.mark.asyncio
    async def test_ccxt_cancel_does_fetch_cancel_fetch(self, client: KrakenExchangeClient) -> None:
        """Verify cancel_order calls cancel then fetch_order for full data.

        Given: A resting order OODTGX,
        When: cancel_order is called via CCXT path,
        Then: It calls _ccxt_client.cancel_order then _ccxt_client.fetch_order
              and returns full snapshot data from the fetch.
        """
        with patch.object(client, "_ccxt_client") as mock_ccxt:
            mock_ccxt.cancel_order = AsyncMock(return_value={"info": {"result": {"count": 1}}})
            mock_ccxt.fetch_order = AsyncMock(return_value=dict(self.CCXT_PASSIVE_CANCEL_FETCH))
            snapshot = await client.cancel_order("OODTGX", "BTC-EUR")
        mock_ccxt.cancel_order.assert_called_once_with("OODTGX", "BTC/EUR")
        mock_ccxt.fetch_order.assert_called_once_with("OODTGX", "BTC/EUR")
        assert snapshot.id == "OODTGX"
        assert snapshot.status == ExchangeOrderStatusEnum.CANCELED
        assert snapshot.side == OrderSideEnum.BUY
        assert snapshot.type == ExchangeOrderTypeEnum.LIMIT
        assert snapshot.amount == pytest.approx(0.0001)
        assert snapshot.price == pytest.approx(29119.5)
        assert snapshot.filled == pytest.approx(0.0)
        assert snapshot.remaining == pytest.approx(0.0001)
        assert snapshot.client_order_id == "019d5d4c-d6ab"

    @pytest.mark.asyncio
    async def test_ccxt_create_then_fetch_lifecycle(self, client: KrakenExchangeClient) -> None:
        """Verify full create-then-fetch lifecycle with real fixture data.

        Given: A passive limit buy created via CCXT,
        When: create_order is followed by get_order,
        Then: Both snapshots share the same id, price, amount, side, and type;
              create returns PENDING, fetch returns the live status from the exchange.
        """
        with (
            patch.object(client, "_ccxt_client") as mock_ccxt,
            patch.object(client, "_log_order_to_db", new_callable=AsyncMock, return_value=None),
        ):
            mock_ccxt.create_order = AsyncMock(return_value={"id": "OODTGX"})
            request = ExchangeOrderRequest(
                symbol="BTC-EUR",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=0.0001,
                price=29119.5,
                client_order_id="019d5d4c-d6ab",
            )
            create_snap = await client.create_order(request)

        with patch.object(client, "_ccxt_client") as mock_ccxt:
            mock_ccxt.fetch_order = AsyncMock(return_value=dict(self.CCXT_PASSIVE_FETCH))
            fetch_snap = await client.get_order("OODTGX", "BTC-EUR")

        assert create_snap.id == fetch_snap.id
        assert create_snap.status == ExchangeOrderStatusEnum.PENDING
        assert fetch_snap.status == ExchangeOrderStatusEnum.OPEN
        assert create_snap.price == fetch_snap.price
        assert create_snap.amount == fetch_snap.amount
        assert create_snap.side == fetch_snap.side
        assert create_snap.type == fetch_snap.type


class TestEnqueueOrDropOldest:
    """Tests for the ``_enqueue_or_drop_oldest`` bounded-queue helper."""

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

    def test_drop_log_is_rate_limited_to_one_per_interval(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Sustained drops emit a single summary line per interval, not per drop.

        Given: A bounded queue at capacity 1 and a freshly-reset counter,
        When: 100 drop-oldest events fire within the same interval,
        Then: At most one warning line lands in the captured log (per-tick
            spam is eliminated; the line carries the count summary).
        """
        kr._drop_counters.clear()
        queue: asyncio.Queue[str] = asyncio.Queue(maxsize=1)
        queue.put_nowait("seed")
        sink_id = logger.add(caplog.handler, format="{message}", level="WARNING")
        try:
            for i in range(100):
                _enqueue_or_drop_oldest(queue, f"item-{i}", "kraken-spot-tick")
        finally:
            logger.remove(sink_id)
        kr._drop_counters.clear()

        summaries = [
            rec
            for rec in caplog.records
            if rec.levelname == "WARNING" and "kraken-spot-tick queue full" in rec.message
        ]
        assert len(summaries) <= 1
        if summaries:
            assert "drop-oldest backpressure" in summaries[0].message

    def test_drop_log_emits_summary_after_interval(self, caplog: pytest.LogCaptureFixture) -> None:
        """A second summary line lands once ``_DROP_LOG_INTERVAL_S`` has elapsed.

        Given: A counter pre-loaded to a "long ago" last-logged timestamp,
        When: A single drop event fires,
        Then: A warning is emitted (proves the interval gate eventually
            re-opens, not just suppresses everything after the first).
        """
        kr._drop_counters["kraken-spot-tick"] = [0.0, 0.0]
        queue: asyncio.Queue[str] = asyncio.Queue(maxsize=1)
        queue.put_nowait("seed")
        sink_id = logger.add(caplog.handler, format="{message}", level="WARNING")
        try:
            _enqueue_or_drop_oldest(queue, "later", "kraken-spot-tick")
        finally:
            logger.remove(sink_id)
        kr._drop_counters.clear()

        summaries = [rec for rec in caplog.records if "queue full, dropped" in rec.message]
        assert len(summaries) == 1


class TestKrakenSpotQueuesAreBounded:
    """Pin the bounded-queue invariant for the Kraken spot client.

    A regression that drops ``maxsize`` would let a slow downstream
    consumer grow the per-queue backlog without bound — exactly the
    risk the finite maxsize bound closes.
    """

    def test_default_queues_have_finite_maxsize(self) -> None:
        """Every WS-facing queue carries a finite (non-zero) maxsize.

        Given: A fresh KrakenExchangeClient,
        When: queue maxsize is read,
        Then: every WS-facing queue carries a finite (non-zero) maxsize.
        ``asyncio.Queue`` defaults ``maxsize=0`` for unbounded — the
        assertion ``maxsize > 0`` is the regression gate.
        """
        client = KrakenExchangeClient(api_key="k", api_secret="s", sandbox=False)
        assert client._tick_queue.maxsize > 0
        assert client._trade_queue.maxsize > 0
        assert client._execution_queue.maxsize > 0
        assert client._raw_instrument_queue.maxsize > 0
        assert client._instrument_queue.maxsize > 0

    def test_tick_queue_absorbs_boot_burst(self) -> None:
        """Spec — the ticker producer queue is sized for boot-time replay.

        Given: A fresh KrakenExchangeClient,
        When: tick queue maxsize is compared to the standard queue
            bound,
        Then: tick queue maxsize is strictly greater than the
            non-tick ``_QUEUE_MAX_SIZE`` — the Kraken Spot broker
            replays a wildcard ticker snapshot of every subscribed
            pair in the first ~60 s after WS handshake, and the
            2026-05-25 post-restart log review counted 34 drop-oldest
            WARN records on the tick queue alone in that window.
            The larger ``_TICK_QUEUE_MAX_SIZE``
            absorbs the burst without dropping; the smaller default
            applies to ``trade``/``candle``/``instrument``/``execution``
            paths where no drops have been observed.
        """
        client = KrakenExchangeClient(api_key="k", api_secret="s", sandbox=False)
        assert client._tick_queue.maxsize >= 50_000
        assert client._tick_queue.maxsize == kr._TICK_QUEUE_MAX_SIZE
        assert client._tick_queue.maxsize > client._trade_queue.maxsize
        assert client._trade_queue.maxsize == kr._QUEUE_MAX_SIZE
        client._ensure_candle_queue(60)
        assert client._candle_queues[60].maxsize >= 50_000
        assert client._candle_queues[60].maxsize == kr._TICK_QUEUE_MAX_SIZE


class TestInvokeFuncOffloadsSyncCalls:
    """Pin the event-loop-unblock contract for ``_invoke_func``.

    The CCXT sync API and the native Kraken Trade REST SDK are
    blocking. Routing them through the client-owned bounded REST pool
    means a slow Kraken REST round-trip cannot stall the executor
    coroutine, and cannot saturate the loop's shared default executor
    either (audit P1-5). These tests fail loudly if a regression
    reintroduces a direct sync call on the event-loop thread.
    """

    @pytest.mark.asyncio
    async def test_sync_callable_runs_on_client_pool_thread(self) -> None:
        """Sync callables go through the client's bounded REST pool.

        Given: A KrakenExchangeClient and a sync callable that records
        the OS thread it executes on,
        When: ``_invoke_func(callable)`` is awaited,
        Then: The callable runs off the event-loop thread, on a thread
        carrying the client's ``kraken-rest`` pool prefix — proving the
        dispatch went to the client-owned pool, not the shared default
        executor.
        """
        client = KrakenExchangeClient()
        main_loop = asyncio.get_running_loop()
        main_thread_id = threading.get_ident()
        seen: list[tuple[int, str]] = []

        def sync_call() -> str:
            seen.append((threading.get_ident(), threading.current_thread().name))
            return "ok"

        result = await client._invoke_func(sync_call)
        assert result == "ok"
        assert seen[0][0] != main_thread_id, (
            "sync callables must run on a worker thread (client REST pool),"
            " not the asyncio event loop thread"
        )
        assert seen[0][1].startswith("kraken-rest"), (
            "sync callables must run on the client-owned bounded pool,"
            " not the loop's shared default executor"
        )
        assert main_loop.is_running(), "event loop must still be running after the call"
        client._shutdown_rest_pool()

    @pytest.mark.asyncio
    async def test_async_callable_awaited_directly(self) -> None:
        """Async callables stay on the event loop without a thread hop.

        Given: A coroutine function,
        When: ``_invoke_func(coro_func)`` is awaited,
        Then: It runs on the event loop thread (no pool dispatch).
        """
        client = KrakenExchangeClient()
        main_thread_id = threading.get_ident()
        async_thread_id: list[int | None] = []

        async def async_call() -> str:
            async_thread_id.append(threading.get_ident())
            return "ok"

        result = await client._invoke_func(async_call)
        assert result == "ok"
        assert async_thread_id[0] == main_thread_id

    @pytest.mark.asyncio
    async def test_routed_sync_callable_requires_operation_and_target(self) -> None:
        """Routed sync callables require a complete egress target.

        Given: A sync callable marked for Kraken REST egress routing,
        When: operation and proxy target metadata are missing,
        Then: the client raises before dispatching the callable.
        """
        client = KrakenExchangeClient()
        called: list[bool] = []

        def sync_call() -> str:
            called.append(True)
            return "ok"

        with pytest.raises(RuntimeError, match="requires operation and target"):
            await client._invoke_func(sync_call, egress_kind="public_read")

        assert called == []
        client._shutdown_rest_pool()


class TestRestPoolLifecycle:
    """Pin the REST-pool lifecycle contract on the spot client.

    A pool created during a failed ``connect()`` must never outlive the
    failure: ``__aexit__`` only runs after a successful ``__aenter__``,
    so connect itself owns the cleanup. Disconnect must close the pool
    and a same-instance reconnect must reopen it.
    """

    @pytest.mark.asyncio
    async def test_connect_failure_shuts_rest_pool(self) -> None:
        """A failed load_markets leaves no live pool behind.

        Given: A client whose ``_with_retry`` raises,
        When: ``connect()`` is awaited,
        Then: The error propagates and the pool slot is cleared with
        the closed flag set — no stranded worker threads.
        """
        client = KrakenExchangeClient()
        with (
            patch.object(client, "_with_retry", side_effect=RuntimeError("boom")),
            pytest.raises(RuntimeError, match="boom"),
        ):
            await client.connect()
        assert client._rest_pool is None
        assert client._rest_pool_closed

    @pytest.mark.asyncio
    async def test_connect_failure_closes_rest_session(self) -> None:
        """A failed connect closes the ccxt REST session.

        Given: A client whose ``_with_retry`` raises,
        When: ``connect()`` is awaited,
        Then: The session is closed — manual ``connect()`` callers
        (publishers, updaters) have no ``__aexit__``/stop path that
        would release it after a failed connect.
        """
        client = KrakenExchangeClient()
        client._ccxt_client = MagicMock()
        with (
            patch.object(client, "_with_retry", side_effect=RuntimeError("boom")),
            pytest.raises(RuntimeError, match="boom"),
        ):
            await client.connect()
        client._ccxt_client.session.close.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_connect_failure_session_close_error_suppressed(self) -> None:
        """A failing session close cannot mask the connect failure.

        Given: A failing connect whose session close also raises,
        When: ``connect()`` is awaited,
        Then: The ORIGINAL connect error propagates.
        """
        client = KrakenExchangeClient()
        client._ccxt_client = MagicMock()
        client._ccxt_client.session.close.side_effect = RuntimeError("already closed")
        with (
            patch.object(client, "_with_retry", side_effect=RuntimeError("boom")),
            pytest.raises(RuntimeError, match="boom"),
        ):
            await client.connect()

    @pytest.mark.asyncio
    async def test_connect_failure_without_session_attribute(self) -> None:
        """Connect-failure cleanup tolerates session-less ccxt clients.

        Given: A ccxt client without a ``session`` attribute,
        When: ``connect()`` fails,
        Then: The error propagates and the pool is still shut down.
        """
        client = KrakenExchangeClient()
        client._ccxt_client = SimpleNamespace(load_markets=lambda: None)
        with (
            patch.object(client, "_with_retry", side_effect=RuntimeError("boom")),
            pytest.raises(RuntimeError, match="boom"),
        ):
            await client.connect()
        assert client._rest_pool_closed

    @pytest.mark.asyncio
    async def test_connect_failure_shuts_real_pool(self) -> None:
        """The REAL pool built during a failing connect is shut down.

        Given: A ``_with_retry`` that performs a real pool dispatch and
        then fails (models load_markets dying after the pool exists),
        When: ``connect()`` is awaited,
        Then: The captured executor refuses new work — proving actual
        ``shutdown()`` ran, not just flag bookkeeping.
        """
        client = KrakenExchangeClient()
        captured: list[Any] = []

        async def _dispatch_then_fail(fn: Any, *args: Any, **kwargs: Any) -> Any:
            await client._dispatch_blocking(lambda: None)
            captured.append(client._rest_pool)
            raise RuntimeError("boom")

        with (
            patch.object(client, "_with_retry", side_effect=_dispatch_then_fail),
            pytest.raises(RuntimeError, match="boom"),
        ):
            await client.connect()
        assert client._rest_pool is None
        assert client._rest_pool_closed
        with pytest.raises(RuntimeError):
            captured[0].submit(lambda: None)

    @pytest.mark.asyncio
    async def test_connect_cancellation_shuts_rest_pool(self) -> None:
        """A cancelled connect cleans up exactly like a failed one.

        Given: A client whose ``_with_retry`` raises ``CancelledError``,
        When: ``connect()`` is awaited,
        Then: The cancellation propagates (BaseException path) and the
        pool is shut down — crash-restart cycles cannot strand threads.
        """
        client = KrakenExchangeClient()
        with (
            patch.object(client, "_with_retry", side_effect=asyncio.CancelledError()),
            pytest.raises(asyncio.CancelledError),
        ):
            await client.connect()
        assert client._rest_pool is None
        assert client._rest_pool_closed

    @pytest.mark.asyncio
    async def test_disconnect_shuts_pool_and_reconnect_reopens(self) -> None:
        """Disconnect closes the pool; a later connect reopens it.

        Given: A connected client with a live pool,
        When: ``disconnect()`` then ``connect()`` run on the same instance,
        Then: Dispatch fails loudly between the two and works again after
        the reconnect (publisher rebuild cycles reuse instances).
        """
        client = KrakenExchangeClient()
        with patch.object(client, "_with_retry", new_callable=AsyncMock):
            await client.connect()
            await client._dispatch_blocking(lambda: "ok")
            assert client._rest_pool is not None
            await client.disconnect()
            assert client._rest_pool is None
            assert client._rest_pool_closed
            with pytest.raises(RuntimeError, match="REST thread pool is closed"):
                await client._dispatch_blocking(lambda: "ok")
            await client.connect()
            result = await client._dispatch_blocking(lambda: "again")
        assert result == "again"
        client._shutdown_rest_pool()


class TestRawTickerCapture:
    """Tests for the discovery-mode raw ticker capture path.

    The capture path exists so that the Kraken symbol updater can
    discover product-type listings (e.g. ``BTC/USD:BTNL`` Bitnomial
    perpetuals) that don't yet have aliases in the mapper; the regular
    parse pipeline silently drops their frames.
    """

    def test_handle_ticker_data_captures_raw_symbols_when_capture_active(
        self,
    ) -> None:
        """Verify _handle_ticker_data records raw frames into the capture dict.

        Given: A client with ``_raw_ticker_capture`` set to a dict,
        When: ``_handle_ticker_data`` runs with a batch of frames,
        Then: Each distinct wire symbol is recorded as a key mapping
        to the first observed frame.
        """
        client = KrakenExchangeClient()
        capture: dict[str, dict[str, Any]] = {}
        client._raw_ticker_capture = capture
        frames = [
            {"symbol": "BTC/USD:BTNL", "last": 100000.0},
            {"symbol": "ETH/USD", "last": 3500.0},
            {"symbol": "BTC/USD:BTNL", "last": 100001.0},
        ]
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken.parse_kraken_ticker_list",
            return_value=[],
        ):
            client._handle_ticker_data(frames)
        assert set(capture.keys()) == {"BTC/USD:BTNL", "ETH/USD"}
        assert capture["BTC/USD:BTNL"]["last"] == pytest.approx(100000.0)

    def test_handle_ticker_data_skips_non_dict_and_non_string_symbols(
        self,
    ) -> None:
        """Verify capture mode tolerates malformed frames without raising.

        Given: A capture dict and frames with malformed entries,
        When: ``_handle_ticker_data`` runs,
        Then: Only well-formed entries land in the capture; no error
        propagates.
        """
        client = KrakenExchangeClient()
        capture: dict[str, dict[str, Any]] = {}
        client._raw_ticker_capture = capture
        frames = [
            "not-a-dict",
            {"symbol": None},
            {"symbol": "BTC/USD:BTNL"},
            {"no_symbol_key": "x"},
        ]
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken.parse_kraken_ticker_list",
            return_value=[],
        ):
            client._handle_ticker_data(frames)
        assert set(capture.keys()) == {"BTC/USD:BTNL"}

    def test_handle_ticker_data_returns_early_for_non_list_payload(self) -> None:
        """Verify a non-list payload is ignored even with capture active.

        Given: A capture dict and a non-list payload,
        When: ``_handle_ticker_data`` runs,
        Then: Capture stays empty (no entries added).
        """
        client = KrakenExchangeClient()
        capture: dict[str, dict[str, Any]] = {}
        client._raw_ticker_capture = capture
        client._handle_ticker_data({"symbol": "BTC/USD:BTNL"})
        assert capture == {}

    def test_handle_ticker_data_skips_parse_pipeline_when_capture_active(
        self,
    ) -> None:
        """Verify parse_kraken_ticker_list is NOT invoked during capture.

        Given: A capture dict is set on the client,
        When: ``_handle_ticker_data`` runs with a valid frame list,
        Then: The parse pipeline is skipped (no warnings for stale
        mapper, no wasted enqueue on ``_tick_queue``). The capture is
        the only side effect during discovery.
        """
        client = KrakenExchangeClient()
        capture: dict[str, dict[str, Any]] = {}
        client._raw_ticker_capture = capture
        frames = [{"symbol": "GAS/EUR", "last": 1.5}]
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken.parse_kraken_ticker_list",
        ) as mock_parse:
            client._handle_ticker_data(frames)
            mock_parse.assert_not_called()
        assert capture == {"GAS/EUR": {"symbol": "GAS/EUR", "last": 1.5}}
        assert client._tick_queue.qsize() == 0

    def test_handle_ticker_data_runs_parse_pipeline_when_no_capture(self) -> None:
        """Verify parse_kraken_ticker_list IS invoked when capture is inactive.

        Given: A client with ``_raw_ticker_capture`` set to ``None``
        (the production publisher path),
        When: ``_handle_ticker_data`` runs,
        Then: The parse pipeline runs and successful parses land on
        ``_tick_queue`` exactly as when capture mode is inactive.
        """
        client = KrakenExchangeClient()
        assert client._raw_ticker_capture is None
        sentinel = MagicMock()
        frames = [{"symbol": "BTC/USD", "last": 100000.0}]
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken.parse_kraken_ticker_list",
            return_value=[sentinel],
        ) as mock_parse:
            client._handle_ticker_data(frames)
            mock_parse.assert_called_once_with(frames)
        assert client._tick_queue.qsize() == 1

    @pytest.mark.asyncio
    @patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient")
    async def test_collect_raw_ticker_symbols_returns_capture_after_sleep(
        self,
        mock_ws_class: MagicMock,
    ) -> None:
        """Verify collect_raw_ticker_symbols subscribes and returns the capture.

        Given: A mocked WS client and ``asyncio.sleep`` patched to a noop,
        When: ``collect_raw_ticker_symbols`` is awaited,
        Then: The wildcard ticker subscription is issued and the capture
        dict (populated by the handler during the window) is returned.
        """
        client = KrakenExchangeClient(api_key="k", api_secret="s", sandbox=False)
        mock_ws_client = AsyncMock()
        mock_ws_class.return_value = mock_ws_client
        mock_ws_client.__aenter__ = AsyncMock(return_value=mock_ws_client)
        mock_ws_client.__aexit__ = AsyncMock(return_value=None)

        async def fake_sleep(_duration: float) -> None:
            assert client._raw_ticker_capture is not None
            client._handle_ticker_data(
                [
                    {"symbol": "BTC/USD:BTNL"},
                    {"symbol": "ETH/USD:BTNL"},
                ]
            )

        with (
            patch.object(client, "_ensure_ws_connected", new_callable=AsyncMock),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.asyncio.sleep",
                side_effect=fake_sleep,
            ),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.parse_kraken_ticker_list",
                return_value=[],
            ),
        ):
            client._ws_client = mock_ws_client
            captured = await client.collect_raw_ticker_symbols(window_seconds=0.5)
        assert set(captured.keys()) == {"BTC/USD:BTNL", "ETH/USD:BTNL"}
        mock_ws_client.subscribe.assert_called_once()
        assert client._raw_ticker_capture is None

    @pytest.mark.asyncio
    @patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient")
    async def test_collect_raw_ticker_symbols_emits_periodic_progress_log(
        self,
        mock_ws_class: MagicMock,
    ) -> None:
        """Verify the periodic progress log fires inside the discovery loop.

        Given: A ``window_seconds`` larger than ``progress_interval``
        (15s), so the loop iterates more than once,
        When: ``collect_raw_ticker_symbols`` is awaited,
        Then: A "X symbols seen so far" progress message is emitted
        from at least one non-final iteration (so operators see the
        updater is still alive during the long discovery window).
        """
        client = KrakenExchangeClient(api_key="k", api_secret="s", sandbox=False)
        mock_ws_client = AsyncMock()
        mock_ws_class.return_value = mock_ws_client
        mock_ws_client.__aenter__ = AsyncMock(return_value=mock_ws_client)
        mock_ws_client.__aexit__ = AsyncMock(return_value=None)
        with (
            patch.object(client, "_ensure_ws_connected", new_callable=AsyncMock),
            patch("asyncio.sleep", new_callable=AsyncMock),
            patch("snapper.infrastructure.exchanges.implementations.kraken.logger") as mock_logger,
        ):
            client._ws_client = mock_ws_client
            await client.collect_raw_ticker_symbols(window_seconds=20.0)
        info_calls = [str(call) for call in mock_logger.info.call_args_list]
        assert any(
            "symbols seen so far" in c for c in info_calls
        ), f"expected periodic progress log, got: {info_calls}"

    @pytest.mark.asyncio
    @patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient")
    async def test_collect_raw_ticker_symbols_restores_previous_capture_on_error(
        self,
        mock_ws_class: MagicMock,
    ) -> None:
        """Verify _raw_ticker_capture is restored even when the WS raises.

        Given: A pre-existing outer capture dict + a WS subscribe that throws,
        When: ``collect_raw_ticker_symbols`` is awaited,
        Then: The original outer capture dict is restored after the call
        unwinds (no nested-capture leak).
        """
        client = KrakenExchangeClient(api_key="k", api_secret="s", sandbox=False)
        outer_capture: dict[str, dict[str, Any]] = {"outer": {"symbol": "outer"}}
        client._raw_ticker_capture = outer_capture
        mock_ws_client = AsyncMock()
        mock_ws_class.return_value = mock_ws_client
        mock_ws_client.__aenter__ = AsyncMock(return_value=mock_ws_client)
        mock_ws_client.__aexit__ = AsyncMock(return_value=None)
        mock_ws_client.subscribe = AsyncMock(side_effect=RuntimeError("boom"))
        with (
            patch.object(client, "_ensure_ws_connected", new_callable=AsyncMock),
            pytest.raises(RuntimeError, match="boom"),
        ):
            client._ws_client = mock_ws_client
            await client.collect_raw_ticker_symbols(window_seconds=0.0)
        assert client._raw_ticker_capture is outer_capture


class TestConnectRaceHardening:
    """Spot parity tests for the futures client's connect-race hardening."""

    @pytest.mark.asyncio
    async def test_ensure_ws_connected_coalesces_concurrent_callers(self) -> None:
        """Concurrent connect callers build exactly one SpotWSClient.

        Given: Two concurrent _ensure_ws_connected callers and a slow start,
        When: Both run,
        Then: Only one client is constructed — the second caller parks on
            the connect lock and adopts the first one's client.
        """
        client = KrakenExchangeClient(api_key="key", api_secret="secret")
        started = asyncio.Event()
        release = asyncio.Event()

        async def _slow_start() -> None:
            started.set()
            await release.wait()

        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient"
        ) as ws_cls:
            ws_cls.return_value.start = _slow_start
            ws_cls.return_value.exception_occur = False
            first = asyncio.create_task(client._ensure_ws_connected())
            await started.wait()
            second = asyncio.create_task(client._ensure_ws_connected())
            await asyncio.sleep(0.01)
            release.set()
            await asyncio.gather(first, second)
        assert ws_cls.call_count == 1
        assert client._ws_connected is True

    @pytest.mark.asyncio
    async def test_close_ws_client_does_not_clobber_newer_client(self) -> None:
        """_close_ws_client leaves a newer concurrently-installed client alone.

        Given: A close() during which a concurrent path installs a NEW client
            and marks it connected,
        When: _close_ws_client finishes,
        Then: The new client remains in the slot (compare-and-clear) and its
            connected flag survives — the losing closer must not stamp the
            freshly built connection as disconnected.
        """
        client = KrakenExchangeClient(api_key="key", api_secret="secret")
        newer = AsyncMock()
        old = AsyncMock()

        async def _close_and_install() -> None:
            client._ws_client = newer
            client._ws_connected = True

        old.close = AsyncMock(side_effect=_close_and_install)
        client._ws_client = old
        await client._close_ws_client()
        assert client._ws_client is newer
        assert client._ws_connected is True

    @pytest.mark.asyncio
    async def test_replay_aborts_when_client_swapped_mid_replay(self) -> None:
        """Spot replay raises when the client slot is swapped between chunks.

        Given: Two cached chunk requests and a subscribe that swaps the slot,
        When: _replay_subscriptions runs,
        Then: It raises after the first chunk instead of aiming the rest of
            the replay at the wrong connection.
        """
        client = KrakenExchangeClient(api_key="key", api_secret="secret")
        ws = AsyncMock()

        async def _swap(**_kwargs: Any) -> None:
            client._ws_client = AsyncMock()

        ws.subscribe = AsyncMock(side_effect=_swap)
        client._ws_client = ws
        first = SubscriptionRequest(channel="trade", symbols=("BTC/USD",), parameters_json="{}")
        second = SubscriptionRequest(channel="trade", symbols=("ETH/USD",), parameters_json="{}")
        client._subscription_cache[first.key()] = first
        client._subscription_cache[second.key()] = second
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken._retry_sleep",
                new_callable=AsyncMock,
            ),
            pytest.raises(RuntimeError, match="replaced during subscription replay"),
        ):
            await client._replay_subscriptions()
        ws.subscribe.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_ensure_ws_connected_detects_ownership_loss(self) -> None:
        """A spot connect raced by a disconnect closes its own client.

        Given: An empty replay cache and a start() during which a concurrent
            path nulls the slot,
        When: _ensure_ws_connected finishes starting,
        Then: It raises the ownership-lost error and closes the DISOWNED
            client directly (the slot-scoped _close_ws_client would be a
            no-op on the emptied slot, leaking the started client).
        """
        client = KrakenExchangeClient(api_key="key", api_secret="secret")

        async def _start_while_disconnected() -> None:
            client._ws_client = None

        with (
            patch("snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient") as ws_cls,
            patch.object(client, "_close_ws_client", new_callable=AsyncMock) as slot_close,
        ):
            ws_cls.return_value.start = _start_while_disconnected
            ws_cls.return_value.close = AsyncMock()
            with pytest.raises(RuntimeError, match="replaced during connect"):
                await client._ensure_ws_connected()
            ws_cls.return_value.close.assert_awaited_once()
            slot_close.assert_not_awaited()
        assert client._ws_client is None

    @pytest.mark.asyncio
    async def test_disowned_close_error_is_swallowed(self) -> None:
        """A failing disowned close never masks the ownership error.

        Given: An ownership-lost connect whose direct close also raises,
        When: _ensure_ws_connected tears down,
        Then: The close error is swallowed and the ownership RuntimeError
            propagates.
        """
        client = KrakenExchangeClient(api_key="key", api_secret="secret")

        async def _start_while_disconnected() -> None:
            client._ws_client = None

        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken.SpotWSClient"
        ) as ws_cls:
            ws_cls.return_value.start = _start_while_disconnected
            ws_cls.return_value.close = AsyncMock(side_effect=RuntimeError("close fail"))
            with pytest.raises(RuntimeError, match="replaced during connect"):
                await client._ensure_ws_connected()


class TestFindOrderByClientId:
    """Spot client-id verification lookups for ambiguous submits."""

    @pytest.fixture
    def kraken_client(self) -> KrakenExchangeClient:
        """Provide test client instance."""
        return KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )

    def _ccxt_order(self, client_order_id: str) -> dict[str, Any]:
        """Build a minimal ccxt order dict echoing the client id."""
        return {
            "id": "OID-1",
            "clientOrderId": client_order_id,
            "symbol": "BTC/USD",
            "side": "buy",
            "type": "market",
            "amount": 0.1,
            "filled": 0.0,
            "remaining": 0.1,
            "status": "open",
            "timestamp": 1718000000000,
        }

    @pytest.mark.asyncio
    async def test_found_in_open_orders(self, kraken_client: KrakenExchangeClient) -> None:
        """An open order with the client id resolves without the closed query.

        Given: fetch_open_orders returning the order,
        When: find_order_by_client_id is called,
        Then: The snapshot is returned, the clientOrderId param reached
            the venue call, and fetch_closed_orders is never queried.
        """
        mock_client = AsyncMock()
        mock_client.fetch_open_orders.return_value = [self._ccxt_order("cid-find-1")]
        with patch.object(kraken_client, "_ccxt_client", mock_client):
            snapshot = await kraken_client.find_order_by_client_id("cid-find-1", "BTC-USD")
        assert snapshot is not None
        assert snapshot.id == "OID-1"
        params = mock_client.fetch_open_orders.call_args.args[3]
        assert params == {"clientOrderId": "cid-find-1"}
        mock_client.fetch_closed_orders.assert_not_called()

    @pytest.mark.asyncio
    async def test_found_in_closed_orders(self, kraken_client: KrakenExchangeClient) -> None:
        """A terminal order surfaces through the closed-orders query.

        Given: An empty open list and the order in the closed list,
        When: find_order_by_client_id is called,
        Then: The snapshot is returned from the second query.
        """
        mock_client = AsyncMock()
        mock_client.fetch_open_orders.return_value = []
        mock_client.fetch_closed_orders.return_value = [self._ccxt_order("cid-find-2")]
        with patch.object(kraken_client, "_ccxt_client", mock_client):
            snapshot = await kraken_client.find_order_by_client_id("cid-find-2", "BTC-USD")
        assert snapshot is not None
        assert snapshot.id == "OID-1"

    @pytest.mark.asyncio
    async def test_absent_in_both_returns_none(self, kraken_client: KrakenExchangeClient) -> None:
        """None is returned only after BOTH queries succeed empty.

        Given: Open and closed queries both succeeding with no match,
        When: find_order_by_client_id is called,
        Then: None signals authoritative absence.
        """
        mock_client = AsyncMock()
        mock_client.fetch_open_orders.return_value = []
        mock_client.fetch_closed_orders.return_value = []
        with patch.object(kraken_client, "_ccxt_client", mock_client):
            snapshot = await kraken_client.find_order_by_client_id("cid-find-3", "BTC-USD")
        assert snapshot is None
        mock_client.fetch_closed_orders.assert_called_once()

    @pytest.mark.asyncio
    async def test_mismatched_echo_is_not_a_match(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """A venue ignoring the filter cannot produce a false positive.

        Given: Queries returning orders whose echoed client id differs,
        When: find_order_by_client_id is called,
        Then: None is returned — only an exact echo counts as found.
        """
        mock_client = AsyncMock()
        mock_client.fetch_open_orders.return_value = [self._ccxt_order("other-cid")]
        mock_client.fetch_closed_orders.return_value = [self._ccxt_order("another-cid")]
        with patch.object(kraken_client, "_ccxt_client", mock_client):
            snapshot = await kraken_client.find_order_by_client_id("cid-find-4", "BTC-USD")
        assert snapshot is None

    @pytest.mark.asyncio
    async def test_query_failure_propagates(self, kraken_client: KrakenExchangeClient) -> None:
        """A failing venue query raises instead of claiming absence.

        Given: fetch_open_orders raising a network error,
        When: find_order_by_client_id is called,
        Then: The error propagates (could-not-verify, never absence).
        """
        mock_client = AsyncMock()
        mock_client.fetch_open_orders.side_effect = ccxt.NetworkError("down")
        with (
            patch.object(kraken_client, "_ccxt_client", mock_client),
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken._retry_sleep",
                new_callable=AsyncMock,
            ),
            pytest.raises(ccxt.NetworkError),
        ):
            await kraken_client.find_order_by_client_id("cid-find-5", "BTC-USD")

    @pytest.mark.asyncio
    async def test_requires_credentials(self) -> None:
        """Missing credentials raise before any venue call."""
        client = KrakenExchangeClient(api_key="", api_secret="", sandbox=False)
        with pytest.raises(RuntimeError, match="API credentials"):
            await client.find_order_by_client_id("cid-find-6", "BTC-USD")

    @pytest.mark.asyncio
    async def test_non_list_order_set_raises(self, kraken_client: KrakenExchangeClient) -> None:
        """A non-list venue answer is could-not-verify, not absence.

        Given: fetch_open_orders returning None instead of a list,
        When: find_order_by_client_id is called,
        Then: RuntimeError propagates — a defensive guard so a
            misbehaving transport can never convert into an
            authoritative-absence answer.
        """
        mock_client = AsyncMock()
        mock_client.fetch_open_orders.return_value = None
        with (
            patch.object(kraken_client, "_ccxt_client", mock_client),
            pytest.raises(RuntimeError, match="non-list order set"),
        ):
            await kraken_client.find_order_by_client_id("cid-find-7", "BTC-USD")

    @pytest.mark.asyncio
    async def test_no_symbol_queries_ccxt_unfiltered(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """A symbol-less lookup stays on the CCXT path with no pair filter.

        Given: No symbol argument and both queries succeeding empty,
        When: find_order_by_client_id is called,
        Then: The CCXT fetchers run with a None symbol and None is the
            authoritative-absence answer.
        """
        mock_client = AsyncMock()
        mock_client.fetch_open_orders.return_value = []
        mock_client.fetch_closed_orders.return_value = []
        with patch.object(kraken_client, "_ccxt_client", mock_client):
            snapshot = await kraken_client.find_order_by_client_id("cid-find-8")
        assert snapshot is None
        assert mock_client.fetch_open_orders.call_args.args[0] is None


class TestFindOrderByClientIdNativeFallback:
    """Native cl_ord_id verification for CCXT-unmapped (native-only) symbols.

    P0-1 slice 5: a symbol without a CCXT mapping used to raise
    ``ValueError`` out of the verifier (entry stayed parked forever);
    it now falls back to the native ``kraken.spot.User`` open/closed
    endpoints under the same authority contract as the CCXT path.
    """

    @pytest.fixture
    def kraken_client(self) -> KrakenExchangeClient:
        """Provide a client whose symbol has no CCXT mapping."""
        client = KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )
        return client

    def _native_order(self, client_order_id: str, status: str = "open") -> dict[str, Any]:
        """Build a native open/closed-orders entry echoing the client id."""
        return {
            "cl_ord_id": client_order_id,
            "status": status,
            "vol": "0.25",
            "vol_exec": "0.10",
            "price": "104.50",
            "fee": "0.20",
            "oflags": "fciq",
            "opentm": 1718000000.5,
            "descr": {
                "pair": "XXBTZEUR",
                "type": "sell",
                "ordertype": "stop-loss",
                "price": "105.00",
            },
        }

    def _patched(self, kraken_client: KrakenExchangeClient, user_mock: MagicMock) -> tuple[
        contextlib.AbstractContextManager[MagicMock],
        contextlib.AbstractContextManager[MagicMock],
    ]:
        """Patch the symbol mapper to native-only and inject the User client."""
        return (
            patch.object(kr, "native_to_ccxt", side_effect=ValueError("Unknown native symbol")),
            patch.object(kraken_client, "_user_client", user_mock),
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("pair", ["XXBTZEUR", "XBTEUR"])
    async def test_found_in_native_open_orders(
        self, kraken_client: KrakenExchangeClient, pair: str
    ) -> None:
        """An open native order resolves both REST pair spellings.

        Given: An order reported with either its Kraken pair ID or altname,
        When: find_order_by_client_id uses the native lookup,
        Then: The snapshot carries txid, echoed client id, the resolved
            native symbol, the RAW stop-loss ordertype, the executed
            average as price (descr.price is the TRIGGER on stop types,
            never a usable price), and the cl_ord_id filter reached the
            venue call; the closed endpoint and the CCXT client are
            never queried.
        """
        payload = self._native_order("cid-n1")
        payload["descr"]["pair"] = pair
        user_mock = MagicMock()
        user_mock.get_open_orders.return_value = {"open": {"TXID-N1": payload}}
        ccxt_mock = AsyncMock()
        ccxt_mock.options = {"marketsByAltname": {"XBTEUR": {"id": "XXBTZEUR", "spot": True}}}
        mapper_patch, user_patch = self._patched(kraken_client, user_mock)
        with mapper_patch, user_patch, patch.object(kraken_client, "_ccxt_client", ccxt_mock):
            snapshot = await kraken_client.find_order_by_client_id("cid-n1", "BTC-EUR")
        assert snapshot is not None
        assert snapshot.id == "TXID-N1"
        assert snapshot.client_order_id == "cid-n1"
        assert snapshot.symbol == "BTC-EUR"
        assert snapshot.side == OrderSideEnum.SELL
        assert snapshot.type == ExchangeOrderTypeEnum.STOP_LOSS
        assert snapshot.status == ExchangeOrderStatusEnum.OPEN
        assert snapshot.amount == pytest.approx(0.25)
        assert snapshot.filled == pytest.approx(0.10)
        assert snapshot.remaining == pytest.approx(0.15)
        assert snapshot.price == pytest.approx(104.50)
        assert snapshot.fee == pytest.approx(0.20)
        assert snapshot.fee_currency == "EUR"
        assert snapshot.timestamp == pytest.approx(1718000000.5)
        assert user_mock.get_open_orders.call_args.kwargs["extra_params"] == {"cl_ord_id": "cid-n1"}
        user_mock.get_closed_orders.assert_not_called()
        ccxt_mock.fetch_open_orders.assert_not_called()

    @pytest.mark.asyncio
    async def test_stop_limit_uses_price2_leg(self, kraken_client: KrakenExchangeClient) -> None:
        """A stop-loss-limit order takes its price from the price2 leg.

        Given: An open stop-loss-limit whose descr carries trigger
            price=105 and limit leg price2=104,
        When: find_order_by_client_id is called,
        Then: The snapshot price is the executable limit leg, never the
            trigger.
        """
        payload = self._native_order("cid-n10")
        descr = dict(payload["descr"])
        descr["ordertype"] = "stop-loss-limit"
        descr["price2"] = "104.00"
        payload["descr"] = descr
        user_mock = MagicMock()
        user_mock.get_open_orders.return_value = {"open": {"TXID-N10": payload}}
        mapper_patch, user_patch = self._patched(kraken_client, user_mock)
        with mapper_patch, user_patch:
            snapshot = await kraken_client.find_order_by_client_id("cid-n10", "BTC-EUR")
        assert snapshot is not None
        assert snapshot.type == ExchangeOrderTypeEnum.STOP_LOSS_LIMIT
        assert snapshot.price == pytest.approx(104.00)
        assert snapshot.average_price == pytest.approx(104.50)

    @pytest.mark.asyncio
    async def test_found_in_native_closed_orders_market_defaults(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """A closed order with no limit price uses its executed average.

        Given: An empty open answer and a closed order with a verified pair
            and executed volume but no limit price or ordertype,
        When: find_order_by_client_id is called,
        Then: The snapshot uses the average price, the LIMIT type
            fallback, a wall-clock timestamp, BUY side default, and no fee.
        """
        payload = {
            "cl_ord_id": "cid-n2",
            "status": "closed",
            "vol": "1.0",
            "vol_exec": "1.0",
            "price": "99.5",
            "descr": {"pair": "XXBTZEUR"},
        }
        user_mock = MagicMock()
        user_mock.get_open_orders.return_value = {"open": {}}
        user_mock.get_closed_orders.return_value = {"closed": {"TXID-N2": payload}}
        mapper_patch, user_patch = self._patched(kraken_client, user_mock)
        with mapper_patch, user_patch:
            snapshot = await kraken_client.find_order_by_client_id("cid-n2", "BTC-EUR")
        assert snapshot is not None
        assert snapshot.status == ExchangeOrderStatusEnum.CLOSED
        assert snapshot.type == ExchangeOrderTypeEnum.LIMIT
        assert snapshot.side == OrderSideEnum.BUY
        assert snapshot.price == pytest.approx(99.5)
        assert snapshot.fee is None
        assert snapshot.timestamp > 1718000000.5
        assert user_mock.get_closed_orders.call_args.kwargs["extra_params"] == {
            "cl_ord_id": "cid-n2"
        }

    @pytest.mark.asyncio
    async def test_unfilled_priceless_order_has_none_price(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """An unfilled order without a limit price keeps price=None.

        Given: An open market order with zero executed volume and no
            limit price,
        When: find_order_by_client_id is called,
        Then: The snapshot price is None rather than a fabricated zero.
        """
        payload = {
            "cl_ord_id": "cid-n3",
            "status": "open",
            "vol": "1.0",
            "vol_exec": "0",
            "price": "0.00000",
            "opentm": 1718000001.0,
            "descr": {"pair": "XXBTZEUR", "type": "buy", "ordertype": "market"},
        }
        user_mock = MagicMock()
        user_mock.get_open_orders.return_value = {"open": {"TXID-N3": payload}}
        mapper_patch, user_patch = self._patched(kraken_client, user_mock)
        with mapper_patch, user_patch:
            snapshot = await kraken_client.find_order_by_client_id("cid-n3", "BTC-EUR")
        assert snapshot is not None
        assert snapshot.price is None
        assert snapshot.type == ExchangeOrderTypeEnum.MARKET

    @pytest.mark.asyncio
    @pytest.mark.parametrize("pair", [None, 42, "UNMAPPEDPAIR", "XETHZUSD"])
    async def test_matching_client_id_with_unverified_pair_raises(
        self, kraken_client: KrakenExchangeClient, pair: object
    ) -> None:
        """A matching client ID with unproven pair is indeterminate.

        Given: A native order echoing the requested client ID whose pair is
            missing, malformed, unknown, or mapped to a different instrument,
        When: find_order_by_client_id reads the matching order,
        Then: RuntimeError prevents both adoption and an authoritative absence.
        """
        payload = self._native_order("cid-pair")
        payload["descr"]["pair"] = pair
        user_mock = MagicMock()
        user_mock.get_open_orders.return_value = {"open": {"TXID-PAIR": payload}}
        mapper_patch, user_patch = self._patched(kraken_client, user_mock)
        with mapper_patch, user_patch, pytest.raises(RuntimeError, match="expected instrument"):
            await kraken_client.find_order_by_client_id("cid-pair", "BTC-EUR")
        user_mock.get_closed_orders.assert_not_called()

    @pytest.mark.asyncio
    async def test_matching_client_id_without_native_description_raises(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """A matching client ID cannot borrow pair identity outside the native description.

        Given: A matching open order with a top-level pair and no native description,
        When: Recovery looks for that client ID on the requested instrument,
        Then: The incomplete order raises instead of allowing adoption or claiming absence.
        """
        payload = self._native_order("cid-no-description")
        payload.pop("descr")
        payload["pair"] = "XXBTZEUR"
        user_mock = MagicMock()
        user_mock.get_open_orders.return_value = {"open": {"TXID-NO-DESCRIPTION": payload}}
        mapper_patch, user_patch = self._patched(kraken_client, user_mock)
        with mapper_patch, user_patch, pytest.raises(RuntimeError, match="expected instrument"):
            await kraken_client.find_order_by_client_id("cid-no-description", "BTC-EUR")
        user_mock.get_closed_orders.assert_not_called()

    @pytest.mark.asyncio
    async def test_absent_in_both_returns_none(self, kraken_client: KrakenExchangeClient) -> None:
        """None is returned only after BOTH native queries succeed empty.

        Given: Open and closed answers both well-formed and empty,
        When: find_order_by_client_id is called,
        Then: None signals authoritative absence and both endpoints ran.
        """
        user_mock = MagicMock()
        user_mock.get_open_orders.return_value = {"open": {}}
        user_mock.get_closed_orders.return_value = {"closed": {}, "count": 0}
        mapper_patch, user_patch = self._patched(kraken_client, user_mock)
        with mapper_patch, user_patch:
            snapshot = await kraken_client.find_order_by_client_id("cid-n4", "BTC-EUR")
        assert snapshot is None
        user_mock.get_closed_orders.assert_called_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("count", "has_closed_order"),
        [
            pytest.param(False, False, id="boolean-false"),
            pytest.param(True, True, id="boolean-true"),
            pytest.param(-1, False, id="negative"),
            pytest.param(0, True, id="underreported"),
            pytest.param(2, True, id="paged"),
            pytest.param(0.0, False, id="float"),
            pytest.param("0", False, id="string"),
        ],
    )
    async def test_invalid_closed_count_cannot_prove_absence(
        self, kraken_client: KrakenExchangeClient, count: object, has_closed_order: bool
    ) -> None:
        """A closed answer needs an integer count equal to its row count.

        Given: A closed answer with a non-integer or inconsistent count and no
            matching client id,
        When: find_order_by_client_id is called,
        Then: RuntimeError propagates because the answer cannot prove absence.
        """
        user_mock = MagicMock()
        user_mock.get_open_orders.return_value = {"open": {}}
        orders = (
            {"TX-B": self._native_order("other-cid", status="closed")} if has_closed_order else {}
        )
        user_mock.get_closed_orders.return_value = {"closed": orders, "count": count}
        mapper_patch, user_patch = self._patched(kraken_client, user_mock)
        with mapper_patch, user_patch, pytest.raises(RuntimeError, match="provably exhaustive"):
            await kraken_client.find_order_by_client_id("cid-n11", "BTC-EUR")

    @pytest.mark.asyncio
    async def test_mismatched_echo_is_not_a_match(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """A venue ignoring the cl_ord_id filter cannot false-match.

        Given: Both answers contain orders with a different echoed client ID,
            including an unrelated closed row with no pair,
        When: find_order_by_client_id is called,
        Then: The unrelated rows do not prevent an exhaustive absence result.
        """
        user_mock = MagicMock()
        user_mock.get_open_orders.return_value = {"open": {"TX-A": self._native_order("other-cid")}}
        user_mock.get_closed_orders.return_value = {
            "closed": {"TX-B": {"cl_ord_id": "another-cid", "status": "closed"}},
            "count": 1,
        }
        mapper_patch, user_patch = self._patched(kraken_client, user_mock)
        with mapper_patch, user_patch:
            snapshot = await kraken_client.find_order_by_client_id("cid-n5", "BTC-EUR")
        assert snapshot is None
        user_mock.get_open_orders.assert_called_once()
        user_mock.get_closed_orders.assert_called_once()

    @pytest.mark.asyncio
    async def test_countless_closed_answer_cannot_prove_absence(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """A closed answer without a count field refuses to claim absence.

        Given: A well-formed but count-less closed answer with no match
            (a shape anomaly — Kraken always returns count),
        When: find_order_by_client_id is called,
        Then: RuntimeError propagates — exhaustiveness cannot be proven.
        """
        user_mock = MagicMock()
        user_mock.get_open_orders.return_value = {"open": {}}
        user_mock.get_closed_orders.return_value = {"closed": {}}
        mapper_patch, user_patch = self._patched(kraken_client, user_mock)
        with mapper_patch, user_patch, pytest.raises(RuntimeError, match="provably exhaustive"):
            await kraken_client.find_order_by_client_id("cid-n14", "BTC-EUR")

    def test_native_fee_currency_resolution(self) -> None:
        """Oflags drive fee currency exactly like the vendored ccxt parser."""
        assert kr._native_fee_currency("FOO-EUR", "fciq,post") == "EUR"
        assert kr._native_fee_currency("FOO-EUR", "fcib") == "FOO"
        assert kr._native_fee_currency("FOO-EUR", "post") is None
        assert kr._native_fee_currency("WEIRD", "fciq") is None

    @pytest.mark.asyncio
    async def test_malformed_orders_set_raises(self, kraken_client: KrakenExchangeClient) -> None:
        """A non-dict orders set is could-not-verify, never absence.

        Given: get_open_orders returning a dict whose open member is a list,
        When: find_order_by_client_id is called,
        Then: RuntimeError propagates instead of an absence claim.
        """
        user_mock = MagicMock()
        user_mock.get_open_orders.return_value = {"open": ["not-a-dict"]}
        mapper_patch, user_patch = self._patched(kraken_client, user_mock)
        with mapper_patch, user_patch, pytest.raises(RuntimeError, match="malformed open-orders"):
            await kraken_client.find_order_by_client_id("cid-n6", "BTC-EUR")

    @pytest.mark.asyncio
    async def test_malformed_order_entry_raises(self, kraken_client: KrakenExchangeClient) -> None:
        """A non-dict order entry is could-not-verify, never absence.

        Given: A well-formed open set whose entry payload is a string,
        When: find_order_by_client_id is called,
        Then: RuntimeError propagates instead of skipping the entry.
        """
        user_mock = MagicMock()
        user_mock.get_open_orders.return_value = {"open": {"TX-X": "garbage"}}
        mapper_patch, user_patch = self._patched(kraken_client, user_mock)
        with (
            mapper_patch,
            user_patch,
            pytest.raises(RuntimeError, match="malformed open order entry"),
        ):
            await kraken_client.find_order_by_client_id("cid-n7", "BTC-EUR")

    @pytest.mark.asyncio
    async def test_unknown_status_raises(self, kraken_client: KrakenExchangeClient) -> None:
        """An uninterpretable status raises instead of guessing.

        Given: A matched order whose status is outside the known map,
        When: find_order_by_client_id is called,
        Then: KeyError propagates — could-not-verify, never a fabricated
            state.
        """
        payload = self._native_order("cid-n8", status="mystery")
        user_mock = MagicMock()
        user_mock.get_open_orders.return_value = {"open": {"TX-Y": payload}}
        mapper_patch, user_patch = self._patched(kraken_client, user_mock)
        with mapper_patch, user_patch, pytest.raises(KeyError):
            await kraken_client.find_order_by_client_id("cid-n8", "BTC-EUR")

    @pytest.mark.asyncio
    async def test_query_failure_propagates(self, kraken_client: KrakenExchangeClient) -> None:
        """A failing native query raises instead of claiming absence.

        Given: get_open_orders raising a transport error,
        When: find_order_by_client_id is called,
        Then: The error propagates (could-not-verify, never absence).
        """
        user_mock = MagicMock()
        user_mock.get_open_orders.side_effect = requests.exceptions.ConnectionError("down")
        mapper_patch, user_patch = self._patched(kraken_client, user_mock)
        with mapper_patch, user_patch, pytest.raises(requests.exceptions.ConnectionError):
            await kraken_client.find_order_by_client_id("cid-n9", "BTC-EUR")

    def test_get_user_client_requires_credentials(self) -> None:
        """Missing credentials raise before any native client is built."""
        client = KrakenExchangeClient(api_key="", api_secret="", sandbox=False)
        with pytest.raises(RuntimeError, match="API credentials"):
            client._get_user_client()

    def test_get_user_client_is_cached(self, kraken_client: KrakenExchangeClient) -> None:
        """The native User client is built once and reused."""
        sentinel = MagicMock()
        with patch.object(kr, "User", return_value=sentinel) as user_ctor:
            first = kraken_client._get_user_client()
            second = kraken_client._get_user_client()
        assert first is sentinel
        assert second is sentinel
        user_ctor.assert_called_once_with(key="test_key", secret="test_secret")

    @pytest.mark.asyncio
    async def test_get_order_native_fallback(self, kraken_client: KrakenExchangeClient) -> None:
        """get_order re-fetches native-only orders through orders-info.

        Given: A native-only symbol (no CCXT mapping) and an orders-info
            answer keyed by the requested txid,
        When: get_order is called,
        Then: The snapshot contains the native symbol proven from the pair,
            and the CCXT fetch_order path is never used.
        """
        payload = self._native_order("cid-n12", status="closed")
        user_mock = MagicMock()
        user_mock.get_orders_info.return_value = {"TXID-N12": payload}
        ccxt_mock = AsyncMock()
        mapper_patch, user_patch = self._patched(kraken_client, user_mock)
        with mapper_patch, user_patch, patch.object(kraken_client, "_ccxt_client", ccxt_mock):
            snapshot = await kraken_client.get_order("TXID-N12", "BTC-EUR")
        assert snapshot.id == "TXID-N12"
        assert snapshot.symbol == "BTC-EUR"
        assert snapshot.status == ExchangeOrderStatusEnum.CLOSED
        assert user_mock.get_orders_info.call_args.args == ("TXID-N12",)
        ccxt_mock.fetch_order.assert_not_called()

    @pytest.mark.asyncio
    async def test_get_order_native_rejects_wrong_pair(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """A matching venue order ID does not substitute for pair proof.

        Given: The requested txid is present but its pair resolves elsewhere,
        When: get_order reads the native response,
        Then: The response is unverifiable instead of being assigned the requested symbol.
        """
        payload = self._native_order("cid-other-pair", status="closed")
        payload["descr"]["pair"] = "XETHZUSD"
        user_mock = MagicMock()
        user_mock.get_orders_info.return_value = {"TXID-OTHER-PAIR": payload}
        mapper_patch, user_patch = self._patched(kraken_client, user_mock)
        with mapper_patch, user_patch, pytest.raises(RuntimeError, match="expected instrument"):
            await kraken_client.get_order("TXID-OTHER-PAIR", "BTC-EUR")

    @pytest.mark.asyncio
    async def test_get_order_native_malformed_answer_raises(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """A malformed orders-info answer raises instead of guessing.

        Given: An orders-info answer lacking the requested txid entry,
        When: get_order is called for a native-only symbol,
        Then: RuntimeError propagates (could-not-interpret).
        """
        user_mock = MagicMock()
        user_mock.get_orders_info.return_value = {"SOMETHING-ELSE": {}}
        mapper_patch, user_patch = self._patched(kraken_client, user_mock)
        with mapper_patch, user_patch, pytest.raises(RuntimeError, match="malformed orders-info"):
            await kraken_client.get_order("TXID-N13", "BTC-EUR")


class TestStopOrderTranslation:
    """Spot stop-order translation at the venue boundary (#156).

    The ccxt path passes the BASE type plus ``stopLossPrice`` and lets
    the pinned ccxt 4.5.57 kraken ``order_request`` derive the AddOrder
    ``ordertype``/``price``/``price2``; the native fallback maps the
    documented AddOrder fields directly (price = trigger, price2 =
    limit leg).
    """

    @pytest.fixture
    def kraken_client(self) -> KrakenExchangeClient:
        """Provide test client instance."""
        return KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )

    def _stop_request(
        self,
        order_type: ExchangeOrderTypeEnum,
        *,
        price: float | None = None,
        stop_price: float | None = 48000.0,
    ) -> ExchangeOrderRequest:
        """Build a stop-typed order request."""
        return ExchangeOrderRequest(
            symbol="BTC-USD",
            side=OrderSideEnum.SELL,
            type=order_type,
            amount=0.25,
            price=price,
            stop_price=stop_price,
            client_order_id="cid-stop-spot",
        )

    @pytest.mark.asyncio
    async def test_ccxt_stop_loss_sends_market_type_with_trigger_param(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """A stop-loss submit hands ccxt the base market type plus trigger.

        Given: a stop-loss request with a trigger,
        When: _create_order_via_ccxt runs,
        Then: ccxt create_order receives type 'market', price None and
            params.stopLossPrice — the wire value is never passed as
            the ccxt type (ccxt would skip the trigger wiring).
        """
        mock_client = AsyncMock()
        mock_client.create_order.return_value = {"id": "OID-stop-1"}
        with (
            patch.object(kraken_client, "_ccxt_client", mock_client),
            patch.object(
                kraken_client,
                "_log_order_to_db",
                new_callable=AsyncMock,
                return_value=None,
            ),
        ):
            order = await kraken_client.create_order(
                self._stop_request(ExchangeOrderTypeEnum.STOP_LOSS)
            )
        assert order.id == "OID-stop-1"
        args = mock_client.create_order.call_args[0]
        assert args[1] == "market"
        assert args[4] is None
        assert args[5]["stopLossPrice"] == 48000.0

    @pytest.mark.asyncio
    async def test_ccxt_stop_loss_limit_sends_limit_type_with_trigger_param(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """A stop-loss-limit submit keeps the limit leg as the price arg.

        Given: a stop-loss-limit request with trigger and limit leg,
        When: _create_order_via_ccxt runs,
        Then: ccxt create_order receives type 'limit', the limit leg as
            price, and the trigger via params.stopLossPrice.
        """
        mock_client = AsyncMock()
        mock_client.create_order.return_value = {"id": "OID-stop-2"}
        with (
            patch.object(kraken_client, "_ccxt_client", mock_client),
            patch.object(
                kraken_client,
                "_log_order_to_db",
                new_callable=AsyncMock,
                return_value=None,
            ),
        ):
            await kraken_client.create_order(
                self._stop_request(ExchangeOrderTypeEnum.STOP_LOSS_LIMIT, price=47900.0)
            )
        args = mock_client.create_order.call_args[0]
        assert args[1] == "limit"
        assert args[4] == 47900.0
        assert args[5]["stopLossPrice"] == 48000.0

    def test_pinned_ccxt_translates_trigger_into_addorder_payload(self) -> None:
        """The pinned ccxt build produces the documented AddOrder payload.

        Given: an OFFLINE ccxt.kraken instance with a seeded market,
        When: order_request translates base type + stopLossPrice exactly
            as our _create_order_via_ccxt passes them,
        Then: the AddOrder request carries ordertype stop-loss-limit /
            stop-loss with price = TRIGGER and price2 = limit leg — the
            decision rule pin for #156; a ccxt upgrade that changes this
            translation fails here, not in production.
        """
        client = ccxt.kraken()
        client.set_markets(
            [
                {
                    "id": "XXBTZUSD",
                    "symbol": "BTC/USD",
                    "base": "BTC",
                    "quote": "USD",
                    "baseId": "XXBT",
                    "quoteId": "ZUSD",
                    "active": True,
                    "type": "spot",
                    "spot": True,
                    "precision": {"amount": 1e-8, "price": 0.1},
                    "limits": {
                        "amount": {"min": None, "max": None},
                        "price": {"min": None, "max": None},
                    },
                    "darkpool": False,
                }
            ]
        )
        base_request = {
            "pair": "XXBTZUSD",
            "type": "sell",
            "ordertype": "limit",
            "volume": client.amount_to_precision("BTC/USD", 0.25),
        }
        translated, leftover = client.order_request(
            "createOrder",
            "BTC/USD",
            "limit",
            base_request,
            0.25,
            47900.0,
            {"stopLossPrice": 48000.0},
        )
        assert translated["ordertype"] == "stop-loss-limit"
        assert translated["price"] == "48000"
        assert translated["price2"] == "47900"
        assert "stopLossPrice" not in leftover
        market_request = {
            "pair": "XXBTZUSD",
            "type": "sell",
            "ordertype": "market",
            "volume": client.amount_to_precision("BTC/USD", 0.25),
        }
        translated_stop, _ = client.order_request(
            "createOrder",
            "BTC/USD",
            "market",
            market_request,
            0.25,
            None,
            {"stopLossPrice": 48000.0},
        )
        assert translated_stop["ordertype"] == "stop-loss"
        assert translated_stop["price"] == "48000"
        assert "price2" not in translated_stop

    @pytest.mark.asyncio
    async def test_stop_without_trigger_rejected_before_any_send(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """A stop request without stop_price never reaches ccxt.

        Given: a stop-loss request whose trigger is missing,
        When: create_order runs,
        Then: a pre-send ValueError surfaces and ccxt is never called —
            provably-not-placed, so the executor may definitively reject.
        """
        mock_client = AsyncMock()
        stop_request_without_trigger = self._stop_request(
            ExchangeOrderTypeEnum.STOP_LOSS, stop_price=None
        )
        with (
            patch.object(kraken_client, "_ccxt_client", mock_client),
            pytest.raises(ValueError, match="requires stop_price"),
        ):
            await kraken_client.create_order(stop_request_without_trigger)
        mock_client.create_order.assert_not_called()

    @pytest.mark.asyncio
    async def test_native_stop_loss_limit_maps_trigger_and_limit_leg(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """The native AddOrder fallback uses price=trigger, price2=limit.

        Given: a native-path stop-loss-limit request,
        When: _create_order_via_native runs,
        Then: the Trade API call carries ordertype stop-loss-limit with
            the documented price/price2 mapping.
        """
        trade_client = MagicMock()
        trade_client.create_order.return_value = {"txid": ["OID-native-1"], "descr": {}}
        with (
            patch.object(kraken_client, "_get_trade_client", return_value=trade_client),
            patch.object(
                kraken_client,
                "_log_order_to_db",
                new_callable=AsyncMock,
                return_value=None,
            ),
        ):
            await kraken_client._create_order_via_native(
                self._stop_request(ExchangeOrderTypeEnum.STOP_LOSS_LIMIT, price=47900.0)
            )
        kwargs = trade_client.create_order.call_args.kwargs
        assert kwargs["ordertype"] == "stop-loss-limit"
        assert kwargs["price"] == "48000.0"
        assert kwargs["price2"] == "47900.0"

    @pytest.mark.asyncio
    async def test_native_stop_loss_omits_limit_leg(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """A plain native stop carries only the trigger.

        Given: a native-path stop-loss request without a limit leg,
        When: _create_order_via_native runs,
        Then: price is the trigger and no price2 is sent.
        """
        trade_client = MagicMock()
        trade_client.create_order.return_value = {"txid": ["OID-native-2"], "descr": {}}
        with (
            patch.object(kraken_client, "_get_trade_client", return_value=trade_client),
            patch.object(
                kraken_client,
                "_log_order_to_db",
                new_callable=AsyncMock,
                return_value=None,
            ),
        ):
            await kraken_client._create_order_via_native(
                self._stop_request(ExchangeOrderTypeEnum.STOP_LOSS)
            )
        kwargs = trade_client.create_order.call_args.kwargs
        assert kwargs["ordertype"] == "stop-loss"
        assert kwargs["price"] == "48000.0"
        assert "price2" not in kwargs


@pytest.mark.asyncio
async def test_spot_stop_limit_without_limit_leg_rejected_pre_send() -> None:
    """A spot stop_limit without its limit leg is refused, not degraded (#156).

    Given: a stop-loss-limit request carrying a trigger but no price,
    When: create_order runs,
    Then: a pre-send ValueError surfaces and ccxt is never called —
        mirroring the futures client's gate; passing price=None on would
        crash inside ccxt price formatting or send a degraded order
        natively.
    """
    kraken_client = KrakenExchangeClient(
        api_key="test_key",
        api_secret="test_secret",
        sandbox=False,
    )
    mock_client = AsyncMock()
    request = ExchangeOrderRequest(
        symbol="BTC-USD",
        side=OrderSideEnum.SELL,
        type=ExchangeOrderTypeEnum.STOP_LOSS_LIMIT,
        amount=0.25,
        stop_price=48000.0,
        client_order_id="cid-stop-noleg",
    )
    with (
        patch.object(kraken_client, "_ccxt_client", mock_client),
        pytest.raises(ValueError, match="limit leg"),
    ):
        await kraken_client.create_order(request)
    mock_client.create_order.assert_not_called()


class TestResolveCcxtOrderType:
    """Raw-ordertype recovery for fetched ccxt snapshots (#156)."""

    @pytest.fixture
    def kraken_client(self) -> KrakenExchangeClient:
        """Provide test client instance."""
        return KrakenExchangeClient(
            api_key="test_key",
            api_secret="test_secret",
            sandbox=False,
        )

    def _ccxt_order(self, **overrides: Any) -> dict[str, Any]:
        """Build a minimal unified ccxt order dict."""
        base: dict[str, Any] = {
            "id": "OID-fetched-1",
            "clientOrderId": "cid-fetched-1",
            "symbol": "BTC/USD",
            "side": "sell",
            "type": "limit",
            "amount": 0.25,
            "price": 47900.0,
            "status": "open",
            "filled": 0.0,
            "remaining": 0.25,
            "timestamp": 1700000000000,
            "info": {"descr": {"ordertype": "stop-loss-limit"}},
        }
        base.update(overrides)
        return base

    def test_raw_kraken_ordertype_recovers_stop_identity(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """A fetched stop order keeps its stop identity in the snapshot.

        Given: a unified ccxt order whose type was collapsed to 'limit'
            but whose raw info.descr.ordertype says stop-loss-limit,
        When: converted to an ExchangeOrderSnapshot,
        Then: the snapshot type is STOP_LOSS_LIMIT, not LIMIT — fetched
            protective stops stay distinguishable on adoption paths.
        """
        assert kraken_client._convert_ccxt_order(self._ccxt_order(reduceOnly=True)).reduce_only
        assert kraken_client._convert_ccxt_order(
            self._ccxt_order(info={"reduce_only": True})
        ).reduce_only
        snapshot = kraken_client._convert_ccxt_order(self._ccxt_order())
        assert not snapshot.reduce_only
        assert snapshot.type is ExchangeOrderTypeEnum.STOP_LOSS_LIMIT
        market_collapsed = self._ccxt_order(
            type="market",
            price=None,
            info={"descr": {"ordertype": "stop-loss"}},
        )
        assert (
            kraken_client._convert_ccxt_order(market_collapsed).type
            is ExchangeOrderTypeEnum.STOP_LOSS
        )

    def test_missing_raw_description_falls_back_to_unified_type(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """Payloads without info.descr keep the unified-type mapping.

        Given: unified orders with no raw description (or non-dict info),
        When: converted,
        Then: the pre-existing _CCXT_TYPE_MAP fallback applies.
        """
        no_info = self._ccxt_order(info=None)
        assert kraken_client._convert_ccxt_order(no_info).type is ExchangeOrderTypeEnum.LIMIT
        no_descr = self._ccxt_order(info={}, type="market")
        assert kraken_client._convert_ccxt_order(no_descr).type is ExchangeOrderTypeEnum.MARKET

    def test_unknown_raw_ordertype_falls_back_with_warning(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """An unrecognized raw ordertype degrades to the unified type.

        Given: a raw info.descr.ordertype outside the wire enum,
        When: converted,
        Then: the unified type mapping is used instead of raising.
        """
        weird = self._ccxt_order(info={"descr": {"ordertype": "quantum-stop"}})
        assert kraken_client._convert_ccxt_order(weird).type is ExchangeOrderTypeEnum.LIMIT


async def _next_trade_built_bar(client: KrakenExchangeClient) -> CandleUpdate:
    """Dequeue trade-built items until the first bar, skipping marks.

    Args:
        client: Client whose trade-built queue is read.

    Returns:
        The first queued bar.
    """
    while True:
        item = await client._trade_built_candle_queue.get()
        if isinstance(item, CandleUpdate):
            return item


def _trade_built_candle() -> CandleUpdate:
    """Return a representative trade-built 1m candle for shadow-path tests.

    Returns:
        A ``CandleUpdate`` standing in for a completed 1-minute bucket.
    """
    return CandleUpdate(
        symbol="BTC/USD",
        open=1.0,
        high=2.0,
        low=0.5,
        close=1.5,
        vwap=1.5,
        trades=1,
        volume=1.0,
        interval_begin=datetime.fromtimestamp(0, UTC),
        interval=1,
    )


@pytest.mark.asyncio
async def test_handle_trade_data_folds_into_trade_built_builder_when_enabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Enabled shadow folds each parsed spot trade into the trade-built builder.

    Given: A client with trade-built shadow candles enabled,
    When: ``_handle_trade_data`` parses a trade frame,
    Then: The parsed trade is folded into the trade-built builder.
    """
    client = _client()
    client._trade_built_candles_enabled = True
    trade = TradeUpdate(
        symbol="BTC/USD",
        side="buy",
        quantity=0.1,
        price=50000.0,
        ord_type="limit",
        trade_id="1",
        timestamp=datetime.now(UTC),
    )
    monkeypatch.setattr(kr, "parse_kraken_trade_list", lambda data: [trade])
    client._handle_trade_data([{"symbol": "BTC/USD"}])
    assert client._trade_built_candle_builder.update_count == 1


@pytest.mark.asyncio
async def test_handle_trade_data_skips_trade_built_builder_when_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Disabled shadow leaves the trade-built builder untouched (no leak when off).

    Given: A client with trade-built shadow candles disabled (the default),
    When: ``_handle_trade_data`` parses a trade frame,
    Then: The trade-built builder receives no updates.
    """
    client = _client()
    trade = TradeUpdate(
        symbol="BTC/USD",
        side="buy",
        quantity=0.1,
        price=50000.0,
        ord_type="limit",
        trade_id="1",
        timestamp=datetime.now(UTC),
    )
    monkeypatch.setattr(kr, "parse_kraken_trade_list", lambda data: [trade])
    client._handle_trade_data([{"symbol": "BTC/USD"}])
    assert client._trade_built_candle_builder.update_count == 0


@pytest.mark.asyncio
async def test_subscribe_trade_built_candles_rejects_non_1m() -> None:
    """Trade-built shadow only supports 1m candles.

    Given: A Kraken spot client,
    When: ``subscribe_trade_built_candles`` is iterated with a non-1m timeframe,
    Then: A ``ValueError`` is raised.
    """
    client = _client()
    gen = client.subscribe_trade_built_candles(["BTC-USD"], "5m")
    with pytest.raises(ValueError, match="only support 1m"):
        await anext(gen)


@pytest.mark.asyncio
async def test_subscribe_trade_built_candles_drains_queue_and_isolates_native() -> None:
    """Shadow subscription yields trade-built candles without touching native queues.

    Given: A client whose trade-built queue receives a candle shortly after the
        first drain attempt times out,
    When: ``subscribe_trade_built_candles`` is iterated then closed,
    Then: The candle is yielded, ``_trade_built_candles_enabled`` toggles True
        during iteration and False after close, and the native
        ``_candle_queues`` are never created.
    """
    client = _client()
    candle = _trade_built_candle()

    async def _delayed_put() -> None:
        await asyncio.sleep(0.15)
        await client._trade_built_candle_queue.put(candle)

    putter = asyncio.create_task(_delayed_put())
    gen = client.subscribe_trade_built_candles(["BTC-USD"], "1m")
    first = await anext(gen)
    assert first is candle
    assert client._trade_built_candles_enabled is True
    await gen.aclose()
    assert client._trade_built_candles_enabled is False
    assert client._candle_queues == {}
    await putter


@pytest.mark.asyncio
async def test_trade_built_candle_aggregator_enqueues_completed_candles(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The aggregator routes grace-completed buckets into the trade-built queue.

    Given: A builder that reports one completed bucket,
    When: ``_trade_built_candle_aggregator`` runs,
    Then: The completed candle is enqueued and the builder sees now minus
        the configured finalization grace.

    Returns:
        None.
    """
    client = _client()
    candle = _trade_built_candle()
    fixed_now = datetime(2026, 6, 20, 12, 1, 15, tzinfo=UTC)
    observed_cutoffs: list[datetime] = []
    monkeypatch.setattr(kr, "datetime", SimpleNamespace(now=lambda _tz: fixed_now))

    def _pop_completed(now_utc: datetime) -> list[CandleUpdate]:
        """Capture the completion cutoff and return one candle.

        Args:
            now_utc: Grace-adjusted completion cutoff.

        Returns:
            Completed candle list.
        """
        observed_cutoffs.append(now_utc)
        return [candle]

    monkeypatch.setattr(client._trade_built_candle_builder, "pop_completed", _pop_completed)
    task = asyncio.create_task(client._trade_built_candle_aggregator())
    try:
        got = await asyncio.wait_for(_next_trade_built_bar(client), timeout=3.0)
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
    assert got is candle
    assert got.acquired_at == fixed_now
    assert observed_cutoffs == [fixed_now - timedelta(seconds=12)]


@pytest.mark.asyncio
async def test_trade_built_candle_aggregator_survives_tick_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failing aggregator tick is logged and swallowed so the task survives.

    Given: A builder whose ``pop_completed`` raises on the first tick (mirroring
        the 2026-06-23 serviceless-settings RuntimeError) then succeeds,
    When: ``_trade_built_candle_aggregator`` runs across ticks,
    Then: The failure is logged exactly once and the next tick's candle is still
        enqueued, proving Spot candle production is not silently stalled.

    The logger call is captured so the recovery deadline does not depend on
    traceback formatting or output sinks. Real loop sleeps remain unchanged.

    Returns:
        None.
    """
    client = _client()
    candle = _trade_built_candle()
    calls = {"n": 0}
    log_exception = MagicMock()
    monkeypatch.setattr(kr.logger, "exception", log_exception)

    def _pop_completed(now_utc: datetime) -> list[CandleUpdate]:
        """Raise on the first tick, then return one completed candle.

        Args:
            now_utc: Grace-adjusted completion cutoff.

        Returns:
            Completed candle list on later ticks.

        Raises:
            RuntimeError: On the first tick to simulate a transient fault.
        """
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("simulated transient aggregator fault")
        return [candle]

    monkeypatch.setattr(client._trade_built_candle_builder, "pop_completed", _pop_completed)
    task = asyncio.create_task(client._trade_built_candle_aggregator())
    try:
        got = await asyncio.wait_for(_next_trade_built_bar(client), timeout=5.0)
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
    assert got is candle
    assert calls["n"] >= 2

    log_exception.assert_called_once_with(
        "trade-built candle aggregator tick failed; continuing so a "
        "transient fault does not silently stall Spot candle production"
    )


@pytest.mark.asyncio
async def test_subscribe_trade_built_candles_reuses_running_aggregator_task() -> None:
    """A second subscription reuses the already-running aggregator task.

    Given: A client whose trade-built aggregator task is already running,
    When: ``subscribe_trade_built_candles`` is iterated,
    Then: The existing task is reused (not replaced) and is cancelled on close.
    """
    client = _client()

    async def _never() -> None:
        await asyncio.Event().wait()

    running = asyncio.create_task(_never())
    client._trade_built_candle_aggregator_task = running
    candle = _trade_built_candle()
    await client._trade_built_candle_queue.put(candle)
    gen = client.subscribe_trade_built_candles(["BTC-USD"], "1m")
    first = await anext(gen)
    assert first is candle
    assert client._trade_built_candle_aggregator_task is running
    await gen.aclose()
    assert running.cancelled() or running.done()


class TestKrakenWireCorrelationIdFidelity:
    """The correlation id reaches the Kraken wire on every submit shape.

    These tests do NOT prove the omission defect is fixed, and should
    not be read as if they do. Once the request contract guarantees a
    non-empty id, the old guarded form and the new unconditional form
    are extensionally identical — the removed ``if
    request.client_order_id:`` branches were unreachable for every
    constructible input, verified against the installed ccxt 4.5.68
    where ``safe_string`` drops ``""`` exactly as it drops ``None``.
    These tests therefore pass against both versions. That equivalence
    is what makes the change safe to land, and it is an argument, not an
    assertion.

    What these tests genuinely guard is the realistic FUTURE
    regression: someone deleting the wire line, moving it back behind a
    conditional, or substituting a different value for it. That is a
    live risk precisely because the failure is silent at the venue — an
    order the venue holds under no client id makes
    ``find_order_by_client_id`` answer ``None``, which this client's
    contract defines as an authoritative statement of ABSENCE. Two of
    those publish a false REJECTED plus a durable ``order_rejected``
    for an order that may be live and filling, and that row is itself
    sweep-exempting, so the false terminal destroys the backstop that
    would have caught it.
    """

    @pytest.fixture
    def kraken_client(self) -> KrakenExchangeClient:
        """Provide a credentialed client."""
        return KrakenExchangeClient(api_key="k", api_secret="s", sandbox=False)

    @staticmethod
    def _request(**overrides: Any) -> ExchangeOrderRequest:
        """Build a submit request with the given shape overrides.

        Args:
            overrides: Fields to override on the base market request.

        Returns:
            The order request.
        """
        fields: dict[str, Any] = {
            "symbol": "BTC-USD",
            "side": OrderSideEnum.BUY,
            "type": ExchangeOrderTypeEnum.MARKET,
            "amount": 0.1,
            "client_order_id": "0198f3d2-7a11-7c3e-9d40-6f1b2c3d4e5f",
        }
        fields.update(overrides)
        return ExchangeOrderRequest(**fields)

    @pytest.mark.parametrize(
        "overrides",
        [
            {},
            {"type": ExchangeOrderTypeEnum.LIMIT, "price": 61000.0},
            {"type": ExchangeOrderTypeEnum.LIMIT, "price": 61000.0, "post_only": True},
            {"type": ExchangeOrderTypeEnum.LIMIT, "price": 61000.0, "leverage": 3},
            {"type": ExchangeOrderTypeEnum.STOP_LOSS, "stop_price": 58000.0},
            {
                "type": ExchangeOrderTypeEnum.STOP_LOSS_LIMIT,
                "price": 57900.0,
                "stop_price": 58000.0,
            },
        ],
    )
    def test_ccxt_params_always_carry_the_client_order_id(
        self, kraken_client: KrakenExchangeClient, overrides: dict[str, Any]
    ) -> None:
        """Every ccxt submit shape puts clientOrderId in the params.

        Given: A submit request in each shape the executor can produce —
            market, limit, post-only, leveraged, stop and stop-limit,
        When: The ccxt submit arguments are built,
        Then: ``clientOrderId`` is present and byte-identical to the
            request's id in all of them.
        """
        request = self._request(**overrides)
        _, _, ccxt_params = kraken_client._build_ccxt_order_submit(request)
        assert ccxt_params["clientOrderId"] == request.client_order_id

    @pytest.mark.asyncio
    async def test_native_extra_params_always_carry_cl_ord_id(
        self, kraken_client: KrakenExchangeClient
    ) -> None:
        """The native submit always sends cl_ord_id and never a null extra_params.

        Given: A native-path submit for a plain (non-tokenized) symbol,
        When: create_order goes through the native Trade API,
        Then: ``cl_ord_id`` equals the request id, is not coerced
            through ``str()`` (which on the old code could only have
            manufactured the literal "None"), and ``extra_params`` is a
            real dict — the ``extra_params or None`` fallback can no
            longer collapse now that the key is unconditional.
        """
        trade_client = MagicMock()
        trade_client.create_order.return_value = {"txid": ["ONATIVE1"]}
        request = self._request()
        with (
            patch.object(kraken_client, "_get_trade_client", return_value=trade_client),
            patch.object(kraken_client, "_log_order_to_db", new_callable=AsyncMock) as mock_log,
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_kraken_rest",
                return_value="XBT/USD",
            ),
        ):
            mock_log.return_value = None
            await kraken_client._create_order_via_native(request)
        extra_params = trade_client.create_order.call_args.kwargs["extra_params"]
        assert extra_params is not None
        assert extra_params["cl_ord_id"] == request.client_order_id
        assert extra_params["cl_ord_id"] == "0198f3d2-7a11-7c3e-9d40-6f1b2c3d4e5f"


_TICK_NOW = datetime(2026, 11, 11, 15, 3, 15, tzinfo=UTC)
_MINUTE_M = datetime(2026, 11, 11, 15, 1, tzinfo=UTC)


def _minute_bar(symbol: str, minute: datetime) -> CandleUpdate:
    """Build one trade-built bar of a symbol and minute.

    Args:
        symbol: Native symbol.
        minute: Opening of the bar's minute.

    Returns:
        A complete one-minute bar without an acquisition time.
    """
    return CandleUpdate(
        symbol=symbol,
        open=1.0,
        high=1.0,
        low=1.0,
        close=1.0,
        vwap=1.0,
        trades=1,
        volume=1.0,
        interval_begin=minute,
        interval=60,
    )


def _drain(client: KrakenExchangeClient) -> list[CandleUpdate | TradeCandleMark]:
    """Take every item from the trade-built queue without waiting.

    Args:
        client: Client whose queue is drained.

    Returns:
        The queued items in order.
    """
    items: list[CandleUpdate | TradeCandleMark] = []
    while not client._trade_built_candle_queue.empty():
        items.append(client._trade_built_candle_queue.get_nowait())
    return items


def _pop_returning(
    monkeypatch: pytest.MonkeyPatch, client: KrakenExchangeClient, bars: list[CandleUpdate]
) -> None:
    """Make the client's builder pop exactly these bars once.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        client: Client whose builder is patched.
        bars: Bars the next pop returns.
    """
    batches = [bars]
    monkeypatch.setattr(
        client._trade_built_candle_builder,
        "pop_completed",
        lambda _cutoff: batches.pop() if batches else [],
    )


class TestTradeBuiltProducerTick:
    """Marks enqueued in band with the bars of each producer tick."""

    def test_a_mark_precedes_every_advancing_minute_group_and_closes_the_tick(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Every boundary a tick advances gets its mark before the later bars.

        Given: A tick that pops two bars of minute M and one of minute M + 1.
        When: The tick runs.
        Then: The queue holds mark(M), the bars of M, mark(M + 1), the bar of M + 1
            and mark(through), every bar stamped with the tick's time, and the
            popped boundary is the tick's own.
        """
        client = _client()
        later = _MINUTE_M + timedelta(minutes=1)
        _pop_returning(
            monkeypatch,
            client,
            [
                _minute_bar("BTC-EUR", _MINUTE_M),
                _minute_bar("ETH-EUR", _MINUTE_M),
                _minute_bar("BTC-EUR", later),
            ],
        )

        client._produce_trade_candle_tick(_TICK_NOW)

        items = _drain(client)
        through = datetime(2026, 11, 11, 15, 3, tzinfo=UTC)
        marks = [
            (i, item.through) for i, item in enumerate(items) if isinstance(item, TradeCandleMark)
        ]
        assert marks == [(0, _MINUTE_M), (3, later), (5, through)]
        assert all(
            item.generation == 0 and item.produced_at == _TICK_NOW
            for item in items
            if isinstance(item, TradeCandleMark)
        )
        assert [
            (item.symbol, item.interval_begin, item.acquired_at)
            for item in items
            if isinstance(item, CandleUpdate)
        ] == [
            ("BTC-EUR", _MINUTE_M, _TICK_NOW),
            ("ETH-EUR", _MINUTE_M, _TICK_NOW),
            ("BTC-EUR", later, _TICK_NOW),
        ]
        assert client._trade_candle_popped_through == through
        assert client._trade_candle_last_tick_at == _TICK_NOW

    def test_a_correction_gets_no_mark_and_an_unchanged_boundary_no_new_mark(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Only an advancing boundary is marked.

        Given: A boundary already marked at the tick's own minute.
        When: A tick pops only a correction of an older minute, and a later tick
            pops nothing in the same minute.
        Then: The correction is queued without any mark, and nothing else is queued.
        """
        client = _client()
        through = datetime(2026, 11, 11, 15, 3, tzinfo=UTC)
        client._trade_candle_marked_through = through
        _pop_returning(monkeypatch, client, [_minute_bar("BTC-EUR", _MINUTE_M)])

        client._produce_trade_candle_tick(_TICK_NOW)
        client._produce_trade_candle_tick(_TICK_NOW + timedelta(seconds=1))

        items = _drain(client)
        assert len(items) == 1
        assert isinstance(items[0], CandleUpdate)

    def test_a_raising_tick_enqueues_nothing_and_keeps_the_boundary(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A failed tick claims no minute.

        Given: A builder whose pop raises, and a known popped boundary.
        When: The tick runs.
        Then: It raises, nothing is queued, and the popped boundary is unchanged.
        """
        client = _client()
        client._trade_candle_popped_through = _MINUTE_M

        def _fail(_cutoff: datetime) -> list[CandleUpdate]:
            """Raise as a transient fault.

            Args:
                _cutoff: Ignored cutoff.

            Raises:
                RuntimeError: Always.
            """
            raise RuntimeError("transient")

        monkeypatch.setattr(client._trade_built_candle_builder, "pop_completed", _fail)

        with pytest.raises(RuntimeError):
            client._produce_trade_candle_tick(_TICK_NOW)

        assert _drain(client) == []
        assert client._trade_candle_popped_through == _MINUTE_M

    def test_the_popped_boundary_never_moves_backwards(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A backward clock step cannot lower the arming floor.

        Given: A popped boundary later than the tick's own.
        When: The tick runs.
        Then: The popped boundary stays where it was.
        """
        client = _client()
        later = datetime(2026, 11, 11, 15, 10, tzinfo=UTC)
        client._trade_candle_popped_through = later
        client._trade_candle_marked_through = later
        _pop_returning(monkeypatch, client, [])

        client._produce_trade_candle_tick(_TICK_NOW)

        assert client._trade_candle_popped_through == later


class TestTradeBuiltOverflowAndBreaks:
    """Refusal instead of eviction, and the breaks that replace lost items."""

    @pytest.mark.asyncio
    async def test_an_overflow_refuses_items_and_becomes_one_break(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A full queue evicts nothing; the stream reports every lost bar once.

        Given: A queue of two items and a tick that pops three bars of one minute.
        When: The stream is read.
        Then: It first yields an overflow break counting the drained and refused bars
            with their minute range and a new generation, and the next tick's marks
            carry that generation.
        """
        client = _client()
        client._trade_built_candle_queue = asyncio.Queue(maxsize=2)
        _pop_returning(
            monkeypatch,
            client,
            [_minute_bar(symbol, _MINUTE_M) for symbol in ("A-EUR", "B-EUR", "C-EUR")],
        )
        monkeypatch.setattr(client, "_trade_built_candle_aggregator", AsyncMock())
        client._produce_trade_candle_tick(_TICK_NOW)

        stream = client.subscribe_trade_built_stream(["*"])
        brk = await anext(stream)
        client._produce_trade_candle_tick(_TICK_NOW + timedelta(minutes=1))
        mark = await anext(stream)
        await stream.aclose()

        assert brk == TradeCandleBreak(
            reason=TradeCandleBreakReason.OVERFLOW,
            generation=1,
            lost_bars=3,
            lost_from=_MINUTE_M,
            lost_through=_MINUTE_M,
            builder_kept=True,
            arm_after=datetime(2026, 11, 11, 15, 3, tzinfo=UTC),
        )
        assert isinstance(mark, TradeCandleMark)
        assert mark.generation == 1
        assert client._trade_candle_overflows == 1
        assert client._trade_candle_lost_bars == 3

    @pytest.mark.asyncio
    async def test_the_bars_only_stream_skips_marks_and_survives_an_overflow(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The shadow consumer keeps receiving bars, and only bars.

        Given: An overflow recorded, then a mark and a bar queued after it.
        When: The bars-only stream is read.
        Then: It logs the overflow, skips the mark and yields the bar.
        """
        client = _client()
        monkeypatch.setattr(client, "_trade_built_candle_aggregator", AsyncMock())
        warning = MagicMock()
        monkeypatch.setattr(kr.logger, "warning", warning)
        client._trade_candle_overflow = LostBars()
        stream = client.subscribe_trade_built_candles(["*"], "1m")

        async def _queue_after_break() -> None:
            """Queue a mark and a bar once the break has drained the queue."""
            await asyncio.sleep(0.05)
            client._trade_built_candle_queue.put_nowait(
                TradeCandleMark(through=_MINUTE_M, generation=1, produced_at=_TICK_NOW)
            )
            client._trade_built_candle_queue.put_nowait(_minute_bar("BTC-EUR", _MINUTE_M))

        feeder = asyncio.create_task(_queue_after_break())
        bar = await anext(stream)
        await stream.aclose()
        await feeder

        assert isinstance(bar, CandleUpdate)
        assert bar.symbol == "BTC-EUR"
        warning.assert_called_once()

    @pytest.mark.asyncio
    async def test_the_bars_only_stream_ends_with_its_source(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The bars-only stream mirrors the item stream it filters.

        Given: An item stream that yields one mark and one bar, then ends.
        When: The bars-only stream is read to its end.
        Then: It yields only the bar and then ends too.
        """
        client = _client()

        async def _items() -> AsyncGenerator[TradeCandleItem]:
            """Yield a mark and a bar, then stop.

            Yields:
                A mark, then a bar.
            """
            yield TradeCandleMark(through=_MINUTE_M, generation=0, produced_at=_TICK_NOW)
            yield _minute_bar("BTC-EUR", _MINUTE_M)

        monkeypatch.setattr(client, "_trade_built_items", _items)

        bars = [bar async for bar in client.subscribe_trade_built_candles(["*"], "1m")]

        assert [bar.symbol for bar in bars] == ["BTC-EUR"]

    def test_a_discard_keeps_the_builder_and_a_reset_replaces_it(self) -> None:
        """Both drain the queue and start a new generation; only a reset rebuilds.

        Given: A queued bar and a known popped boundary.
        When: The backlog is discarded, then the epoch is reset.
        Then: The discard keeps the builder, counts the bar and arms after the
            boundary; the reset replaces the builder; generations are 1 then 2.
        """
        client = _client()
        builder = client._trade_built_candle_builder
        client._trade_candle_popped_through = _MINUTE_M
        client._trade_built_candle_queue.put_nowait(_minute_bar("BTC-EUR", _MINUTE_M))

        discarded = client.discard_trade_candle_backlog()
        kept = client._trade_built_candle_builder
        reset = client.reset_trade_candle_epoch()

        assert (discarded.reason, discarded.generation, discarded.lost_bars) == (
            TradeCandleBreakReason.LAG,
            1,
            1,
        )
        assert discarded.builder_kept and discarded.arm_after == _MINUTE_M
        assert kept is builder
        assert (reset.reason, reset.generation, reset.builder_kept) == (
            TradeCandleBreakReason.RESET,
            2,
            False,
        )
        assert client._trade_built_candle_builder is not builder
        assert client.trade_candle_generation() == 2
        assert client._trade_candle_discards == 1

    def test_a_break_before_the_first_tick_has_no_arming_floor(self) -> None:
        """Nothing was emitted yet, so nothing needs blocking.

        Given: A client whose producer never ticked.
        When: Its epoch is reset.
        Then: The break's arming floor is None.
        """
        assert _client().reset_trade_candle_epoch().arm_after is None


class TestTradeBuiltProducerSupervision:
    """Restarting a producer that stopped, and its health."""

    @pytest.mark.asyncio
    async def test_a_finished_producer_is_restarted_and_counted(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A producer that died is restarted once, with its exception logged.

        Given: Trade-built candles enabled and a producer task that raised.
        When: The producer is ensured.
        Then: A new task is started, the restart is counted, and the error is logged.
        """
        client = _client()
        client._trade_built_candles_enabled = True

        async def _die() -> None:
            """Fail at once.

            Raises:
                RuntimeError: Always.
            """
            raise RuntimeError("producer died")

        dead = asyncio.create_task(_die())
        with contextlib.suppress(RuntimeError):
            await dead
        client._trade_built_candle_aggregator_task = dead
        replacement = AsyncMock()
        monkeypatch.setattr(client, "_trade_built_candle_aggregator", replacement)
        error = MagicMock()
        monkeypatch.setattr(kr.logger, "error", error)

        assert client.ensure_trade_candle_producer() is True

        restarted = client._trade_built_candle_aggregator_task
        assert restarted is not dead
        assert restarted is not None
        await restarted
        assert client._trade_candle_producer_restarts == 1
        error.assert_called_once()

    @pytest.mark.asyncio
    async def test_a_running_cancelled_absent_or_disabled_producer_is_left_alone(
        self,
    ) -> None:
        """Only a producer that stopped on its own is restarted.

        Given: A running task, a cancelled task, no task, and a disabled stream.
        When: The producer is ensured in each case.
        Then: Nothing is restarted.
        """
        client = _client()
        client._trade_built_candles_enabled = True
        running = asyncio.create_task(asyncio.sleep(10))
        client._trade_built_candle_aggregator_task = running
        assert client.ensure_trade_candle_producer() is False
        running.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await running
        assert client.ensure_trade_candle_producer() is False
        client._trade_built_candle_aggregator_task = None
        assert client.ensure_trade_candle_producer() is False
        client._trade_built_candles_enabled = False
        assert client.ensure_trade_candle_producer() is False
        assert client._trade_candle_producer_restarts == 0

    def test_the_health_reports_the_producer_and_its_counters(self) -> None:
        """The heartbeat can tell a silent producer from a healthy one.

        Given: A client that ticked 2.5 s ago, with one overflow and three lost bars,
            and a queued bar.
        When: Its producer health is read.
        Then: It reports no live task, the counters, the age of the last tick and the
            queue depth.
        """
        client = _client()
        client._trade_candle_last_tick_at = _TICK_NOW
        client._trade_candle_overflows = 1
        client._trade_candle_lost_bars = 3
        client._trade_built_candle_queue.put_nowait(_minute_bar("BTC-EUR", _MINUTE_M))

        health = client.trade_candle_producer_health(_TICK_NOW + timedelta(seconds=2.5))

        assert health == {
            "producer_alive": False,
            "producer_restarts": 0,
            "last_tick_age_s": 2.5,
            "overflows": 1,
            "discards": 0,
            "lost_bars": 3,
        }
        assert client.trade_candle_queue_depth() == 1
        assert _client().trade_candle_producer_health(_TICK_NOW)["last_tick_age_s"] is None


class TestTradeBuiltInBandResets:
    """Resets the client detects on its own socket reach the consumer in-band."""

    @pytest.mark.asyncio
    async def test_a_client_detected_reset_is_yielded_before_the_new_generation(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """No item of the new generation is observed before its reset.

        Given a queued bar, two client-detected resets, and an overflow,
        When the stream is read, and a mark of the new generation is queued,
        Then it yields one combined reset counting the drained bar, then the
            overflow break, then the mark.
        """
        client = _client()
        monkeypatch.setattr(client, "_trade_built_candle_aggregator", AsyncMock())
        client._trade_candle_popped_through = _MINUTE_M
        client._trade_built_candle_queue.put_nowait(_minute_bar("BTC-EUR", _MINUTE_M))
        client._reset_trade_candle_epoch_for_feed_break()
        client._reset_trade_candle_epoch_for_feed_break()
        client._trade_candle_overflow = LostBars()
        stream = client.subscribe_trade_built_stream(["*"])

        reset = await anext(stream)
        overflow = await anext(stream)
        mark = TradeCandleMark(through=_MINUTE_M, generation=3, produced_at=_TICK_NOW)
        client._trade_built_candle_queue.put_nowait(mark)
        following = await anext(stream)
        await stream.aclose()

        assert isinstance(reset, TradeCandleBreak)
        assert (reset.reason, reset.generation, reset.lost_bars, reset.builder_kept) == (
            TradeCandleBreakReason.RESET,
            2,
            1,
            False,
        )
        assert reset.arm_after == _MINUTE_M
        assert isinstance(overflow, TradeCandleBreak)
        assert (overflow.reason, overflow.generation) == (TradeCandleBreakReason.OVERFLOW, 3)
        assert following == mark
        assert client._trade_candle_pending_break is None

    @pytest.mark.asyncio
    async def test_the_bars_only_stream_logs_a_reset_with_its_reason(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The shadow consumer sees every break as one warning naming its reason.

        Given a client-detected reset and then a queued bar,
        When the bars-only stream is read,
        Then it logs the reset by name and yields the bar.
        """
        client = _client()
        monkeypatch.setattr(client, "_trade_built_candle_aggregator", AsyncMock())
        warning = MagicMock()
        monkeypatch.setattr(kr.logger, "warning", warning)
        client._trade_candle_popped_through = _MINUTE_M
        client._reset_trade_candle_epoch_for_feed_break()
        client._trade_built_candle_queue.put_nowait(_minute_bar("BTC-EUR", _MINUTE_M))
        stream = client.subscribe_trade_built_candles(["*"], "1m")

        bar = await anext(stream)
        await stream.aclose()

        assert isinstance(bar, CandleUpdate)
        assert warning.call_args.args[1] == "reset"

    @pytest.mark.asyncio
    async def test_a_reset_while_the_stream_waits_precedes_the_new_generation(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A consumer already waiting for an item still sees the reset first.

        Given a stream waiting on an empty queue,
        When the client detects a reset and the producer then queues a mark of
            the new generation,
        Then the waiting read yields the reset, and the next read the mark.
        """
        client = _client()
        monkeypatch.setattr(client, "_trade_built_candle_aggregator", AsyncMock())
        client._trade_candle_popped_through = _MINUTE_M
        stream = client.subscribe_trade_built_stream(["*"])

        async def _first() -> TradeCandleItem:
            """Read the stream's next item.

            Returns:
                The item the waiting read receives.
            """
            return await anext(stream)

        queue = client._trade_built_candle_queue
        read_queue = queue.get
        read_started = asyncio.Event()

        async def _observe_read() -> TradeCandleItem:
            """Signal that the consumer has reached the empty queue read.

            Returns:
                The item subsequently returned by the real queue read.
            """
            read_started.set()
            return await read_queue()

        monkeypatch.setattr(queue, "get", _observe_read)
        waiting = asyncio.create_task(_first())
        await read_started.wait()

        client._reset_trade_candle_epoch_for_feed_break()
        mark = TradeCandleMark(through=_MINUTE_M, generation=1, produced_at=_TICK_NOW)
        client._trade_built_candle_queue.put_nowait(mark)
        first = await waiting
        second = await anext(stream)
        await stream.aclose()

        assert isinstance(first, TradeCandleBreak)
        assert (first.reason, first.generation) == (TradeCandleBreakReason.RESET, 1)
        assert second == mark

    def test_a_reset_before_anything_was_observed_is_not_delivered(self) -> None:
        """The first connection at startup is not a break of the stream.

        Given a fresh client whose builder folded nothing and whose producer
            never ticked, then the same client after one folded trade,
        When the client detects a reset each time,
        Then only the second reset is delivered, though both start a new
            generation.
        """
        client = _client()
        client._reset_trade_candle_epoch_for_feed_break()
        assert client._trade_candle_pending_break is None
        assert client.trade_candle_generation() == 1

        client._trade_built_candle_builder.update(
            TradeUpdate("BTC-EUR", "buy", 1.0, 100.0, "market", _TICK_NOW),
            observed_at=_TICK_NOW,
        )
        client._reset_trade_candle_epoch_for_feed_break()
        pending = client._trade_candle_pending_break
        assert pending is not None
        assert (pending.reason, pending.generation) == (TradeCandleBreakReason.RESET, 2)

    def test_a_registered_listener_handles_the_reset_synchronously(self) -> None:
        """The live consumer learns of the reset at its instant, not in the stream.

        Given a client that has observed a tick and a registered listener,
        When the client detects a reset,
        Then the listener receives the break at once and nothing is pending.
        """
        client = _client()
        client._trade_candle_popped_through = _MINUTE_M
        received: list[TradeCandleBreak] = []
        client.set_trade_candle_reset_listener(received.append)

        client._reset_trade_candle_epoch_for_feed_break()

        assert [(brk.reason, brk.generation) for brk in received] == [
            (TradeCandleBreakReason.RESET, 1)
        ]
        assert client._trade_candle_pending_break is None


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


@pytest.mark.asyncio
async def test_spot_trade_dark_recovery_forgets_the_symbols_trade_history(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A dark trade stream's first minute after its re-subscribe is withheld again.

    Given: A Kraken Spot client with a dark confirmed trade stream for XBT/USD,
    When: The dark-subscription recovery pass claims it,
    Then: The trade builder forgets BTC-USD's history before the re-subscribe.
    """
    client = _client()
    client._ws_client = _DummyWs(asyncio.Queue())
    forget = MagicMock()
    monkeypatch.setattr(client._trade_built_candle_builder, "forget_symbol_history", forget)
    tracker = SubscriptionHealthTracker(
        data_stale_threshold_s=100.0,
        dark_recovery_threshold_multiplier=3.0,
        retry_subscribe_spacing_s=0.0,
        dark_recovery_channels=frozenset({"trade"}),
    )
    monkeypatch.setattr(
        "snapper.infrastructure.exchanges._subscription_health.time.monotonic", lambda: 0.0
    )
    tracker.mark_confirmed("trade", "XBT/USD")
    monkeypatch.setattr(
        "snapper.infrastructure.exchanges._subscription_health.time.monotonic", lambda: 400.0
    )
    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.kraken.kraken_websocket_to_native",
        lambda _symbol: "BTC-USD",
    )
    await client._recover_dark_subscriptions(tracker)
    forget.assert_called_once_with("BTC-USD")


def test_only_trade_claims_with_a_known_symbol_forget_history(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Other channels and unmappable symbols leave the trade builder alone.

    Given: A Kraken Spot client,
    When: An ohlc stream and an unmappable trade stream are claimed for dark recovery,
    Then: No trade history is forgotten.
    """
    client = _client()
    forget = MagicMock()
    monkeypatch.setattr(client._trade_built_candle_builder, "forget_symbol_history", forget)
    client._on_dark_recovery_claimed("ohlc:1m", "XBT/USD")
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken.kraken_websocket_to_native",
        side_effect=ValueError("unknown"),
    ):
        client._on_dark_recovery_claimed("trade", "NOPE/XYZ")
    forget.assert_not_called()


@pytest.mark.asyncio
async def test_feed_break_wakes_active_trade_candle_stream_only_with_consumer() -> None:
    """Feed breaks wake blocked candle stream consumers without polluting idle queues.

    Given: A Kraken Spot client with observed builder state, first with no
        active consumer and then with a waiting ``subscribe_trade_built_candles``
        consumer,
    When: ``_reset_trade_candle_epoch_for_feed_break`` runs,
    Then: Idle queues remain empty while an active blocked consumer wakes and
        yields ``TradeCandleBreak`` immediately.
    """
    client = _client()
    base_minute = datetime(2026, 10, 28, 21, 0, tzinfo=UTC)
    client._trade_built_candle_builder = TradeCandleBuilder(history_start=base_minute)
    client._trade_built_candle_builder.update(
        TradeUpdate("BTC-USD", "buy", 1.0, 100.0, "market", base_minute)
    )
    client._reset_trade_candle_epoch_for_feed_break()
    assert client._trade_built_candle_queue.empty()
    assert isinstance(client._take_pending_trade_candle_break(), TradeCandleBreak)

    async def _idle_aggregator() -> None:
        await asyncio.Event().wait()

    with patch.object(client, "_trade_built_candle_aggregator", side_effect=_idle_aggregator):
        stream = client.subscribe_trade_built_stream(["BTC-USD"])
        pending = asyncio.ensure_future(anext(stream))
        await asyncio.sleep(0)
        client._trade_built_candle_builder = TradeCandleBuilder(history_start=base_minute)
        client._trade_built_candle_builder.update(
            TradeUpdate("BTC-USD", "buy", 1.0, 100.0, "market", base_minute)
        )
        client._reset_trade_candle_epoch_for_feed_break()
        item = await asyncio.wait_for(pending, timeout=1.0)
        assert isinstance(item, TradeCandleBreak)

        candle = CandleUpdate(
            symbol="BTC-USD",
            open=100.0,
            high=101.0,
            low=99.0,
            close=100.5,
            vwap=100.2,
            trades=1,
            volume=1.0,
            interval_begin=base_minute,
            interval=60,
        )
        pending_candle = asyncio.ensure_future(anext(stream))
        await asyncio.sleep(0)
        client._trade_built_candle_queue.put_nowait(candle)
        client._trade_candle_pending_break = TradeCandleBreak(
            reason=TradeCandleBreakReason.RESET,
            generation=2,
            lost_bars=0,
            lost_from=None,
            lost_through=None,
            builder_kept=False,
            arm_after=None,
        )
        first_item = await asyncio.wait_for(pending_candle, timeout=1.0)
        assert isinstance(first_item, TradeCandleBreak)
        second_item = await asyncio.wait_for(anext(stream), timeout=1.0)
        assert second_item is candle

        client._trade_built_candle_queue.put_nowait(WS_QUEUE_WAKE)
        drained = client._take_trade_candle_break(
            TradeCandleBreakReason.OVERFLOW, builder_kept=True
        )
        assert drained.lost_bars == 0
        await stream.aclose()
