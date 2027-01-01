"""Kraken Futures exchange client implementation.

This module provides KrakenFuturesExchangeClient for the Kraken Futures
exchange. It supports:

REST API Operations:
    - Market data: tickers, OHLCV candles (via CCXT krakenfutures)
    - Instrument metadata (via kraken.futures.Market)
    - Order CRUD: create, cancel, query (via kraken.futures.Trade)
    - Account: wallet balances (via kraken.futures.User)

WebSocket Subscriptions (via callback-to-queue bridge):
    - Public: tickers, trades, and 1-minute candles synthesized
      from live trades
    - Private: fills, open_orders (authenticated)

The Kraken Futures SDK uses a callback-driven WebSocket client. This
implementation bridges callbacks to asyncio.Queue objects so that the
publisher can consume data via async iterators (matching Snapper's
established pattern).
"""

import asyncio
import contextlib
import math
import threading
import time
from collections.abc import AsyncIterator
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from time import monotonic
from typing import Any
from typing import Final
from typing import Literal
from typing import cast
from uuid import UUID

import ccxt
import requests
from kraken.futures import FuturesWSClient
from kraken.futures import Market
from kraken.futures import Trade
from kraken.futures import User
from loguru import logger

from snapper.core.live_wallet_risk import MIN_SETTLEMENT_DELAY_SECONDS
from snapper.core.live_wallet_risk import ORDER_DEADLINE
from snapper.core.numeric import covers_fill_quantity
from snapper.core.types import ExchangeEnum
from snapper.data.repository import Repository
from snapper.infrastructure.exchanges._subscription_health import SubscriptionHealthTracker
from snapper.infrastructure.exchanges._subscription_request import SubscriptionRequest
from snapper.infrastructure.exchanges._trade_candle_builder import QueuedCandleStream
from snapper.infrastructure.exchanges._trade_candle_builder import TradeCandleBuilder
from snapper.infrastructure.exchanges._trade_candle_builder import enqueue_or_drop_oldest_candle
from snapper.infrastructure.exchanges._ws_queue import attach_connector_wake_hooks
from snapper.infrastructure.exchanges._ws_queue import iter_ws_queue
from snapper.infrastructure.exchanges._ws_queue import wake_ws_queue
from snapper.infrastructure.exchanges.adapters.kraken_futures import _ORDER_TYPE_MAP
from snapper.infrastructure.exchanges.adapters.kraken_futures import _SIDE_MAP
from snapper.infrastructure.exchanges.adapters.kraken_futures import _STATUS_MAP
from snapper.infrastructure.exchanges.adapters.kraken_futures import _raw_fill_decimal
from snapper.infrastructure.exchanges.adapters.kraken_futures import parse_kraken_futures_fill
from snapper.infrastructure.exchanges.adapters.kraken_futures import parse_kraken_futures_instrument
from snapper.infrastructure.exchanges.adapters.kraken_futures import parse_kraken_futures_ticker
from snapper.infrastructure.exchanges.adapters.kraken_futures import parse_kraken_futures_trade
from snapper.infrastructure.exchanges.base import ExchangeClientBase
from snapper.infrastructure.exchanges.catalog_retry import load_market_catalog
from snapper.infrastructure.exchanges.ccxt_json import with_stdlib_ccxt_json
from snapper.infrastructure.exchanges.contracts import AccountBalance
from snapper.infrastructure.exchanges.contracts import CandleUpdate
from snapper.infrastructure.exchanges.contracts import CapabilityStatus
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import ExecutionApiRoute
from snapper.infrastructure.exchanges.contracts import ExecutionObservationContext
from snapper.infrastructure.exchanges.contracts import ExecutionUpdate
from snapper.infrastructure.exchanges.contracts import FundingRateSnapshot
from snapper.infrastructure.exchanges.contracts import InstrumentPairDescriptor
from snapper.infrastructure.exchanges.contracts import LiquidityIndicator
from snapper.infrastructure.exchanges.contracts import NativeBalanceEntry
from snapper.infrastructure.exchanges.contracts import NativeBalanceObservation
from snapper.infrastructure.exchanges.contracts import OhlcvSnapshot
from snapper.infrastructure.exchanges.contracts import OpenPositionSnapshot
from snapper.infrastructure.exchanges.contracts import OrderFillSummary
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.contracts import PrivateExecutionObservation
from snapper.infrastructure.exchanges.contracts import TickerSnapshot
from snapper.infrastructure.exchanges.contracts import TickerUpdate
from snapper.infrastructure.exchanges.contracts import TradeUpdate
from snapper.infrastructure.exchanges.contracts import is_usable_venue_order_id
from snapper.infrastructure.exchanges.errors import AmbiguousOrderCancelError
from snapper.infrastructure.exchanges.errors import AmbiguousOrderSubmitError
from snapper.infrastructure.exchanges.errors import CircuitBreakerOpenError
from snapper.infrastructure.exchanges.errors import OrderNotFoundError
from snapper.infrastructure.exchanges.errors import RestPoolDispatchError
from snapper.infrastructure.exchanges.execution_observation_capture import (
    build_private_execution_observation,
)
from snapper.infrastructure.exchanges.execution_wire_receipts import (
    install_private_execution_wire_capture,
)
from snapper.infrastructure.exchanges.execution_wire_receipts import is_execution_control_message
from snapper.infrastructure.exchanges.execution_wire_receipts import private_message_wire_bytes
from snapper.infrastructure.exchanges.kraken_closed_candles import ClosedCandleRequest
from snapper.infrastructure.exchanges.kraken_execution_routes import futures_execution_route
from snapper.infrastructure.exchanges.kraken_futures_authenticated_socket import (
    authenticated_private_close_resolved,
)
from snapper.infrastructure.exchanges.kraken_futures_authenticated_socket import (
    authenticated_private_frame_ticket,
)
from snapper.infrastructure.exchanges.kraken_futures_authenticated_socket import (
    bind_authenticated_private_client,
)
from snapper.infrastructure.exchanges.kraken_futures_balance_epoch import (
    active_futures_connection_epoch,
)
from snapper.infrastructure.exchanges.kraken_futures_balance_epoch import (
    install_futures_balance_epoch_capture,
)
from snapper.infrastructure.exchanges.kraken_futures_balance_epoch import (
    private_futures_message_epoch,
)
from snapper.infrastructure.exchanges.kraken_futures_balance_stream import (
    CapturedNativeBalanceFrame,
)
from snapper.infrastructure.exchanges.kraken_futures_balance_stream import (
    KrakenFuturesBalanceStream,
)
from snapper.infrastructure.exchanges.kraken_futures_balance_stream import futures_balance_channel
from snapper.infrastructure.exchanges.kraken_futures_closed_candles import FuturesClosedCandle
from snapper.infrastructure.exchanges.kraken_futures_closed_candles import (
    parse_kraken_futures_closed_candles,
)
from snapper.infrastructure.exchanges.kraken_futures_discovery import load_futures_public_markets
from snapper.infrastructure.exchanges.kraken_futures_private_receive import (
    bind_owned_futures_private_callback,
)
from snapper.infrastructure.exchanges.kraken_rest_egress import KrakenRestOperationKind
from snapper.infrastructure.exchanges.kraken_rest_egress import RestProxyTarget
from snapper.infrastructure.exchanges.kraken_rest_egress import ccxt_proxy_target
from snapper.infrastructure.exchanges.kraken_rest_egress import futures_sdk_proxy_target
from snapper.infrastructure.exchanges.kraken_rest_egress import route_kraken_rest_sync_call
from snapper.infrastructure.exchanges.kraken_sdk_patches import apply_kraken_ws_teardown_hardening
from snapper.infrastructure.exchanges.kraken_sdk_patches import force_close_ws_client
from snapper.infrastructure.exchanges.kraken_sdk_patches import start_kraken_ws
from snapper.infrastructure.exchanges.native_balance_source import NativeBalanceProfileObservation
from snapper.infrastructure.exchanges.prepared_private_key import PreparedKeyToken
from snapper.infrastructure.exchanges.private_socket_authentication import PrivateRuntimeSelection
from snapper.infrastructure.symbols.functions import is_market_data_channel_available
from snapper.infrastructure.symbols.functions import kraken_futures_ws_to_native
from snapper.infrastructure.symbols.functions import native_to_kraken_futures_ws

type _PrivateObservationCapture = Callable[[PrivateExecutionObservation], Awaitable[str | None]]
type _PrivateFrameSinkFactory = Callable[[object | None, bytes | None], _PrivateObservationCapture]

apply_kraken_ws_teardown_hardening()

_CREDENTIALS_REQUIRED_MSG = "API credentials required for authenticated operations"
_TRIGGER_ORDER_TYPES = frozenset(
    {
        ExchangeOrderTypeEnum.STOP_LOSS,
        ExchangeOrderTypeEnum.STOP_LOSS_LIMIT,
        ExchangeOrderTypeEnum.TAKE_PROFIT,
    }
)
_PUBLIC_WS_NOT_CONNECTED_MSG = "WebSocket client not connected"
_QUEUE_DRAIN_TIMEOUT = 0.1
_WS_CLOSE_TIMEOUT_S = 10.0
"""Upper bound on a WebSocket close so a blackholed socket cannot hang the
liveness-recovery teardown or process shutdown indefinitely."""

_WS_CONNECT_TIMEOUT_S = 20.0
"""Upper bound on a WebSocket connect (``FuturesWSClient.start``) so a connect
that never completes cannot wedge liveness recovery.

The python-kraken-sdk's ``start`` polls for the socket with a connect timeout
that never fires (``while (timeout := 0.0) < 10`` resets the counter every
iteration), so on a prolonged blackout — where the connector hits
``MAX_RECONNECT_NUM`` and exits without ever setting the socket — ``start``
loops forever. Bounding it here turns that permanent hang into a timeout that
tears the partial client down and lets the recovery loop retry with a fresh
client, which reconnects once the network returns instead of requiring a
process restart."""

_SDK_SEND_TIMEOUT_S = 5.0
"""Upper bound on a single SDK subscribe/unsubscribe send (public AND private).

The Futures SDK's ``ConnectFuturesWebsocket.send_message`` polls
``while not self.socket: await asyncio.sleep(0.4)`` with NO exit condition, so
a send issued against a client whose connection task died before the socket
was ever assigned blocks forever. In the 2026-06-09 blackout fault test one
such send wedged while holding ``_public_subscribe_lock``, queueing every
other subscribe path (replay, health retries, consumer chunk subscribes)
behind it permanently — the feed stayed CONNECTED-BUT-DARK until a process
restart. Bounding each send makes a socketless client raise ``TimeoutError``
out of the lock instead; callers already treat a raising send as a retryable
failure. A healthy send completes in well under 100 ms, so 5 s cannot
false-trip."""

_REPLAY_CLIENT_REPLACED_MSG = "WebSocket client replaced during subscription replay"
_CONNECT_OWNERSHIP_LOST_MSG = "WebSocket client replaced during connect"
_QUEUE_MAX_SIZE = 10000
_TICK_QUEUE_MAX_SIZE = 50000
_FUTURES_PLACED_STATUSES = frozenset(_STATUS_MAP)
_FUTURES_ORDER_STATUS_MAP: Final[dict[str, ExchangeOrderStatusEnum]] = {
    **_STATUS_MAP,
    "TRIGGER_PLACED": ExchangeOrderStatusEnum.OPEN,
    "REJECTED": ExchangeOrderStatusEnum.EXPIRED,
    "TRIGGER_ACTIVATION_FAILURE": ExchangeOrderStatusEnum.EXPIRED,
}
_FUTURES_CANCEL_REFUSED_STATUSES: Final[frozenset[str]] = frozenset({"rejected"})
_FUTURES_RECOGNIZED_CANCEL_STATUSES: Final[frozenset[str]] = (
    frozenset(_STATUS_MAP) | _FUTURES_CANCEL_REFUSED_STATUSES | frozenset({"notFound"})
)
_FUTURES_REFUSED_STATUSES = frozenset(
    {
        "authenticationError",
        "insufficientAvailableFunds",
        "requiredArgumentMissing",
        "apiLimitExceeded",
        "invalidUnit",
        "Unavailable",
        "invalidAccount",
        "notFound",
        "orderForEditNotFound",
        "wouldProcessAfterSpecifiedTime",
    }
)
"""Boot-time absorption budget for ticker and candle producer queues.

The Kraken Futures broker, like Spot, replays a wildcard snapshot of
every subscribed instrument's ticker on initial subscribe + the
``TradeCandleBuilder`` aggregator emits a synthetic candle per trade
during the boot replay window. The 2026-05-25 post-restart 5-minute
slice counted 5 drop-oldest WARN records on the Futures tick queue
(smaller burst than Spot — fewer instruments). The 2026-05-26 Spot
analysis showed the candle queue is the next bottleneck once the
tick queue stops being one; the Futures candle queue follows the
same producer/consumer ratio, so we pre-emptively widen both here
to match. ``trade``/``execution`` queues stay at ``_QUEUE_MAX_SIZE``
(10 k) — no drops observed."""
_FILLS_PAGE_SIZE: Final[int] = 100
"""How many fills Kraken Futures returns at most. They are the newest of the account."""

_PARTIAL_END_AFTER_S: Final[float] = 60.0
"""How old the last fill of an unlisted, partly filled order must be before it counts as over.

Kraken can list a new order a moment late. The check adds ``MIN_SETTLEMENT_DELAY_SECONDS``
to absorb clock skew between this host and Kraken, matching ``_reaches_back_to_order``."""

_PUBLIC_SUBSCRIBE_MIN_INTERVAL_S = 0.075
_RATE_LIMITED_COOLDOWN_S = 5.0
_ALREADY_SUBSCRIBED_FUTURES_ALERT = "Already subscribed to feed, re-requesting"
"""Kraken Futures WS server alert text emitted when the broker detects
that a feed/product subscription request races against an existing
in-server subscription. Benign: fires during our publisher health-loop
replays and on broker-side reconnect echoes. The Spot equivalent
``'Already subscribed'`` is filtered in the SDK-level monkeypatch
(see :mod:`snapper.infrastructure.exchanges.kraken_sdk_patches`), but
Futures uses a separate ``ConnectFuturesWebsocket`` client that does
not flow through that patch; the gate lives at the publisher
``_handle_alert_event`` boundary instead."""

_TIMEFRAME_SECONDS: dict[str, int] = {
    "1m": 60,
    "5m": 300,
    "15m": 900,
    "1h": 3600,
    "4h": 14400,
    "1d": 86400,
}


def _tracker_feed_key(feed: str) -> str:
    """Normalize Futures feed names to tracker channel keys.

    Args:
        feed: Kraken Futures feed name from a subscription or data frame.

    Returns:
        Tracker channel key.
    """
    if feed in {"ticker", "ticker_lite"}:
        return "ticker"
    if feed in {"trade", "trade_snapshot"}:
        return "trade"
    return feed


def _timeframe_to_seconds(timeframe: str) -> int:
    """Convert CCXT timeframe string to duration in seconds.

    Args:
        timeframe: Candle interval (e.g., ``1m``, ``1h``, ``1d``).

    Returns:
        Duration in seconds.

    Raises:
        ValueError: If timeframe is not supported.
    """
    try:
        return _TIMEFRAME_SECONDS[timeframe]
    except KeyError as exc:
        supported = ", ".join(sorted(_TIMEFRAME_SECONDS))
        raise ValueError(f"Unsupported timeframe: {timeframe}. Supported: {supported}") from exc


_DROP_LOG_INTERVAL_S = 1.0
_drop_counters: dict[str, list[float]] = {}


def _enqueue_or_drop_oldest(queue: asyncio.Queue[Any], item: Any, label: str) -> None:
    """Put item on queue, dropping the oldest if full.

    Logs are rate-limited to one summary line per
    ``_DROP_LOG_INTERVAL_S`` seconds per ``label`` so a sustained
    drop-oldest burst does not amplify log I/O on the publisher hot
    path.

    Args:
        queue: Bounded asyncio queue.
        item: Item to enqueue.
        label: Human-readable label for the warning log.
    """
    try:
        queue.put_nowait(item)
    except asyncio.QueueFull:
        counters = _drop_counters.setdefault(label, [0.0, 0.0])
        counters[0] += 1
        now = monotonic()
        if now - counters[1] >= _DROP_LOG_INTERVAL_S:
            logger.warning(
                f"{label} queue full, dropped {int(counters[0])} messages "
                f"in last {now - counters[1]:.1f}s (drop-oldest backpressure)"
            )
            counters[0] = 0.0
            counters[1] = now
        queue.get_nowait()
        queue.put_nowait(item)


def _map_kraken_order_type(raw: str) -> ExchangeOrderTypeEnum:
    """Map Kraken Futures order type string to ExchangeOrderTypeEnum.

    Args:
        raw: Kraken order type (e.g., ``lmt``, ``mkt``).

    Returns:
        Corresponding ExchangeOrderTypeEnum value.
    """
    return _ORDER_TYPE_MAP.get(raw, ExchangeOrderTypeEnum.LIMIT)


def _map_kraken_status(raw: str) -> ExchangeOrderStatusEnum:
    """Map Kraken Futures order status string to ExchangeOrderStatusEnum.

    Args:
        raw: Kraken order status (e.g., ``placed``, ``filled``).

    Returns:
        Corresponding ExchangeOrderStatusEnum value.
    """
    return _STATUS_MAP.get(raw, ExchangeOrderStatusEnum.OPEN)


def _require_futures_submit_identity(
    result: object, request: ExchangeOrderRequest
) -> tuple[str, str]:
    """Require explicit placement evidence without copying unclassified provider fields to errors.

    Only a status that Kraken wrote and that doesn't mean "placed" counts as an answer.
    Without one the order may exist, so the error is treated like a lost answer.
    """
    send_status = result.get("sendStatus") if isinstance(result, dict) else None
    if not isinstance(send_status, dict):
        raise AmbiguousOrderSubmitError(
            client_order_id=request.client_order_id,
            instrument=request.symbol,
            message=(
                "Kraken Futures answered create_order without a usable sendStatus "
                "(order may exist)"
            ),
        )
    order_id = send_status.get("order_id")
    status = send_status.get("status")
    if not isinstance(order_id, str) or not order_id.strip():
        raise AmbiguousOrderSubmitError(
            client_order_id=request.client_order_id,
            instrument=request.symbol,
            message=(
                "Kraken Futures answered create_order without a usable order id "
                "(order may exist)"
            ),
            venue_answered=isinstance(status, str) and status in _FUTURES_REFUSED_STATUSES,
        )
    if not isinstance(status, str) or not status:
        raise AmbiguousOrderSubmitError(
            client_order_id=request.client_order_id,
            instrument=request.symbol,
            message=(
                "Kraken Futures answered create_order without a usable placement status "
                "(order may exist)"
            ),
        )
    if status in _FUTURES_PLACED_STATUSES:
        return order_id, status
    if status in _FUTURES_REFUSED_STATUSES:
        raise RuntimeError(f"Kraken Futures definitively refused order placement: {status}")
    raise AmbiguousOrderSubmitError(
        client_order_id=request.client_order_id,
        instrument=request.symbol,
        message=(
            "Kraken Futures answered create_order with an unclassified placement status "
            "(order may exist)"
        ),
        venue_answered=True,
    )


def _normalize_futures_symbol(symbol: str) -> str:
    """Normalize a Kraken Futures WS or native symbol to canonical uppercase form."""
    cleaned = symbol.strip().upper()
    try:
        return kraken_futures_ws_to_native(cleaned)
    except Exception:
        return cleaned


def _is_not_listed_status(entry: dict[str, Any]) -> bool:
    """Report whether a status entry carries a Kraken Futures not-listed label."""
    status = entry.get("status")
    return isinstance(status, str) and status.strip().lower() in ("notfound", "invalidorderid")


def _id_field_contradicts(
    entry: dict[str, Any], keys: tuple[str, ...], expected: str | None
) -> bool:
    """Report whether any present identifier field on an absence marker contradicts expected."""
    for key in keys:
        raw = entry.get(key)
        if raw is None:
            continue
        if not isinstance(raw, str) or (expected is not None and raw.strip() != expected):
            return True
    return False


def _symbol_field_contradicts(entry: dict[str, Any], expected_symbol: str | None) -> bool:
    """Report whether a present symbol field on an absence marker contradicts expected."""
    raw_symbol = entry.get("symbol")
    if raw_symbol is None:
        return False
    if not isinstance(raw_symbol, str):
        return True
    if expected_symbol is None:
        return False
    return _normalize_futures_symbol(raw_symbol) != _normalize_futures_symbol(expected_symbol)


def _first_str_field(payload: dict[str, Any], keys: tuple[str, ...]) -> str | None:
    """Return the first non-empty string field present on ``payload`` among ``keys``."""
    for key in keys:
        raw = payload.get(key)
        if isinstance(raw, str) and raw.strip():
            return raw.strip()
    return None


def _entry_identity_contradicts(
    entry: dict[str, Any],
    *,
    expected_order_id: str | None = None,
    expected_client_order_id: str | None = None,
    expected_symbol: str | None = None,
) -> bool:
    """Report whether any identity field present on ``entry`` contradicts expected values."""
    return (
        _id_field_contradicts(entry, ("orderId", "order_id"), expected_order_id)
        or _id_field_contradicts(entry, ("cliOrdId", "client_order_id"), expected_client_order_id)
        or _symbol_field_contradicts(entry, expected_symbol)
    )


def _outer_inner_identity_contradicts(entry: dict[str, Any], inner: dict[str, Any]) -> bool:
    """Report whether outer status-entry identity fields disagree with the nested order dict."""
    return _entry_identity_contradicts(
        entry,
        expected_order_id=_first_str_field(inner, ("orderId", "order_id")),
        expected_client_order_id=_first_str_field(inner, ("cliOrdId", "client_order_id")),
        expected_symbol=_first_str_field(inner, ("symbol",)),
    )


def _is_not_listed(
    entry: object,
    *,
    expected_order_id: str | None = None,
    expected_client_order_id: str | None = None,
    expected_symbol: str | None = None,
) -> bool:
    """Report whether an order-status entry validly says Kraken does not list the order."""
    if not isinstance(entry, dict) or not _is_not_listed_status(entry):
        return False
    nested = entry.get("order")
    if nested is not None and (not isinstance(nested, dict) or bool(nested)):
        return False
    return not _entry_identity_contradicts(
        entry,
        expected_order_id=expected_order_id,
        expected_client_order_id=expected_client_order_id,
        expected_symbol=expected_symbol,
    )


def _validate_status_entry_identity(
    entry: dict[str, Any],
    nested: dict[str, Any] | None,
    order_id: str,
    symbol: str | None,
    expected_client_order_id: str | None = None,
) -> None:
    """Validate outer and nested identity fields on a non-absence order-status entry."""
    if _entry_identity_contradicts(
        entry,
        expected_order_id=order_id,
        expected_client_order_id=expected_client_order_id,
        expected_symbol=symbol,
    ):
        raise RuntimeError(
            f"Kraken Futures order-status entry for {order_id} has contradictory outer identity"
        )
    if nested is not None and _entry_identity_contradicts(
        nested,
        expected_order_id=order_id,
        expected_client_order_id=expected_client_order_id,
        expected_symbol=symbol,
    ):
        raise RuntimeError(
            f"Kraken Futures order-status entry for {order_id} has contradictory nested identity"
        )
    id_source = nested if nested else entry
    if _first_str_field(id_source, ("orderId", "order_id")) != order_id:
        raise RuntimeError(
            f"Kraken Futures order-status entry for {order_id} lacks matching order identity"
        )


def _validate_single_status_entry(
    entry: object,
    order_id: str,
    symbol: str | None,
    expected_client_order_id: str | None = None,
) -> dict[str, Any] | None:
    """Validate one single-order status entry, returning None only on valid absence."""
    if not isinstance(entry, dict):
        raise RuntimeError(
            f"Kraken Futures order-status answer for {order_id} has a non-dict entry"
        )
    if _is_not_listed(
        entry,
        expected_order_id=order_id,
        expected_client_order_id=expected_client_order_id,
        expected_symbol=symbol,
    ):
        return None
    nested = entry.get("order")
    if nested is not None and not isinstance(nested, dict):
        raise RuntimeError(
            f"Kraken Futures order-status answer for {order_id} has a malformed nested order"
        )
    if _is_not_listed_status(entry):
        raise RuntimeError(
            f"Kraken Futures not-found marker for {order_id} has invalid payload or identity"
        )
    _validate_status_entry_identity(
        entry,
        nested,
        order_id,
        symbol,
        expected_client_order_id,
    )
    return entry


def _extract_order_status_entry(
    result: object,
    order_id: str,
    symbol: str | None,
    expected_client_order_id: str | None = None,
) -> dict[str, Any] | None:
    """Extract one validated order-status entry from a reply, or None on valid absence."""
    if not isinstance(result, dict):
        raise RuntimeError(f"Kraken Futures order-status answer for {order_id} is not a dict")
    if "result" in result and result["result"] != "success":
        raise RuntimeError(
            f"Kraken Futures order-status answer for {order_id} "
            f"reported result={result['result']!r}"
        )
    orders = result.get("orders")
    if not isinstance(orders, list):
        raise RuntimeError(
            f"Kraken Futures order-status answer for {order_id} lacks an 'orders' list"
        )
    if not orders:
        return None
    if len(orders) != 1:
        raise RuntimeError(
            f"Kraken Futures order-status answer for {order_id} returned {len(orders)} entries"
        )
    return _validate_single_status_entry(
        orders[0], order_id, symbol, expected_client_order_id=expected_client_order_id
    )


def _names_its_order(row: object) -> bool:
    """Say whether a row of a fills reply states which order it belongs to.

    An ID with spaces around it doesn't count, because it could be the one that is
    looked for and yet doesn't match it.
    """
    order_id = row.get("order_id") if isinstance(row, dict) else None
    return isinstance(order_id, str) and order_id != "" and order_id == order_id.strip()


def _client_ids_contradict(*payloads: dict[str, Any]) -> bool:
    """Report whether echoed client order IDs disagree within or across reply layers."""
    seen: str | None = None
    for payload in payloads:
        for key in ("cliOrdId", "client_order_id"):
            raw = payload.get(key)
            if raw is None:
                continue
            if not isinstance(raw, str) or not raw.strip():
                return True
            cleaned = raw.strip()
            if seen is None:
                seen = cleaned
            elif cleaned != seen:
                return True
    return False


def _cancel_event_type_is_cancel(event: dict[str, Any]) -> bool:
    """Report whether an ``orderEvents`` entry carries the documented CANCEL type."""
    event_type = event.get("type")
    return isinstance(event_type, str) and event_type.strip().upper() == "CANCEL"


def _cancel_event_uid_contradicts(event: dict[str, Any], order_id: str) -> bool:
    """Report whether a CANCEL event carries a non-matching or malformed order ``uid``."""
    raw_uid = event.get("uid")
    if raw_uid is None:
        return False
    return not isinstance(raw_uid, str) or raw_uid.strip() != order_id


def _extract_cancel_event(
    cancel_status: dict[str, Any],
    order_id: str,
    symbol: str | None,
) -> tuple[dict[str, Any] | None, str | None]:
    """Validate outer ``cancelStatus`` identity and extract a single event dict when present."""
    if _entry_identity_contradicts(
        cancel_status, expected_order_id=order_id, expected_symbol=symbol
    ) or _client_ids_contradict(cancel_status):
        return None, "contradictory outer cancelStatus identity"
    events = cancel_status.get("orderEvents")
    if events is None or events == []:
        return None, None
    if not isinstance(events, list):
        return None, "malformed orderEvents container"
    if len(events) != 1:
        return None, "multi-event cancel reply requires status read-back"
    if not isinstance(events[0], dict):
        return None, "malformed orderEvents entry"
    return events[0], None


def _validate_cancel_event(
    cancel_status: dict[str, Any],
    event: dict[str, Any],
    order_id: str,
    symbol: str | None,
) -> str | None:
    """Validate one ``orderEvents`` entry on a cancel reply, returning a read-back reason if unusable."""
    if _entry_identity_contradicts(
        event, expected_order_id=order_id, expected_symbol=symbol
    ) or _client_ids_contradict(cancel_status, event):
        return "contradictory cancel event identity"
    if not _cancel_event_type_is_cancel(event):
        return "non-CANCEL order event requires status read-back"
    if _cancel_event_uid_contradicts(event, order_id):
        return "contradictory CANCEL event uid"
    return None


def _extract_cancel_inline_order(
    cancel_status: dict[str, Any],
    status_str: str | None,
    order_id: str,
    symbol: str | None,
) -> tuple[dict[str, Any] | None, str | None]:
    """Validate ``cancelStatus`` and optional inline ``orderEvents`` identity.

    Args:
        cancel_status: Inner ``cancelStatus`` dictionary.
        status_str: Non-blank venue status string on ``cancelStatus``, or None.
        order_id: Requested Kraken Futures exchange order ID.
        symbol: Optional expected native symbol.

    Returns:
        Tuple ``(order_data, read_back_reason)`` where ``order_data`` is a
        validated inline CANCEL order dict ready for conversion, ``(None, None)``
        means no inline order payload was supplied (or status was absent) and
        identity did not contradict ``order_id``, and ``(None, reason)`` means
        the reply must be resolved via validated status read-back.
    """
    event, reason = _extract_cancel_event(cancel_status, order_id, symbol)
    if reason is not None or event is None:
        return None, reason
    event_reason = _validate_cancel_event(cancel_status, event, order_id, symbol)
    if event_reason is not None:
        return None, event_reason
    raw_order = event.get("order")
    if raw_order is None or raw_order == {}:
        return None, None
    if not isinstance(raw_order, dict):
        return None, "malformed inline cancel order payload"
    if (
        _entry_identity_contradicts(raw_order, expected_order_id=order_id, expected_symbol=symbol)
        or _client_ids_contradict(cancel_status, event, raw_order)
        or _first_str_field(raw_order, ("orderId", "order_id")) != order_id
    ):
        return None, "invalid or mismatched inline order identity"
    if status_str is None:
        return None, None
    if _map_kraken_status(status_str) != ExchangeOrderStatusEnum.CANCELED:
        return None, "non-cancelled status with inline order requires status read-back"
    return raw_order, None


def _validate_cancel_status_field(
    cancel_status: dict[str, Any],
) -> tuple[str | None, str | None]:
    """Extract a recognized ``cancelStatus.status`` or report why read-back is required."""
    if "status" not in cancel_status:
        return None, None
    status_raw = cancel_status["status"]
    if not isinstance(status_raw, str) or not status_raw.strip():
        return None, "malformed cancelStatus status field"
    if status_raw not in _FUTURES_RECOGNIZED_CANCEL_STATUSES:
        return None, "unrecognized cancelStatus status field"
    return status_raw, None


def _validate_cancel_envelope(
    result: object,
) -> tuple[dict[str, Any] | None, str | None, str | None]:
    """Validate top-level cancel reply structure and extract ``(cancelStatus, status_str, reason)``."""
    if not isinstance(result, dict):
        return None, None, "non-dict cancel reply"
    if "result" in result and result["result"] != "success":
        return None, None, "non-success top-level result"
    if "cancelStatus" not in result:
        return None, None, None
    raw_status = result["cancelStatus"]
    if not isinstance(raw_status, dict):
        return None, None, "malformed cancelStatus payload"
    status_str, status_reason = _validate_cancel_status_field(raw_status)
    return raw_status, status_str, status_reason


def _status_entry_requires_positive_fill(entry: dict[str, Any]) -> bool:
    """Report whether an order-status entry carries Kraken's post-execution rejection code."""
    raw_error = entry.get("error")
    return isinstance(raw_error, str) and raw_error.strip().upper() == "REJECTED_AFTER_EXECUTION"


def _resolve_status_entry_status(
    entry: dict[str, Any],
    inner: dict[str, Any] | None = None,
) -> ExchangeOrderStatusEnum:
    """Resolve a recognized Kraken Futures ``get_orders_status`` enum value."""
    if "status" in entry:
        raw_status = entry["status"]
    elif inner is not None and "status" in inner:
        raw_status = inner["status"]
    else:
        raw_status = None
    if not isinstance(raw_status, str) or raw_status not in _FUTURES_ORDER_STATUS_MAP:
        raise RuntimeError("Kraken Futures order-status entry carries an unrecognized venue status")
    return _FUTURES_ORDER_STATUS_MAP[raw_status]


def _reaches_back_to_order(fills: list[dict[str, Any]], client_order_id: str | None) -> bool:
    """Report whether a list of fills starts before an order was made.

    Kraken returns the last 100 fills only. A shorter list has all of them. In a full one,
    the oldest fill has to be older than the order. The client ID says when that was, because
    Snapper uses UUIDs of version 7. Kraken's clock may differ from the one that made the ID.
    """
    if len(fills) < _FILLS_PAGE_SIZE:
        return True
    times = [_parse_futures_fill_time(fill.get("fillTime")) for fill in fills]
    oldest = min((at.timestamp() for at in times if at is not None), default=math.inf)
    try:
        made = UUID(client_order_id)
    except TypeError, ValueError:
        return False
    return made.version == 7 and oldest + MIN_SETTLEMENT_DELAY_SECONDS <= made.time / 1000


def _map_kraken_side(raw: str) -> OrderSideEnum:
    """Map Kraken Futures side string to OrderSideEnum.

    Args:
        raw: Kraken side string (``buy`` or ``sell``).

    Returns:
        Corresponding OrderSideEnum value.
    """
    return _SIDE_MAP.get(raw, OrderSideEnum.BUY)


def _parse_nonneg_finite_float(raw: object) -> float | None:
    """Return a non-negative finite float from a raw venue field, or None."""
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, str):
        raw = raw.strip()
        if not raw:
            return None
    if not isinstance(raw, int | float | str):
        return None
    try:
        parsed = float(raw)
    except ValueError, OverflowError:
        return None
    if not math.isfinite(parsed) or parsed < 0.0:
        return None
    return parsed


_SDK_EXPLICIT_TOTAL_KEYS: tuple[str, ...] = ("size", "qty")
_SDK_TOTAL_SIZE_KEYS: tuple[str, ...] = ("size", "quantity", "qty")


@dataclass(frozen=True, slots=True)
class KrakenFuturesOrderFill:
    """One validated venue execution row from Kraken Futures ``get_fills()``."""

    fill_id: str
    order_id: str
    price: float
    size: float
    timestamp: datetime
    fee_paid: float | None = None
    fee_currency: str | None = None
    liquidity_ind: LiquidityIndicator | None = None
    price_decimal: str | None = None
    size_decimal: str | None = None
    fee_decimal: str | None = None


@dataclass(frozen=True, slots=True)
class KrakenFuturesOrderFills:
    """The fills of one order in a ``get_fills()`` reply of Kraken Futures.

    Attributes:
        fills: Validated fills of the order, oldest first.
        complete: False if the reply also has a row that doesn't say which order it
            belongs to. That row could be a fill of this order. The listed fills can
            still be booked, but they don't prove how much was filled in the end.
    """

    fills: list[KrakenFuturesOrderFill]
    complete: bool = True


def total_fill_size(fills: list[KrakenFuturesOrderFill]) -> float:
    """Add up fills exactly as the venue wrote them, so "0.1" and "0.2" make 0.3.

    Args:
        fills: Validated fills of one order.

    Returns:
        The exact sum, or the float sum if a fill has no exact size.
    """
    exact = [Decimal(fill.size_decimal) for fill in fills if fill.size_decimal is not None]
    if len(exact) == len(fills):
        return float(sum(exact, Decimal(0)))
    return math.fsum(fill.size for fill in fills)


def _canonical_fill_decimal(value: Decimal) -> str:
    """Return an order-independent canonical plain decimal string for ``value``."""
    if value == 0:
        return "0"
    plain = format(value, "f")
    return plain.rstrip("0").rstrip(".") if "." in plain else plain


def _merge_fill_number(
    left_val: float,
    left_dec: str | None,
    right_val: float,
    right_dec: str | None,
) -> tuple[bool, str | None]:
    """Compare and merge one numeric fill field across duplicate ``fill_id`` rows.

    When both rows supply exact decimal operands, compare normalized exact
    ``Decimal`` values so float-alias conflicts fail closed while numerically
    equivalent representations deduplicate identically in either row order.
    When only one row supplies exact decimal evidence, retain it if compatible
    with the other row's float representation.
    """
    if left_dec is not None and right_dec is not None:
        left_d = Decimal(left_dec)
        right_d = Decimal(right_dec)
        if not left_d.compare(right_d).is_zero():
            return False, None
        merged = left_dec if left_dec == right_dec else _canonical_fill_decimal(left_d)
        return True, merged
    if left_val != right_val:
        return False, None
    return True, left_dec if left_dec is not None else right_dec


def _merge_fill_fee(
    left: KrakenFuturesOrderFill,
    right: KrakenFuturesOrderFill,
) -> tuple[bool, str | None]:
    """Compare and merge optional fee evidence across duplicate ``fill_id`` rows."""
    if left.fee_paid is None and right.fee_paid is None and left.fee_currency == right.fee_currency:
        return True, None
    if left.fee_paid is None or right.fee_paid is None or left.fee_currency != right.fee_currency:
        return False, None
    return _merge_fill_number(left.fee_paid, left.fee_decimal, right.fee_paid, right.fee_decimal)


def _merge_duplicate_order_fill(
    left: KrakenFuturesOrderFill,
    right: KrakenFuturesOrderFill,
) -> KrakenFuturesOrderFill | None:
    """Merge two REST fill rows sharing one ``fill_id``, or return ``None`` on conflict."""
    if left.timestamp != right.timestamp or left.liquidity_ind != right.liquidity_ind:
        return None
    price_ok, price_decimal = _merge_fill_number(
        left.price, left.price_decimal, right.price, right.price_decimal
    )
    size_ok, size_decimal = _merge_fill_number(
        left.size, left.size_decimal, right.size, right.size_decimal
    )
    fee_ok, fee_decimal = _merge_fill_fee(left, right)
    if not (price_ok and size_ok and fee_ok):
        return None
    return KrakenFuturesOrderFill(
        fill_id=left.fill_id,
        order_id=left.order_id,
        price=left.price,
        size=left.size,
        timestamp=left.timestamp,
        fee_paid=left.fee_paid,
        fee_currency=left.fee_currency,
        liquidity_ind=left.liquidity_ind,
        price_decimal=price_decimal,
        size_decimal=size_decimal,
        fee_decimal=fee_decimal,
    )


def _parse_futures_fill_time(raw: object) -> datetime | None:
    """Parse a timezone-aware ISO-8601 Kraken Futures REST ``fillTime`` into UTC."""
    if not isinstance(raw, str):
        return None
    text = raw.strip()
    if not text or not any(sep in text for sep in ("T", "t", " ")):
        return None
    iso_value = f"{text[:-1]}+00:00" if text.endswith(("Z", "z")) else text
    try:
        parsed = datetime.fromisoformat(iso_value)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(UTC)


def _parse_futures_liquidity_ind(raw: object) -> LiquidityIndicator | None:
    """Map Kraken Futures REST ``fillType`` to a canonical liquidity indicator."""
    if raw == "maker":
        return "m"
    if raw == "taker":
        return "t"
    return None


@dataclass(frozen=True, slots=True)
class _SdkSizeFields:
    """Parsed size and remaining fields extracted from a Kraken Futures SDK order."""

    explicit_totals: dict[str, float]
    quantity: float | None
    unfilled: float | None
    all_valid: bool


@dataclass(frozen=True, slots=True)
class _QuantityResolutionContext:
    """Endpoint-specific context for normalizing Kraken Futures SDK order quantities."""

    status: ExchangeOrderStatusEnum = ExchangeOrderStatusEnum.OPEN
    quantity_role: Literal["total", "status"] = "total"
    expected_amount: float | None = None


def _resolve_sdk_order_filled(data: dict[str, Any]) -> tuple[float | None, float]:
    """Return ``(proven_filled, observed_filled)`` for a Kraken Futures SDK order.

    A proven fill requires at least one fill field (``filledSize`` / ``filled``),
    every present fill field parsing as a non-negative finite number, and mutual
    agreement when both are present. Conflicting or partially invalid fill fields
    still retain the highest valid positive fill in ``observed_filled`` so
    downstream missing-fill gates never erase a positive execution observation.

    Args:
        data: Raw SDK order dictionary.

    Returns:
        Tuple of ``(proven_filled, observed_filled)``.
    """
    present_keys = [key for key in ("filledSize", "filled") if key in data]
    if not present_keys:
        return None, 0.0
    parsed = [_parse_nonneg_finite_float(data[key]) for key in present_keys]
    valid = [value for value in parsed if value is not None]
    observed = max(valid) if valid else 0.0
    if len(valid) != len(present_keys):
        return None, observed
    if len(valid) == 2 and not math.isclose(valid[0], valid[1]):
        return None, observed
    return valid[0], observed


def _parse_sdk_size_fields(data: dict[str, Any]) -> _SdkSizeFields:
    """Parse explicit total-size, ``quantity``, and ``unfilledSize`` fields.

    Args:
        data: Raw SDK order dictionary.

    Returns:
        :class:`_SdkSizeFields` whose ``all_valid`` is False whenever any present
        non-null size field fails non-negative finite parsing.
    """
    explicit_totals: dict[str, float] = {}
    all_valid = True
    for key in _SDK_EXPLICIT_TOTAL_KEYS:
        if key in data and data[key] is not None:
            parsed = _parse_nonneg_finite_float(data[key])
            if parsed is None:
                all_valid = False
            else:
                explicit_totals[key] = parsed
    quantity: float | None = None
    if "quantity" in data and data["quantity"] is not None:
        quantity = _parse_nonneg_finite_float(data["quantity"])
        if quantity is None:
            all_valid = False
    unfilled: float | None = None
    if "unfilledSize" in data and data["unfilledSize"] is not None:
        unfilled = _parse_nonneg_finite_float(data["unfilledSize"])
        if unfilled is None:
            all_valid = False
    return _SdkSizeFields(
        explicit_totals=explicit_totals,
        quantity=quantity,
        unfilled=unfilled,
        all_valid=all_valid,
    )


def _matches_expected_amount(amount: float, expected_amount: float | None) -> bool:
    """Return whether ``amount`` matches an optional caller-known order size."""
    return expected_amount is None or math.isclose(amount, expected_amount)


def _quantity_matches_status_fields(
    quantity: float | None, amount: float, remaining: float
) -> bool:
    """Return whether a status-endpoint ``quantity`` agrees with either remaining or total."""
    return quantity is None or math.isclose(quantity, remaining) or math.isclose(quantity, amount)


def _resolve_total_role_quantities(
    proven_filled: float | None,
    filled: float,
    fields: _SdkSizeFields,
    expected_amount: float | None,
) -> tuple[float, float, float, bool]:
    """Resolve quantities where ``quantity`` is total order size (cancel schema)."""
    totals = dict(fields.explicit_totals)
    if fields.quantity is not None:
        totals["quantity"] = fields.quantity
    if fields.unfilled is not None:
        amount = filled + fields.unfilled
        consistent = (
            fields.all_valid
            and amount > 0.0
            and _matches_expected_amount(amount, expected_amount)
            and all(math.isclose(v, amount) for v in totals.values())
        )
        return amount, filled, fields.unfilled, proven_filled is not None and consistent
    if totals:
        amount = next(totals[k] for k in _SDK_TOTAL_SIZE_KEYS if k in totals)
        within_order = filled <= amount or math.isclose(filled, amount)
        consistent = (
            fields.all_valid
            and amount > 0.0
            and within_order
            and _matches_expected_amount(amount, expected_amount)
            and all(math.isclose(v, amount) for v in totals.values())
        )
        return amount, filled, max(0.0, amount - filled), proven_filled is not None and consistent
    return filled, filled, 0.0, False


def _resolve_status_quantity_only(
    filled_pair: tuple[float | None, float],
    qty: float,
    all_valid: bool,
    context: _QuantityResolutionContext,
) -> tuple[float, float, float, bool]:
    """Resolve a status-endpoint payload carrying only ``quantity`` and fill fields.

    Kraken Futures ``get_orders_status`` leaves ``quantity`` unspecified and
    live testing observed remaining semantics (including ``quantity=0`` on full
    execution and ``quantity < filled`` when more than half filled). When both
    ``filled > 0`` and ``quantity > 0`` with no other size field, require
    ``expected_amount`` corroboration (``filled + quantity == expected`` for
    remaining or ``quantity == expected`` for total) before proving the fill.
    """
    proven_filled, filled = filled_pair
    if not filled:
        consistent = (
            all_valid and qty > 0.0 and _matches_expected_amount(qty, context.expected_amount)
        )
        return qty, 0.0, qty, proven_filled is not None and consistent
    if not qty:
        zero_corroborated = context.status == ExchangeOrderStatusEnum.CLOSED or (
            context.expected_amount is not None and math.isclose(filled, context.expected_amount)
        )
        consistent = (
            all_valid
            and zero_corroborated
            and _matches_expected_amount(filled, context.expected_amount)
        )
        return filled, filled, 0.0, proven_filled is not None and consistent
    if context.expected_amount is not None:
        if math.isclose(filled + qty, context.expected_amount):
            return filled + qty, filled, qty, proven_filled is not None and all_valid
        if math.isclose(qty, context.expected_amount) and (
            filled <= qty or math.isclose(filled, qty)
        ):
            return qty, filled, max(0.0, qty - filled), proven_filled is not None and all_valid
    return filled + qty, filled, qty, False


def _resolve_status_role_quantities(
    proven_filled: float | None,
    filled: float,
    fields: _SdkSizeFields,
    context: _QuantityResolutionContext,
) -> tuple[float, float, float, bool]:
    """Resolve quantities for ``get_orders_status`` / open-orders endpoints."""
    if fields.unfilled is not None:
        amount = filled + fields.unfilled
        consistent = (
            fields.all_valid
            and amount > 0.0
            and _matches_expected_amount(amount, context.expected_amount)
            and all(math.isclose(v, amount) for v in fields.explicit_totals.values())
            and _quantity_matches_status_fields(fields.quantity, amount, fields.unfilled)
        )
        return amount, filled, fields.unfilled, proven_filled is not None and consistent
    if fields.explicit_totals:
        amount = next(
            fields.explicit_totals[k]
            for k in _SDK_EXPLICIT_TOTAL_KEYS
            if k in fields.explicit_totals
        )
        within_order = filled <= amount or math.isclose(filled, amount)
        remaining = max(0.0, amount - filled)
        consistent = (
            fields.all_valid
            and amount > 0.0
            and within_order
            and _matches_expected_amount(amount, context.expected_amount)
            and all(math.isclose(v, amount) for v in fields.explicit_totals.values())
            and _quantity_matches_status_fields(fields.quantity, amount, remaining)
        )
        return amount, filled, remaining, proven_filled is not None and consistent
    if fields.quantity is not None:
        return _resolve_status_quantity_only(
            (proven_filled, filled), fields.quantity, fields.all_valid, context
        )
    return filled, filled, 0.0, False


def _resolve_sdk_order_quantities(
    data: dict[str, Any],
    *,
    context: _QuantityResolutionContext | None = None,
) -> tuple[float, float, float, bool]:
    """Resolve normalized amount, filled, remaining, and venue fill provenance.

    Preserves the endpoint distinction between Kraken Futures cancel events
    (where ``quantity`` is documented total order size) and cached order-status
    responses (where ``quantity`` is unspecified and live testing observed
    remaining semantics, requiring explicit size-field or ``expected_amount``
    corroboration whenever both ``filled`` and ``quantity`` are positive).

    Args:
        data: Raw SDK order dictionary.
        context: Endpoint status, ``quantity`` role, and optional expected size.

    Returns:
        Tuple of ``(amount, filled, remaining, filled_reported)``.
    """
    ctx = context or _QuantityResolutionContext()
    proven_filled, filled = _resolve_sdk_order_filled(data)
    fields = _parse_sdk_size_fields(data)
    if ctx.quantity_role == "status":
        return _resolve_status_role_quantities(proven_filled, filled, fields, ctx)
    return _resolve_total_role_quantities(proven_filled, filled, fields, ctx.expected_amount)


_MALFORMED_WALLETS_MSG = "Kraken Futures get_wallets returned a malformed accounts envelope"
_MALFORMED_POSITIONS_MSG = (
    "Kraken Futures get_open_positions returned a malformed openPositions envelope"
)
_MALFORMED_OPEN_ORDERS_MSG = (
    "Kraken Futures get_open_orders returned a malformed openOrders envelope"
)
_NON_FINITE_BALANCE_MSG = "Kraken Futures balance amount is not finite"
_MISSING_POSITION_FIELD_MSG = "Kraken Futures position is missing a required numeric field"
_NON_FINITE_POSITION_MSG = "Kraken Futures position field is not finite"
_UNKNOWN_POSITION_SIDE_MSG = "Kraken Futures position has a missing or unknown side"


class KrakenFuturesExchangeClient(QueuedCandleStream, ExchangeClientBase):
    """Kraken Futures exchange client.

    Bridges the callback-driven FuturesWSClient to asyncio.Queue-based
    async iterators matching Snapper's publisher consumption pattern.
    Supports both market data (public) and order execution (authenticated).

    Attributes:
        sandbox: Whether to use the demo/sandbox environment.
        supports_websocket_executions: True when API credentials are provided.
    """

    _prepared_private_source_token: PreparedKeyToken | None = None
    _private_frame_sink_factory: _PrivateFrameSinkFactory | None = None
    _candle_venue = "Kraken Futures"
    supports_websocket_executions: bool = False
    balance_capability: CapabilityStatus = CapabilityStatus.SUPPORTED
    position_observation_capability: CapabilityStatus = CapabilityStatus.SUPPORTED
    position_capability: CapabilityStatus = CapabilityStatus.SUPPORTED

    def __init__(
        self,
        sandbox: bool = False,
        repository: Repository | None = None,
        api_key: str | None = None,
        api_secret: str | None = None,
    ) -> None:
        """Initialize Kraken Futures exchange client.

        The health tracker enables dark auto-recovery for BOTH ``ticker`` and
        ``trade`` (not the ``ticker``-only default): Futures candles are
        synthesized from the live trade stream, so without ``trade`` in the
        dark-recovery set the candle pipeline would have no slow backstop at
        all when every trade subscription goes dark simultaneously.

        Args:
            sandbox: Use sandbox environment for testing (default: False).
            repository: Database repository for order/execution logging.
            api_key: Kraken Futures API key (required for order operations).
            api_secret: Kraken Futures API secret (required for order operations).
        """
        super().__init__(repository=repository, exchange_name=ExchangeEnum.KRAKEN_FUTURES)
        install_private_execution_wire_capture()
        install_futures_balance_epoch_capture()
        self._native_balance_stream = KrakenFuturesBalanceStream()
        self._health_tracker: SubscriptionHealthTracker = SubscriptionHealthTracker(
            dark_recovery_channels=frozenset({"ticker", "trade"})
        )
        self.sandbox = sandbox
        self._api_key = api_key
        self._api_secret = api_secret
        self._ccxt_client = cast(Any, ccxt.krakenfutures)(
            with_stdlib_ccxt_json({"sandbox": sandbox, "timeout": 30000})
        )
        self._ccxt_client.set_sandbox_mode(sandbox)
        self._market_client: Market | None = None
        self._trade_client: Trade | None = None
        self._user_client: User | None = None
        self._ws_client: FuturesWSClient | None = None
        self._private_ws_client: FuturesWSClient | None = None
        self._tick_queue: asyncio.Queue[TickerUpdate] = asyncio.Queue(maxsize=_TICK_QUEUE_MAX_SIZE)
        self._quote_funding_capture_enabled = False
        self._trade_queue: asyncio.Queue[TradeUpdate] = asyncio.Queue(maxsize=_QUEUE_MAX_SIZE)
        self._candle_queue: asyncio.Queue[CandleUpdate] = asyncio.Queue(
            maxsize=_TICK_QUEUE_MAX_SIZE
        )
        self._candle_builder = TradeCandleBuilder(interval_seconds=60)
        self._candle_aggregator_task: asyncio.Task[None] | None = None
        self._subscription_cache: dict[tuple[str, frozenset[str], str], SubscriptionRequest] = {}
        self._suppressed_public_subscriptions: set[tuple[str, str]] = set()
        self._pending_public_reprobes: set[tuple[Literal["ticker", "trade"], str]] = set()
        self._next_public_subscribe_at: float = 0.0
        self._last_rate_limited_log_at: float = -math.inf
        self._public_subscribe_lock: asyncio.Lock = asyncio.Lock()
        self._ws_connect_lock: asyncio.Lock = asyncio.Lock()
        self._private_ws_connect_lock: asyncio.Lock = asyncio.Lock()
        self._rest_egress_proxy_lock = threading.RLock()
        self._execution_queue: asyncio.Queue[ExecutionUpdate] = asyncio.Queue(
            maxsize=_QUEUE_MAX_SIZE
        )
        if api_key and api_secret:
            self.supports_websocket_executions = True
            self._trade_client = Trade(key=api_key, secret=api_secret, sandbox=sandbox)
            self._user_client = User(key=api_key, secret=api_secret, sandbox=sandbox)

    def execution_api_route(self) -> ExecutionApiRoute | None:
        """Prove actual SDK/CCXT and constructed public/private WebSocket environment agreement.

        Returns:
            The supported actual production or demo route without relying on the sandbox flag.
        """
        return futures_execution_route(
            self._ccxt_client,
            (self._trade_client, self._user_client, self._market_client),
            (self._ws_client, self._private_ws_client),
        )

    def _require_authenticated(self) -> None:
        """Raise RuntimeError if API credentials are missing.

        Raises:
            RuntimeError: If api_key or api_secret were not provided.
        """
        if not self._api_key or not self._api_secret:
            raise RuntimeError(_CREDENTIALS_REQUIRED_MSG)

    async def _dispatch_routed_rest[ResultT](
        self,
        *,
        operation: str,
        kind: KrakenRestOperationKind,
        target: RestProxyTarget,
        sync_call: Callable[[], ResultT],
    ) -> ResultT:
        """Dispatch a blocking Futures REST call through the egress router.

        Args:
            operation: Stable operation name for egress identity.
            kind: Public/private/idempotency classification.
            target: REST client whose proxy state should be scoped.
            sync_call: Blocking SDK call to execute.

        Returns:
            Result returned by ``sync_call``.
        """
        return await self._dispatch_blocking(
            lambda: route_kraken_rest_sync_call(
                exchange=str(self.exchange_name),
                operation=operation,
                kind=kind,
                target=target,
                proxy_lock=self._rest_egress_proxy_lock,
                sync_call=sync_call,
            )
        )

    async def connect(self) -> None:
        """Establish REST connection to Kraken Futures.

        Loads markets via CCXT and creates the Market REST client.
        Reopens the bounded REST pool first (same-instance reconnects)
        and on ANY failure — including cancellation — shuts the pool
        back down AND closes the ccxt REST session, because manual
        ``connect()`` callers (publisher start, symbol updaters,
        snapshot utilities) have no ``__aexit__``/stop path that would
        release either resource after a failed connect. A later
        ``connect()`` on the same instance still works: requests
        recreates a closed session's connection pools lazily.

        Raises:
            RuntimeError: If connection fails.
        """
        self._reopen_rest_pool()
        try:
            await load_market_catalog(
                lambda: load_futures_public_markets(
                    dispatch=self._dispatch_blocking,
                    sync_call=self._load_public_markets_sync,
                    record_call=self._record_rest_call,
                )
            )
            self._market_client = Market(sandbox=self.sandbox)
            logger.info("Kraken Futures REST connection established")
        except BaseException as e:
            self._shutdown_rest_pool()
            with contextlib.suppress(Exception):
                if self._ccxt_client and hasattr(self._ccxt_client, "session"):
                    self._ccxt_client.session.close()
            logger.error(f"Failed to connect to Kraken Futures: {e}")
            raise

    def _load_public_markets_sync(self) -> None:
        """Run public discovery with the existing route, proxy and release guards."""
        route_kraken_rest_sync_call(
            exchange=str(self.exchange_name),
            operation="load_markets",
            kind="public_read",
            target=ccxt_proxy_target(self._ccxt_client),
            proxy_lock=self._rest_egress_proxy_lock,
            sync_call=self._ccxt_client.load_markets,
        )

    def _wake_public_ws_queues(self) -> None:
        """Wake public market-data queue consumers on disconnect or close."""
        for attr in ("_tick_queue", "_trade_queue"):
            queue = getattr(self, attr, None)
            if queue is not None:
                wake_ws_queue(queue)

    def _public_ws_lost(self) -> bool:
        """Return whether the public Futures WebSocket client reports failure."""
        return bool(self._ws_client and getattr(self._ws_client, "exception_occur", False))

    async def disconnect_websocket(self) -> None:
        """Close only the public WebSocket client while keeping REST catchup usable."""
        client = self._ws_client
        if client and await self._bounded_ws_close(client, "WS"):
            if self._ws_client is client:
                self._ws_client = None
        self._wake_public_ws_queues()

    def trade_live_since(self, ws_symbol: str) -> float | None:
        """Return when ``ws_symbol``'s trade subscription entered its current live stretch.

        Args:
            ws_symbol: Kraken Futures wire product identifier (e.g. ``PF_XBTUSD``).

        Returns:
            Wall-clock UNIX time when the trade stream became live, or ``None``.
        """
        return self._health_tracker.live_since("trade", ws_symbol)

    def await_trade_replay(self, ws_symbols: list[str]) -> int:
        """Mark trade streams pending reconnect replay so unconfirmed minutes stay withheld.

        Args:
            ws_symbols: Wire product identifiers whose trade subscriptions must replay.

        Returns:
            Number of tracked trade streams marked awaiting replay.
        """
        return self._health_tracker.await_replay("trade", ws_symbols)

    def reset_trade_candle_epoch(self) -> None:
        """Discard partial trade-built candle state across a feed break."""
        self._candle_builder = TradeCandleBuilder(interval_seconds=60)
        while True:
            try:
                self._candle_queue.get_nowait()
            except asyncio.QueueEmpty:
                break

    async def disconnect(self) -> None:
        """Close all Kraken Futures connections.

        Each close is bounded by ``_WS_CLOSE_TIMEOUT_S`` so a blackholed
        socket cannot hang liveness recovery or shutdown; on timeout or
        close error the client reference is dropped and rebuilt on the next
        connect. Slot clears are compare-and-clear: a concurrent
        ``_ensure_ws_connected`` may have installed a NEWER client while this
        close was in flight, and unconditionally nulling the slot here would
        detach that live client (callback still attached, no owner — the
        orphan pattern from the 2026-06-09 incident).

        The REST pool shutdown sits in a ``finally`` so a cancellation
        mid WS-teardown cannot strand the pool's worker threads, and the
        ccxt REST session is closed explicitly (mirrors the spot client —
        without it the session leaked on every executor fresh-instance
        restart).
        """
        self._native_balance_stream.clear()
        try:
            client = self._ws_client
            if client and await self._bounded_ws_close(client, "WS"):
                if self._ws_client is client:
                    self._ws_client = None
            self._wake_public_ws_queues()
            private_client = self._private_ws_client
            if private_client and await self._bounded_ws_close(private_client, "private WS"):
                if self._private_ws_client is private_client:
                    self._private_ws_client = None
            self._close_ccxt_session()
        finally:
            self._clear_prepared_private_owner()
            self._shutdown_rest_pool()
        logger.info("Kraken Futures connections closed")

    @staticmethod
    async def _bounded_ws_close(client: FuturesWSClient, label: str) -> bool:
        """Close one WS client bounded by ``_WS_CLOSE_TIMEOUT_S``, force on failure.

        On timeout or close error, :func:`force_close_ws_client` finishes the
        teardown so a blackholed socket cannot hang shutdown.

        Args:
            client: The WS client to close.
            label: Human label for the log line (e.g. ``"private WS"``).

        Returns:
            Whether actual owned receive cleanup is resolved. An unresolved
            private owner keeps its slot occupied and refuses a replacement.
        """
        try:
            async with asyncio.timeout(_WS_CLOSE_TIMEOUT_S):
                await client.close()
        except TimeoutError:
            logger.warning(f"Kraken Futures {label} close timed out - forcing cleanup")
            await force_close_ws_client(client)
        except Exception as e:
            logger.warning(f"Error closing Kraken Futures {label}: {e}")
            await force_close_ws_client(client)
        return authenticated_private_close_resolved(client)

    def _close_ccxt_session(self) -> None:
        """Close the ccxt REST session if present (spot-client parity).

        Without this the requests.Session leaked on every executor
        fresh-instance restart.
        """
        try:
            if self._ccxt_client and hasattr(self._ccxt_client, "session"):
                self._ccxt_client.session.close()
                logger.info("Kraken Futures REST client session closed")
        except Exception as e:
            logger.warning(f"Error closing Kraken Futures REST session: {e}")

    async def _on_ws_message(self, message: dict[str, Any]) -> None:
        """Route incoming WS messages to the appropriate queue.

        This is the callback passed to FuturesWSClient. It parses the
        feed type and dispatches to the tick queue, trade queue, and
        trade-backed candle builder.

        Kraken Futures emits two different shapes on the trade channel:

        - ``feed == "trade"``: a SINGLE trade per message. The trade
          fields (uid, side, type, seq, time, qty, price) live directly
          on the top-level message alongside ``product_id``.
        - ``feed == "trade_snapshot"``: an initial-state batch carrying
          ``trades: [...]`` with up to ~100 historical fills wrapped in
          a single envelope keyed by ``product_id``.

        Live ``feed=trade`` messages are normalized through the trade
        parser. ``trade_snapshot`` batches are skipped as replay
        artifacts so boot-time historical fills do not create
        duplicate trade or candle output.

        Args:
            message: Raw WebSocket message dictionary.
        """
        received_at = (
            datetime.now(UTC)
            if self._quote_funding_capture_enabled
            and message.get("feed") in ("ticker", "ticker_lite")
            and self._product_id_from_message(message) in ("PF_XBTUSD", "PF_ETHUSD")
            else None
        )
        await asyncio.sleep(0)
        if await self._handle_ws_event(message):
            return
        feed = message.get("feed", "")
        if feed in ("ticker", "ticker_lite"):
            self._handle_ticker_feed(message, received_at)
        elif feed in ("trade", "trade_snapshot"):
            self._handle_trade_feed(feed, message)

    async def _handle_ws_event(self, message: dict[str, Any]) -> bool:
        """Handle event-shaped Futures WebSocket messages.

        Args:
            message: Raw WebSocket message dictionary.

        Returns:
            True when the message was an event and no feed handling is needed.
        """
        event = message.get("event")
        if event == "subscribed":
            self._handle_subscribed_event(message)
            return True
        if event == "alert":
            await self._handle_alert_event(message)
            return True
        return event is not None

    def _handle_ticker_feed(
        self, message: dict[str, Any], received_at: datetime | None = None
    ) -> None:
        """Parse and enqueue one ticker feed message.

        Args:
            message: Raw ticker or ticker_lite feed message.
            received_at: Receipt time for an enabled quote sample.

        Returns:
            None.
        """
        try:
            product_id = self._product_id_from_message(message)
            payload = self._ticker_parse_payload(message, product_id)
            if received_at is not None:
                tick = parse_kraken_futures_ticker(payload, capture_quote=True)
                tick.quote_received_at = received_at
            else:
                tick = parse_kraken_futures_ticker(payload)
            if product_id:
                self._health_tracker.mark_data_seen("ticker", product_id)
            _enqueue_or_drop_oldest(self._tick_queue, tick, "Tick")
        except (ValueError, KeyError) as exc:
            logger.debug(f"Skipping unparseable ticker WS message: {exc}")

    def enable_quote_funding_capture(self) -> None:
        """Record quote metadata for the selected perpetuals on the existing ticker stream."""
        self._quote_funding_capture_enabled = True

    @staticmethod
    def _product_id_from_message(message: dict[str, Any]) -> str:
        """Return the product id or symbol from a Futures message.

        Args:
            message: Raw WebSocket message.

        Returns:
            Product id string, or an empty string when missing.
        """
        product_id = message.get("product_id")
        if isinstance(product_id, str):
            return product_id
        raw_symbol = message.get("symbol")
        return raw_symbol if isinstance(raw_symbol, str) else ""

    @staticmethod
    def _ticker_parse_payload(message: dict[str, Any], product_id: str) -> dict[str, Any]:
        """Return ticker payload with the parser's expected symbol field.

        Args:
            message: Raw ticker or ticker_lite feed message.
            product_id: Product id already resolved from the message.

        Returns:
            Parser payload containing ``symbol``.
        """
        if "symbol" in message:
            return message
        return {**message, "symbol": product_id}

    def _handle_trade_feed(self, feed: object, message: dict[str, Any]) -> None:
        """Parse live trade frames and skip snapshot replay batches.

        Args:
            feed: Raw feed discriminator.
            message: Raw trade or trade_snapshot feed message.

        Returns:
            None.
        """
        if feed == "trade_snapshot":
            logger.debug("Skipping Futures trade_snapshot batch because it is a replay artifact")
            return
        product_id = message.get("product_id", "")
        self._enqueue_trade_message(message, product_id)

    def _enqueue_trade_message(self, message: dict[str, Any], product_id: object) -> None:
        """Parse, enqueue, and fold one live trade message into candle state.

        Args:
            message: Raw trade feed message.
            product_id: Product id value to inject into the parser payload.

        Returns:
            None.
        """
        try:
            trade = parse_kraken_futures_trade({**message, "product_id": product_id})
        except (ValueError, KeyError) as exc:
            logger.debug(f"Skipping unparseable trade WS message: {exc}")
            return
        if isinstance(product_id, str) and product_id:
            self._health_tracker.mark_data_seen("trade", product_id)
        _enqueue_or_drop_oldest(self._trade_queue, trade, "Trade")
        self._candle_builder.update(trade)

    def _handle_subscribed_event(self, message: dict[str, Any]) -> None:
        """Track a Kraken Futures subscribed event.

        Args:
            message: Raw event frame.
        """
        raw_feed = message.get("feed")
        if not isinstance(raw_feed, str):
            logger.debug("Received Futures subscribed event without feed: {}", message)
            return
        feed = _tracker_feed_key(raw_feed)
        raw_product_ids = message.get("product_ids", [])
        if not isinstance(raw_product_ids, list):
            logger.debug("Received Futures subscribed event without product_ids list: {}", message)
            return
        for product_id in raw_product_ids:
            if isinstance(product_id, str):
                self._health_tracker.mark_confirmed(feed, product_id)

    async def _handle_alert_event(self, message: dict[str, Any]) -> None:
        """Track an attributable Kraken Futures alert event as failed.

        Args:
            message: Raw event frame.
        """
        if message.get("message") == "rate_limited":
            should_log: bool = False
            async with self._public_subscribe_lock:
                now = time.monotonic()
                cooldown_until = now + _RATE_LIMITED_COOLDOWN_S
                self._next_public_subscribe_at = max(self._next_public_subscribe_at, cooldown_until)
                if now - self._last_rate_limited_log_at >= _RATE_LIMITED_COOLDOWN_S:
                    self._last_rate_limited_log_at = now
                    should_log = True
            if should_log:
                logger.warning(
                    "Kraken Futures rate_limited: pausing public subscribes for {}s",
                    _RATE_LIMITED_COOLDOWN_S,
                )
            return
        if message.get("message") == _ALREADY_SUBSCRIBED_FUTURES_ALERT:
            logger.debug("Kraken Futures subscribe race (already subscribed): {}", message)
            return
        message_text = message.get("message")
        error = message_text if isinstance(message_text, str) else "subscription alert"
        raw_feed = message.get("feed")
        product_id = message.get("product_id")
        if isinstance(raw_feed, str) and isinstance(product_id, str):
            feed = _tracker_feed_key(raw_feed)
            self._health_tracker.mark_failed(feed, product_id, error)
            logger.warning(
                "Kraken Futures subscription alert feed={} product={} error={}",
                feed,
                product_id,
                error,
            )
            return
        logger.warning("Kraken Futures unattributed subscription alert: {}", message)

    async def _on_execution_message(self, message: Mapping[str, Any]) -> None:
        """Persist private evidence before parsing, suppression or fill publication.

        Snapshot fills retain independent receipt records while remaining outside
        the old incremental queue. Account logs retain evidence without pretending
        their position and balance legs are interchangeable cash movements.

        Args:
            message: Raw WebSocket message dictionary.
        """
        await asyncio.sleep(0)
        if is_execution_control_message(message):
            return
        feed = message.get("feed", "")
        if feed in ("balances", "balances_snapshot"):
            await self._capture_native_balance_frame(message)
            return
        if feed in ("fills", "fills_snapshot") and "fills" in message:
            captured = [
                record async for record in self._observed_private_records(message, feed, "fills")
            ]
            for raw, observation, public_id in captured:
                if feed == "fills":
                    await self._queue_observed_private_fill(raw, observation, public_id)
            return
        if feed in ("account_log", "account_log_snapshot"):
            field = "new_entry" if feed == "account_log" else "logs"
            async for _ in self._observed_private_records(message, feed, field):
                pass
            return
        if feed == "heartbeat":
            return
        context = ExecutionObservationContext(
            kind="unknown", channel="kraken_futures.ws.unknown", observed_at=datetime.now(UTC)
        )
        await self._capture_private_execution_observation(
            build_private_execution_observation(message, context)
        )

    async def _capture_native_balance_frame(self, message: Mapping[str, Any]) -> None:
        """Retain a whole native frame before interpreting its physically owned source profile."""
        feed: Literal["balances", "balances_snapshot"] = (
            "balances_snapshot" if message.get("feed") == "balances_snapshot" else "balances"
        )
        epoch = private_futures_message_epoch(message)
        selection = self.execution_client_selection()
        account = message.get("account")
        context = ExecutionObservationContext(
            kind="account_cash",
            channel=(
                futures_balance_channel(feed, epoch)
                if epoch is not None
                else f"kraken_futures.ws.{feed}.unbound.v1"
            ),
            observed_at=datetime.now(UTC),
            venue_account_id=account if isinstance(account, str) and account.strip() else None,
        )
        observation = build_private_execution_observation(message, context)
        public_id = await self._capture_private_execution_observation(observation)
        if epoch is None or selection is None or public_id is None:
            self._native_balance_stream.clear()
            return
        if (
            selection != self.execution_client_selection()
            or epoch != active_futures_connection_epoch(self._private_ws_client)
        ):
            self._current_native_balance_profiles()
            return
        try:
            self._native_balance_stream.observe(
                CapturedNativeBalanceFrame(observation, public_id, selection, epoch)
            )
        except ValueError as error:
            logger.debug(
                "Retained unproven Futures native balance source: {}", type(error).__name__
            )

    def _current_native_balance_profiles(self) -> tuple[NativeBalanceProfileObservation, ...]:
        """Expose only this selected client's currently open physical source epoch."""
        profiles = self._native_balance_stream.profiles()
        if not profiles:
            return ()
        proof = profiles[0].source_proof
        if (
            proof.client_selection != self.execution_client_selection()
            or proof.connection_epoch_public_id
            != active_futures_connection_epoch(self._private_ws_client)
        ):
            self._native_balance_stream.clear()
            return ()
        return profiles

    async def _observed_private_records(
        self, message: Mapping[str, Any], feed: str, field_name: str
    ) -> AsyncIterator[tuple[object, PrivateExecutionObservation, str | None]]:
        """Commit a separate receipt and selector for every private financial record."""
        capture = self._bind_private_frame_observation_capture(message)
        raw_records = message.get(field_name)
        if field_name == "new_entry" and field_name in message:
            raw_records = [raw_records]
        account = message.get("account")
        venue_account = account if isinstance(account, str) and account.strip() else None
        observed_at = datetime.now(UTC)
        if not isinstance(raw_records, list) or not raw_records:
            context = ExecutionObservationContext(
                kind="unknown",
                channel=f"kraken_futures.ws.{feed}",
                observed_at=observed_at,
                target_json_pointer=f"/{field_name}" if field_name in message else None,
                venue_account_id=venue_account,
            )
            await capture(build_private_execution_observation(message, context))
            return
        for index, raw in enumerate(raw_records):
            identity = (
                raw.get("fill_id" if field_name == "fills" else "booking_uid")
                if isinstance(raw, dict)
                else None
            )
            context = ExecutionObservationContext(
                kind="execution" if field_name == "fills" else "unknown",
                channel=f"kraken_futures.ws.{feed}",
                observed_at=observed_at,
                target_json_pointer=(
                    f"/{field_name}" if field_name == "new_entry" else f"/{field_name}/{index}"
                ),
                source_identity=(
                    identity if isinstance(identity, str) and identity.strip() else None
                ),
                venue_account_id=venue_account,
            )
            observation = build_private_execution_observation(message, context)
            public_id = await capture(observation)
            yield raw, observation, public_id

    async def _queue_observed_private_fill(
        self, raw: object, observation: PrivateExecutionObservation, public_id: str | None
    ) -> None:
        """Queue a parsed fill only after its raw receipt committed, without dropping older fills."""
        if not isinstance(raw, dict):
            return
        try:
            update = parse_kraken_futures_fill(raw, kraken_futures_ws_to_native)
        except (ValueError, KeyError) as exc:
            logger.debug(f"Retained an unparseable Futures fill observation: {type(exc).__name__}")
            return
        update.source_observation = observation
        update.observation_public_id = public_id
        await self._execution_queue.put(update)

    async def _ensure_ws_connected(self) -> None:
        """Connect the FuturesWSClient if not already connected.

        Serialized on ``_ws_connect_lock``: the recovery loop and supervised
        consumer restarts call this concurrently, and unserialized callers
        previously built DUPLICATE clients (two live connections observed in
        the 2026-06-09 blackout fault test) while their unconditional teardown
        writes clobbered each other's ``_ws_client`` slot. Under the lock,
        concurrent callers coalesce onto a single client; the slot re-check
        runs inside the lock. Teardown is compare-and-clear so a failed
        caller can never null out a different caller's client.

        On a build/replay failure or cancellation the partial public client
        is torn down (bounded by ``_WS_CLOSE_TIMEOUT_S``) before the error
        propagates, so a cancelled or failed recovery cannot leak the SDK
        client, its background run task, or its aiohttp session.
        """
        async with self._ws_connect_lock:
            if self._ws_client is not None:
                return
            client = FuturesWSClient(callback=self._on_ws_message, sandbox=self.sandbox)
            self._ws_client = client
            try:
                await start_kraken_ws(
                    client.start, exchange=self.exchange_name, timeout_s=_WS_CONNECT_TIMEOUT_S
                )
                attach_connector_wake_hooks(client, self._wake_public_ws_queues)
                logger.info("Kraken Futures WebSocket connected")
                if self._subscription_cache:
                    await self._replay_subscriptions()
                if self._pending_public_reprobes:
                    await self._reprobe_pending_public_subscriptions()
                if self._ws_client is not client:
                    raise RuntimeError(_CONNECT_OWNERSHIP_LOST_MSG)
            except BaseException:
                try:
                    async with asyncio.timeout(_WS_CLOSE_TIMEOUT_S):
                        await client.close()
                except Exception as exc:
                    logger.warning(f"Error closing partial Kraken Futures WS: {exc!r}")
                    await force_close_ws_client(client)
                if self._ws_client is client:
                    self._ws_client = None
                raise

    async def _replay_subscriptions(self) -> None:
        """Replay cached public subscriptions after reconnect.

        Captures the client at entry and aborts (raises) if the
        ``_ws_client`` slot is swapped mid-replay, so a replay aimed at a
        client that a concurrent path already replaced cannot keep marching
        through hundreds of sends against the wrong connection.

        Raises:
            RuntimeError: If no client is connected at entry, or the slot
                stops pointing at the entry client between sends.
        """
        client = self._ws_client
        if client is None:
            raise RuntimeError(_PUBLIC_WS_NOT_CONNECTED_MSG)
        requests = list(self._subscription_cache.values())
        for req in requests:
            for product in req.symbols:
                if self._ws_client is not client:
                    raise RuntimeError(_REPLAY_CLIENT_REPLACED_MSG)
                await self._send_public_subscribe(
                    feed=req.channel, product=product, preserve_retry_count=True
                )

    async def _retry_subscribe(self, channel: str, symbol: str) -> None:
        """Retry a single Futures subscription through the shared limiter.

        Args:
            channel: Tracker channel key to retry.
            symbol: Kraken Futures product id to retry.

        Returns:
            None.

        Raises:
            RuntimeError: If the WebSocket client is not connected.
            ValueError: If the channel key is unsupported.
        """
        if self._ws_client is None:
            raise RuntimeError(_PUBLIC_WS_NOT_CONNECTED_MSG)
        if channel not in {"ticker", "trade"}:
            raise ValueError(f"Unsupported subscription health channel: {channel}")
        await self._send_public_subscribe(feed=channel, product=symbol, preserve_retry_count=True)

    def is_public_subscription_cached(
        self,
        channel: Literal["ticker", "trade"],
        product: str,
    ) -> bool:
        """Return whether a public subscription remains in the replay cache.

        Args:
            channel: Public feed channel.
            product: Kraken Futures product id.

        Returns:
            True when a cached subscription contains the product.
        """
        return any(
            req.channel == channel and product in req.symbols
            for req in self._subscription_cache.values()
        )

    def suppress_public_subscription(
        self,
        channel: Literal["ticker", "trade"],
        product: str,
        reason: str,
    ) -> None:
        """Remove a public product from replay cache and terminalize tracking.

        Args:
            channel: Public feed channel.
            product: Kraken Futures product id.
            reason: Terminal failure reason to surface in the tracker.

        Returns:
            None.
        """
        self._remove_public_subscription_from_cache(channel, product)
        self._pending_public_reprobes.discard((channel, product))
        self._suppressed_public_subscriptions.add((channel, product))
        self._health_tracker.mark_failed(channel, product, reason)

    def _remove_public_subscription_from_cache(
        self,
        channel: Literal["ticker", "trade"],
        product: str,
    ) -> None:
        """Remove one public product from a replay-cache snapshot."""
        matching_requests = [
            (key, req)
            for key, req in self._subscription_cache.items()
            if req.channel == channel and product in req.symbols
        ]
        for key, req in matching_requests:
            del self._subscription_cache[key]
            remaining = tuple(symbol for symbol in req.symbols if symbol != product)
            if remaining:
                updated = SubscriptionRequest(
                    channel=channel,
                    symbols=remaining,
                    parameters_json=req.parameters_json,
                )
                self._subscription_cache[updated.key()] = updated

    async def reprobe_public_subscription(
        self,
        channel: Literal["ticker", "trade"],
        product: str,
    ) -> bool:
        """Re-send one public subscription when a channel gate reopens.

        Args:
            channel: Public feed channel.
            product: Kraken Futures product id.

        Returns:
            True when a subscribe was sent, False when already cached or
            there is no active public WebSocket to send on.
        """
        key = (channel, product)
        if self._ws_client is None:
            if key in self._suppressed_public_subscriptions:
                self._pending_public_reprobes.add(key)
            return False
        if self.is_public_subscription_cached(channel, product) and (
            key not in self._suppressed_public_subscriptions
        ):
            self._pending_public_reprobes.discard(key)
            return False
        self._remove_public_subscription_from_cache(channel, product)
        try:
            await self._send_public_subscribe(
                feed=channel,
                product=product,
                allow_suppressed=True,
            )
        except Exception:
            if key in self._suppressed_public_subscriptions:
                self._pending_public_reprobes.add(key)
            raise
        self._suppressed_public_subscriptions.discard(key)
        self._pending_public_reprobes.discard(key)
        return True

    async def _reprobe_pending_public_subscriptions(self) -> None:
        """Retry pending public re-probes after a successful reconnect."""
        pending = sorted(self._pending_public_reprobes)
        for channel, product in pending:
            if not self._is_public_reprobe_allowed(channel, product):
                self._pending_public_reprobes.discard((channel, product))
                continue
            await self.reprobe_public_subscription(channel, product)

    @staticmethod
    def _is_public_reprobe_allowed(channel: Literal["ticker", "trade"], product: str) -> bool:
        """Return whether a pending public re-probe still passes the current gate."""
        if channel != "trade":
            return True
        try:
            native_symbol = kraken_futures_ws_to_native(product)
        except ValueError:
            return False
        return is_market_data_channel_available(
            native_symbol,
            ExchangeEnum.KRAKEN_FUTURES,
            "trade",
        )

    def set_private_frame_observation_sink(self, factory: _PrivateFrameSinkFactory) -> None:
        """Attach one actual frame-binding factory before any private source socket can start.

        Args:
            factory: Synchronous original ticket/wire binder returning a frozen child writer.

        Raises:
            RuntimeError: If a private SDK is already constructed or a different writer is installed.
        """
        if self._private_ws_client is not None:
            raise RuntimeError("Private frame capture must be installed before socket startup")
        if (
            self._private_frame_sink_factory is not None
            and self._private_frame_sink_factory != factory
        ):
            raise RuntimeError("Private frame capture already belongs to another writer")
        self._private_frame_sink_factory = factory

    def _bind_private_frame_observation_capture(
        self, message: Mapping[str, object]
    ) -> _PrivateObservationCapture:
        """Freeze exactly one original receive ticket, wire and child writer before the first await."""
        factory = self._private_frame_sink_factory
        if factory is None:
            return self._capture_private_execution_observation
        return factory(
            authenticated_private_frame_ticket(message), private_message_wire_bytes(message)
        )

    def bind_prepared_private_owner(self, token: PreparedKeyToken) -> None:
        """Transfer one actual same-operation key owner before any private socket is started.

        Args:
            token: Actual issued committed key/account-read capability; no public context can replace it.

        Raises:
            RuntimeError: If an active private client or missing original selected User makes binding unsafe.
        """
        user = self._user_client
        selected = self.execution_client_selection()
        if self._private_ws_client is not None or user is None or selected is None:
            raise RuntimeError("Prepared private ownership requires the original fresh client")
        token.assert_prepared_key(user, selected, self._api_key, datetime.now(UTC))
        if self._prepared_private_source_token is not token:
            self._clear_prepared_private_owner()
            self._prepared_private_source_token = token

    def _clear_prepared_private_owner(self) -> None:
        """Close only this instance's pending/active token after socket teardown, preserving old tickets."""
        token = self._prepared_private_source_token
        self._prepared_private_source_token = None
        if token is not None:
            token.close()

    def _current_private_runtime_selection(self) -> PrivateRuntimeSelection:
        """Rebind the actual current User/private SDK/public selection at every physical auth boundary."""
        user = self._user_client
        private = self._private_ws_client
        selected = self.execution_client_selection()
        if user is None or private is None or selected is None:
            raise RuntimeError("Actual private source runtime is unavailable")
        return PrivateRuntimeSelection(user, private, selected)

    def _bind_prepared_private_client(self, client: FuturesWSClient) -> None:
        """Install actual key/socket/ACK ownership only for explicitly prepared fresh private clients."""
        token = self._prepared_private_source_token
        if token is not None:
            bind_authenticated_private_client(
                client, token, self._current_private_runtime_selection
            )
            self._prepared_private_source_token = None

    async def _ensure_private_ws_connected(self) -> None:
        """Connect the authenticated FuturesWSClient if not already connected.

        Serialized on ``_private_ws_connect_lock`` with compare-and-clear
        teardown and a post-start ownership check, mirroring the public
        ``_ensure_ws_connected`` hardening: an unserialized private connect
        raced by ``disconnect()`` could otherwise clobber a newer private
        client or leak a started-but-unowned one (callback attached, no
        owner).

        A slot holding a client whose ``exception_occur`` flag is terminal
        is closed (bounded, compare-and-clear) and rebuilt instead of being
        returned as connected: the SDK never recovers such a client, and the
        residual window where no generator finalizer ran would otherwise
        hand every later caller a dead client.

        Raises:
            RuntimeError: If API credentials are missing, or the private
                slot was replaced while the connect was in flight.
        """
        self._require_authenticated()
        async with self._private_ws_connect_lock:
            poisoned = self._private_ws_client
            if poisoned is not None and getattr(poisoned, "exception_occur", False):
                logger.warning("Kraken Futures private WS slot holds a dead client - rebuilding")
                try:
                    async with asyncio.timeout(_WS_CLOSE_TIMEOUT_S):
                        await poisoned.close()
                except Exception as exc:
                    logger.warning(f"Error closing poisoned Kraken Futures private WS: {exc!r}")
                    await force_close_ws_client(poisoned)
                if not authenticated_private_close_resolved(poisoned):
                    raise RuntimeError("Private source ownership close remains unresolved")
                if self._private_ws_client is poisoned:
                    self._private_ws_client = None
            if self._private_ws_client is not None:
                return
            self._native_balance_stream.clear()
            client = FuturesWSClient(
                key=self._api_key or "",
                secret=self._api_secret or "",
                callback=self._on_execution_message,
                sandbox=self.sandbox,
            )
            self._private_ws_client = client
            try:
                bind_owned_futures_private_callback(client, self._on_execution_message)
                self._bind_prepared_private_client(client)
                async with asyncio.timeout(_WS_CONNECT_TIMEOUT_S):
                    await client.start()
                logger.info("Kraken Futures private WebSocket connected")
                if self._private_ws_client is not client:
                    raise RuntimeError(_CONNECT_OWNERSHIP_LOST_MSG)
            except BaseException:
                try:
                    async with asyncio.timeout(_WS_CLOSE_TIMEOUT_S):
                        await client.close()
                except Exception as exc:
                    logger.warning(f"Error closing partial Kraken Futures private WS: {exc!r}")
                    await force_close_ws_client(client)
                if self._private_ws_client is client and authenticated_private_close_resolved(
                    client
                ):
                    self._private_ws_client = None
                raise

    async def get_ticker(self, symbol: str) -> TickerSnapshot:
        """Fetch current ticker via CCXT.

        Args:
            symbol: CCXT-format symbol (e.g., ``BTC/USD:USD``).

        Returns:
            TickerSnapshot with current price data.
        """
        self._record_rest_call()
        data = await self._dispatch_routed_rest(
            operation="fetch_ticker",
            kind="public_read",
            target=ccxt_proxy_target(self._ccxt_client),
            sync_call=lambda: self._ccxt_client.fetch_ticker(symbol),
        )
        return TickerSnapshot(
            symbol=symbol,
            bid=float(data.get("bid") or 0),
            ask=float(data.get("ask") or 0),
            last=float(data.get("last") or 0),
            timestamp=float(data.get("timestamp") or 0) / 1000,
        )

    async def get_closed_1m_candles(
        self, symbol: str, start: datetime, end: datetime
    ) -> list[FuturesClosedCandle]:
        """Acquire closed 1m Kraken Futures Charts candles in one routed REST call.

        Args:
            symbol: Canonical native Kraken Futures symbol (e.g. ``BTC-USD-PERP``).
            start: Inclusive whole-minute UTC lower bound.
            end: Exclusive whole-minute UTC closed horizon.

        Returns:
            Validated strictly ascending closed 1m candles inside ``[start, end)``.

        Raises:
            ValueError: When the symbol, window, or venue response fails validation.
            Exception: Propagates routed REST failures unchanged.
        """
        product = native_to_kraken_futures_ws(symbol)
        request = ClosedCandleRequest(symbol, product, start, end, datetime.now(UTC))
        parameters: dict[str, str | int] = {
            "symbol": product,
            "price_type": "trade",
            "interval": "1m",
            "from": int(start.timestamp()),
            "to": int(end.timestamp()) - 1,
        }
        self._record_rest_call()
        payload = await self._dispatch_routed_rest(
            operation="closed_ohlc_catchup",
            kind="public_read",
            target=ccxt_proxy_target(self._ccxt_client),
            sync_call=lambda: self._ccxt_client.chartsGetPriceTypeSymbolInterval(parameters),
        )
        return parse_kraken_futures_closed_candles(payload, request)

    async def get_ohlcv(
        self,
        symbol: str,
        timeframe: str = "1m",
        since: int | None = None,
        limit: int | None = None,
    ) -> list[OhlcvSnapshot]:
        """Fetch OHLCV candles via CCXT.

        Args:
            symbol: CCXT-format symbol.
            timeframe: Candle interval (e.g., ``1m``, ``1h``).
            since: Start timestamp in milliseconds.
            limit: Maximum number of candles.

        Returns:
            List of OhlcvSnapshot objects.
        """
        self._record_rest_call()
        raw = await self._dispatch_routed_rest(
            operation="fetch_ohlcv",
            kind="public_read",
            target=ccxt_proxy_target(self._ccxt_client),
            sync_call=lambda: self._ccxt_client.fetch_ohlcv(symbol, timeframe, since, limit),
        )
        return [
            OhlcvSnapshot(
                timestamp=candle[0] / 1000,
                open=float(candle[1]),
                high=float(candle[2]),
                low=float(candle[3]),
                close=float(candle[4]),
                volume=float(candle[5]),
            )
            for candle in raw
        ]

    async def create_order(self, request: ExchangeOrderRequest) -> ExchangeOrderSnapshot:
        """Submit a new order on Kraken Futures.

        Both stop types map to the venue's ``stp`` orderType: the
        send-order endpoint takes ``stopPrice`` (trigger) and
        ``limitPrice`` independently — with a limit price the triggered
        order is a limit order (stop-loss-limit), without it the stop
        executes at market (#156). Take-profit orders also require a
        trigger and retain the independently optional limit leg. Native
        trailing stops are unavailable until the request models their
        required deviation value and unit explicitly.

        ``cliOrdId`` is set UNCONDITIONALLY. The request contract
        guarantees a non-empty correlation id, and omitting it left the
        venue holding the order under no client id, which makes a
        client-id lookup answer "not found" — contractually ABSENCE, and
        therefore a fabricated REJECTED for an order that may be live
        and filling.

        An order that isn't reduce-only also carries ``processBefore``.
        Kraken refuses it after that time, so an answer that got lost
        can't turn into a position minutes later. A reduce-only order has
        no such limit: a wrong clock must never keep a position open, and
        a late one can only make the position smaller.

        Args:
            request: Order parameters.

        Returns:
            ExchangeOrderSnapshot with the created order state.

        Raises:
            RuntimeError: If API credentials are missing.
            ValueError: If the order type or symbol is unsupported, a
                stop or take-profit request carries no ``stop_price``, or a
                stop-loss-limit request carries no ``price``
                (raised before any network send — safe to reject).
            AmbiguousOrderSubmitError: If the HTTP transport failed in a
                way where the request may have reached the venue
                (timeout, reset, gateway error) — the order MAY exist
                with this cliOrdId; the executor must verify, not
                reject. The whole ``RequestException`` umbrella is
                wrapped DELIBERATELY, connection-setup
                failures included: ``requests`` does not reliably
                distinguish sent-vs-not-sent (a ConnectionError can
                fire mid-body), and a false-ambiguous merely parks the
                order with an alert while a false-definitive can
                double a position.
            Exception: If order creation fails before dispatch. Once SDK dispatch
                begins, unclassified HTTP/decoder failures are ambiguous because
                the SDK can raise plain Exception or ValueError after physical send.
                Their original provider bytes are not included in the public error.
        """
        self._require_authenticated()
        kraken_symbol = native_to_kraken_futures_ws(request.symbol)
        supported_order_types: dict[ExchangeOrderTypeEnum, str] = {
            ExchangeOrderTypeEnum.LIMIT: "lmt",
            ExchangeOrderTypeEnum.MARKET: "mkt",
            ExchangeOrderTypeEnum.STOP_LOSS: "stp",
            ExchangeOrderTypeEnum.STOP_LOSS_LIMIT: "stp",
            ExchangeOrderTypeEnum.TAKE_PROFIT: "take_profit",
        }
        if request.type not in supported_order_types:
            raise ValueError(
                f"Unsupported order type for Kraken Futures: {request.type.value}. "
                f"Supported: {', '.join(t.value for t in supported_order_types)}"
            )
        if request.type in _TRIGGER_ORDER_TYPES and request.stop_price is None:
            raise ValueError(f"{request.type.value} order requires stop_price")
        if request.type is ExchangeOrderTypeEnum.STOP_LOSS_LIMIT and request.price is None:
            raise ValueError("stop-loss-limit order requires price (the limit leg)")
        kraken_order_type = supported_order_types[request.type]
        if request.post_only and kraken_order_type == "lmt":
            kraken_order_type = "post"
        kwargs: dict[str, Any] = {
            "orderType": kraken_order_type,
            "size": request.amount,
            "symbol": kraken_symbol,
            "side": request.side.value,
        }
        if request.price is not None:
            kwargs["limitPrice"] = request.price
        kwargs["cliOrdId"] = request.client_order_id
        if request.stop_price is not None:
            kwargs["stopPrice"] = request.stop_price
        if request.reduce_only:
            kwargs["reduceOnly"] = True
        else:
            deadline = datetime.now(UTC) + ORDER_DEADLINE
            kwargs["processBefore"] = f"{deadline:%Y-%m-%dT%H:%M:%S.%fZ}"
        self._record_rest_call()
        result = await self._dispatch_futures_create(request, kwargs)
        order_id, status_str = _require_futures_submit_identity(result, request)
        order = ExchangeOrderSnapshot(
            id=order_id,
            client_order_id=request.client_order_id,
            symbol=request.symbol,
            side=request.side,
            type=request.type,
            amount=request.amount,
            price=request.price,
            status=_map_kraken_status(status_str),
            filled=0.0,
            remaining=request.amount,
            timestamp=datetime.now(UTC).timestamp(),
            filled_reported=False,
        )
        db_result = await self._log_order_to_db(request, order)
        if db_result is not None:
            order.db_order_id = db_result[0]
            order.db_order_public_id = db_result[1]
        return order

    async def _dispatch_futures_create(
        self, request: ExchangeOrderRequest, kwargs: dict[str, Any]
    ) -> object:
        """Preserve uncertainty after entering SDK dispatch, including plain decoder/HTTP failures.

        Args:
            request: Original request identity used for conservative unresolved-outcome reporting.
            kwargs: Existing SDK boundary parameters frozen before the routed dispatch wait.

        Returns:
            Actual SDK-decoded response, still requiring explicit usable placement evidence.
        """
        try:
            trade_client = cast(Trade, self._trade_client)
            return await self._dispatch_routed_rest(
                operation="create_order",
                kind="private_mutation",
                target=futures_sdk_proxy_target(trade_client),
                sync_call=lambda: trade_client.create_order(**kwargs),
            )
        except CircuitBreakerOpenError:
            raise
        except (requests.exceptions.RequestException, RestPoolDispatchError) as e:
            raise AmbiguousOrderSubmitError(
                client_order_id=request.client_order_id,
                instrument=request.symbol,
                message=f"Kraken Futures create_order transport failure (order may exist): {e}",
            ) from e
        except Exception:
            raise AmbiguousOrderSubmitError(
                client_order_id=request.client_order_id,
                instrument=request.symbol,
                message="Kraken Futures SDK could not establish the CREATE outcome (order may exist)",
            ) from None

    async def _read_back_cancelled_order(
        self,
        order_id: str,
        symbol: str | None,
        expected_amount: float | None,
    ) -> ExchangeOrderSnapshot:
        """Read back an order after cancel, forwarding ``expected_amount`` only when set."""
        if expected_amount is not None:
            return await self.get_order(order_id, symbol, expected_amount=expected_amount)
        return await self.get_order(order_id, symbol)

    async def _read_back_ambiguous_cancel(
        self,
        order_id: str,
        symbol: str | None,
        expected_amount: float | None,
        *,
        reason: str,
    ) -> ExchangeOrderSnapshot:
        """Read back an order when a cancel reply cannot be trusted inline."""
        logger.warning(
            "cancel_order: cancel reply for {} ({}); reading back venue status",
            order_id,
            reason,
        )
        try:
            return await self._read_back_cancelled_order(order_id, symbol, expected_amount)
        except Exception as exc:
            raise AmbiguousOrderCancelError(
                f"Cancellation reply for {order_id} ({reason}) and read-back failed"
            ) from exc

    async def cancel_order(
        self,
        order_id: str,
        symbol: str | None = None,
        *,
        expected_amount: float | None = None,
    ) -> ExchangeOrderSnapshot:
        """Cancel an existing order on Kraken Futures.

        Args:
            order_id: Exchange order ID to cancel.
            symbol: Native symbol (optional, used for response).
            expected_amount: Optional caller-known original order size for
                corroborating cancel or read-back quantities.

        Returns:
            ExchangeOrderSnapshot with venue-reported cancellation or read-back state.

        Raises:
            RuntimeError: If API credentials are missing.
            AmbiguousOrderCancelError: If the cancel outcome cannot be established
                inline and read-back fails.
            Exception: If cancel dispatch itself fails.
        """
        self._require_authenticated()
        self._record_rest_call()
        trade_client = cast(Trade, self._trade_client)
        result = await self._dispatch_routed_rest(
            operation="cancel_order",
            kind="private_mutation",
            target=futures_sdk_proxy_target(trade_client),
            sync_call=lambda: trade_client.cancel_order(order_id=order_id),
        )
        cancel_status, status_str, envelope_reason = _validate_cancel_envelope(result)
        if envelope_reason is not None:
            return await self._read_back_ambiguous_cancel(
                order_id,
                symbol,
                expected_amount,
                reason=envelope_reason,
            )
        order_data: dict[str, Any] | None = None
        if cancel_status is not None:
            order_data, read_back_reason = _extract_cancel_inline_order(
                cancel_status, status_str, order_id, symbol
            )
            if read_back_reason is not None:
                return await self._read_back_ambiguous_cancel(
                    order_id,
                    symbol,
                    expected_amount,
                    reason=read_back_reason,
                )
        if status_str is None:
            return await self._read_back_ambiguous_cancel(
                order_id,
                symbol,
                expected_amount,
                reason="cancel reply carried no status",
            )
        if order_data:
            return self._convert_sdk_order(
                {**order_data, "status": status_str},
                quantity_role="total",
                expected_amount=expected_amount,
            )
        mapped_status = _map_kraken_status(status_str)
        if status_str == "notFound" or mapped_status in (
            ExchangeOrderStatusEnum.CANCELED,
            ExchangeOrderStatusEnum.CLOSED,
        ):
            try:
                return await self._read_back_cancelled_order(order_id, symbol, expected_amount)
            except Exception as exc:
                if status_str != "notFound":
                    raise AmbiguousOrderCancelError(
                        f"Cancellation for {order_id} lacks fill evidence and read-back failed"
                    ) from exc
                logger.warning("cancel_order: notFound and get_order failed for {}", order_id)
        return ExchangeOrderSnapshot(
            id=order_id,
            client_order_id=None,
            symbol=symbol or "",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=0.0,
            price=None,
            status=_map_kraken_status(status_str),
            filled=0.0,
            remaining=0.0,
            timestamp=datetime.now(UTC).timestamp(),
            filled_reported=False,
        )

    async def get_order(
        self,
        order_id: str,
        symbol: str | None = None,
        *,
        expected_amount: float | None = None,
        expected_client_order_id: str | None = None,
    ) -> ExchangeOrderSnapshot:
        """Fetch order details from Kraken Futures.

        Kraken lists an order only until five seconds after its end. Later its
        fills say how it ended, if the caller knows the size of the order.

        Args:
            order_id: Exchange order ID.
            symbol: Native symbol used to validate echoed symbol identity.
            expected_amount: Optional caller-known original order size used to
                disambiguate ``get_orders_status`` ``quantity`` semantics.
            expected_client_order_id: Optional caller-known client order ID used
                to reject contradictory outer, nested, or absence-marker identity.

        Returns:
            ExchangeOrderSnapshot with current order state.

        Raises:
            RuntimeError: If API credentials are missing or the reply is malformed.
            Exception: If order fetch fails.
        """
        self._require_authenticated()
        self._record_rest_call()
        trade_client = cast(Trade, self._trade_client)
        result = await self._dispatch_routed_rest(
            operation="get_orders_status",
            kind="private_idempotent_read",
            target=futures_sdk_proxy_target(trade_client),
            sync_call=lambda: trade_client.get_orders_status(orderIds=[order_id]),
        )
        entry = _extract_order_status_entry(
            result,
            order_id,
            symbol,
            expected_client_order_id=expected_client_order_id,
        )
        if entry is not None:
            return self._convert_status_entry(entry, expected_amount=expected_amount)
        ended = (
            None
            if expected_amount is None
            else self._ended_order(await self._read_recent_fills(), order_id, expected_amount)
        )
        if ended is None:
            raise OrderNotFoundError(f"Order {order_id} not found")
        return ended

    async def _read_recent_fills(self) -> list[dict[str, Any]]:
        """Return the newest fills of the account, or raise if the reply has no such list."""
        fills = await self._request_fills()
        if not isinstance(fills, list) or not all(isinstance(fill, dict) for fill in fills):
            raise RuntimeError("Kraken Futures answered without a usable list of fills")
        return fills

    async def _request_fills(self) -> object:
        """Ask Kraken for the newest fills of the account, as they come."""
        self._require_authenticated()
        self._record_rest_call()
        trade_client = cast(Trade, self._trade_client)
        result = await self._dispatch_routed_rest(
            operation="get_fills",
            kind="private_idempotent_read",
            target=futures_sdk_proxy_target(trade_client),
            sync_call=trade_client.get_fills,
        )
        return result.get("fills")

    def _order_from_fills(
        self, fills: list[dict[str, Any]], order_id: str
    ) -> ExchangeOrderSnapshot | None:
        """Describe an order that Kraken doesn't list by its fills.

        The fills say neither how large the order was nor that it is over. The
        snapshot is therefore open, and its amount is only what was filled.

        Args:
            fills: Newest fills of the account.
            order_id: Exchange order ID.

        Returns:
            The order, or None if it has no fills or an unusable one.
        """
        records = self._collect_order_fills(list(fills), order_id)
        if not records:
            return None
        filled = total_fill_size(records)
        first = next(fill for fill in fills if fill.get("order_id") == order_id)
        return replace(
            self._convert_sdk_order({**first, "status": "placed", "type": "mkt"}),
            amount=filled,
            price=None,
            filled=filled,
            remaining=0.0,
            timestamp=records[-1].timestamp.timestamp(),
            amount_is_order_size=False,
            filled_reported=True,
        )

    def _ended_order(
        self, fills: list[dict[str, Any]], order_id: str, amount: float
    ) -> ExchangeOrderSnapshot | None:
        """Say how an order ended that Kraken no longer lists.

        Fills for the whole amount end every order. An order can also end with a
        part, because Kraken cancels the rest of a market order when the price has
        moved too far. That part counts only if the list has all fills of the order
        and the last one isn't new. Kraken may still show another fill late, so the
        cancelled order is marked with ``final_fill_inferred``.

        Args:
            fills: Newest fills of the account.
            order_id: ID of an order that Kraken had before it was asked for its status.
            amount: Size of the order.

        Returns:
            The filled or cancelled order, or None if the fills don't show its end.
        """
        order = self._order_from_fills(fills, order_id)
        if order is None:
            return None
        ended = replace(order, amount=amount, amount_is_order_size=True)
        if covers_fill_quantity(order.filled, amount):
            return replace(ended, status=ExchangeOrderStatusEnum.CLOSED)
        if (
            all(map(_names_its_order, fills))
            and _reaches_back_to_order(fills, order.client_order_id)
            and time.time() - order.timestamp >= _PARTIAL_END_AFTER_S + MIN_SETTLEMENT_DELAY_SECONDS
        ):
            return replace(
                ended,
                status=ExchangeOrderStatusEnum.CANCELED,
                remaining=amount - order.filled,
                final_fill_inferred=True,
            )
        return None

    supports_fill_summary: bool = True

    async def get_order_fills(self, order_id: str) -> KrakenFuturesOrderFills | None:
        """Return validated per-fill execution records for ``order_id`` from ``get_fills()``.

        Unlike :meth:`get_order_fill_summary`, this preserves each fill's venue
        ``fill_id``, individual execution price, individual fee, and timestamp so
        native held-cancel recovery books only unmatched fills under their real
        venue execution IDs (deduplicating cleanly against WebSocket deliveries
        and never smearing whole-order VWAP across a partial fill gap).

        Fails closed (returns ``None``) when the fills envelope is malformed,
        any row belonging to ``order_id`` lacks a valid ``fill_id``, valid
        timezone-aware ``fillTime``, or valid positive price/size, or duplicate
        ``fill_id`` rows disagree on normalized venue evidence. Fee-less items
        keep ``fee_paid=None`` and ``fee_currency=None`` without guessing.

        Args:
            order_id: Exchange order ID whose fills should be returned.

        Returns:
            The chronologically ordered fills, empty when a usable reply has none
            of the order, or ``None`` when the reply is unusable.
        """
        raw_fills = await self._request_fills()
        if not isinstance(raw_fills, list):
            return None
        fills = self._collect_order_fills(raw_fills, order_id)
        if fills is None:
            return None
        return KrakenFuturesOrderFills(fills, complete=all(map(_names_its_order, raw_fills)))

    @classmethod
    def _collect_order_fills(
        cls,
        raw_fills: list[object],
        order_id: str,
    ) -> list[KrakenFuturesOrderFill] | None:
        """Validate, deduplicate equivalent copies, fail closed on conflicts, and sort fills."""
        row_order: list[tuple[datetime, int, str]] = []
        seen_by_id: dict[str, KrakenFuturesOrderFill] = {}
        for idx, entry in enumerate(raw_fills):
            if not isinstance(entry, dict) or entry.get("order_id") != order_id:
                continue
            record = cls._parse_order_fill_record(entry, order_id)
            if record is None:
                return None
            prior = seen_by_id.get(record.fill_id)
            if prior is not None:
                merged = _merge_duplicate_order_fill(prior, record)
                if merged is None:
                    return None
                seen_by_id[record.fill_id] = merged
                continue
            seen_by_id[record.fill_id] = record
            row_order.append((record.timestamp, idx, record.fill_id))
        row_order.sort(key=lambda item: (item[0], item[1]))
        return [seen_by_id[fill_id] for _, _, fill_id in row_order]

    @classmethod
    def _parse_order_fill_record(
        cls,
        fill: dict[str, Any],
        order_id: str,
    ) -> KrakenFuturesOrderFill | None:
        """Validate one raw ``get_fills()`` row for ``order_id`` into a typed fill record."""
        raw_fill_id = fill.get("fill_id")
        if not isinstance(raw_fill_id, str) or not raw_fill_id.strip():
            return None
        fill_time = _parse_futures_fill_time(fill.get("fillTime"))
        if fill_time is None:
            return None
        price_size = cls._parse_fill_price_size(fill)
        if price_size is None:
            return None
        price, size = price_size
        fee_result = cls._extract_order_fill_fee(fill, None)
        fee_paid = fee_result[0] if fee_result is not None else None
        fee_currency = fee_result[1] if fee_result is not None else None
        return KrakenFuturesOrderFill(
            fill_id=raw_fill_id,
            order_id=order_id,
            price=price,
            size=size,
            timestamp=fill_time,
            fee_paid=fee_paid,
            fee_currency=fee_currency,
            liquidity_ind=_parse_futures_liquidity_ind(fill.get("fillType")),
            price_decimal=_raw_fill_decimal(fill.get("price")),
            size_decimal=_raw_fill_decimal(fill.get("size", fill.get("qty"))),
            fee_decimal=_raw_fill_decimal(fill.get("fee_paid")) if fee_result is not None else None,
        )

    async def get_order_fill_summary(self, order_id: str) -> OrderFillSummary | None:
        """Return the venue-true price/fee aggregate of an order's recent fills.

        Kraken Futures order snapshots carry only ``limitPrice``, so a filled
        MARKET order's snapshot has no price and fill-gap reconciliation
        would skip its corrective fill. This queries the venue's own fills
        endpoint (the most recent fills page), filters to this ``order_id``
        and computes ``sum(price * qty) / sum(qty)`` together with the summed
        quantity — venue truth, never a local approximation. The caller
        compares the covered quantity against the order's total filled
        quantity, so a VWAP over a PARTIAL fills page (older fills aged out)
        is never applied to the whole gap. The fills' ``fee_paid`` /
        ``fee_currency`` are summed into ``fee_total`` ONLY when every
        counted fill reports a parseable fee in ONE currency — a partial or
        mixed-currency sum would be a fabricated number, so the aggregate
        degrades to fee-None honestly (#145 P2-5). Per-fill parsing is
        defensive: the quantity key is ``size`` or ``qty`` (the venue uses
        both shapes across surfaces), duplicate ``fill_id`` entries are
        counted once (a retried fetch must not inflate coverage or bias the
        average), fills are summed with ``math.fsum`` for float robustness,
        and an unparseable or non-positive fill is skipped rather than
        aborting the lookup (the venue does not report busts as negative
        fills here). Returns ``None`` when no usable fills exist for the
        order, keeping reconciliation's documented fail-safe skip.

        Args:
            order_id: Exchange order ID whose fills should be aggregated.

        Returns:
            The fills aggregate, or ``None``.

        Raises:
            RuntimeError: If API credentials are missing.
            Exception: If the venue query fails — the reconciliation caller
                treats this as could-not-resolve and skips.
        """
        fills = await self._request_fills()
        if not isinstance(fills, list):
            return None
        return self._summarize_order_fills(fills, order_id)

    def _summarize_order_fills(self, fills: list[object], order_id: str) -> OrderFillSummary | None:
        """Aggregate usable fills for one order into VWAP and fee totals."""
        notionals: list[float] = []
        quantities: list[float] = []
        fee_amounts: list[float] = []
        fee_currency: str | None = None
        fees_consistent = True
        seen_fill_ids: set[str] = set()
        for fill in fills:
            parsed = self._extract_order_fill(fill, order_id, seen_fill_ids)
            if parsed is None:
                continue
            price, size = parsed
            notionals.append(price * size)
            quantities.append(size)
            if fees_consistent:
                fee_result = self._extract_order_fill_fee(fill, fee_currency)
                if fee_result is None:
                    fees_consistent = False
                else:
                    fee_value, fee_currency = fee_result
                    fee_amounts.append(fee_value)
        quantity = math.fsum(quantities)
        if quantity <= 0.0:
            return None
        include_fees = fees_consistent and fee_currency is not None
        return OrderFillSummary(
            vwap=math.fsum(notionals) / quantity,
            covered_qty=quantity,
            fee_total=math.fsum(fee_amounts) if include_fees else None,
            fee_currency=fee_currency if include_fees else None,
        )

    @staticmethod
    def _extract_order_fill_fee(
        fill: object, current_currency: str | None
    ) -> tuple[float, str] | None:
        """Extract a parseable fee amount in the current single-currency aggregate."""
        if not isinstance(fill, dict):
            return None
        fee_raw = fill.get("fee_paid")
        currency_raw = fill.get("fee_currency")
        if fee_raw is None or not currency_raw:
            return None
        try:
            fee_value = float(fee_raw)
        except TypeError, ValueError:
            return None
        if not math.isfinite(fee_value):
            return None
        currency = str(currency_raw)
        if current_currency is not None and currency != current_currency:
            return None
        return fee_value, currency

    @staticmethod
    def _extract_order_fill(
        fill: object, order_id: str, seen_fill_ids: set[str]
    ) -> tuple[float, float] | None:
        """Extract a usable (price, size) from one raw fills-page row.

        Skips rows that are not dictionaries, belong to a different
        order, or duplicate an already-counted ``fill_id`` (a retried
        fetch must not inflate coverage or bias the average). The row's
        ``fill_id`` is marked as seen only once its price and quantity
        parse as usable, matching the documented fail-safe skip of
        malformed fills.

        Args:
            fill: One raw element of the venue fills list.
            order_id: Exchange order ID whose fills are being averaged.
            seen_fill_ids: Mutable set of fill ids already counted;
                updated in place when this row is accepted.

        Returns:
            A ``(price, size)`` tuple, or None when the row must be
            skipped.
        """
        if not isinstance(fill, dict) or fill.get("order_id") != order_id:
            return None
        fill_id = fill.get("fill_id")
        if fill_id is not None and fill_id in seen_fill_ids:
            return None
        parsed = KrakenFuturesExchangeClient._parse_fill_price_size(fill)
        if parsed is None:
            return None
        if fill_id is not None:
            seen_fill_ids.add(fill_id)
        return parsed

    @staticmethod
    def _parse_fill_price_size(fill: dict[str, Any]) -> tuple[float, float] | None:
        """Parse and validate one venue fill's price and quantity.

        The quantity key is ``size`` or ``qty`` (the venue uses both
        shapes across surfaces). A missing, unparseable, non-finite or
        non-positive value yields None so the caller skips the fill
        rather than aborting the lookup.

        Args:
            fill: One raw fill dictionary from the venue fills page.

        Returns:
            A ``(price, size)`` tuple, or None when the fill is
            unusable.
        """
        price_raw = fill.get("price")
        size_raw = fill.get("size", fill.get("qty"))
        if price_raw is None or size_raw is None:
            return None
        try:
            price = float(price_raw)
            size = float(size_raw)
        except TypeError, ValueError:
            return None
        if not (math.isfinite(price) and math.isfinite(size)) or size <= 0.0:
            return None
        return price, size

    def _convert_status_entry(
        self,
        entry: dict[str, Any],
        *,
        expected_amount: float | None = None,
    ) -> ExchangeOrderSnapshot:
        """Convert one get_orders_status entry to an order snapshot.

        The endpoint nests the order payload under ``order`` with the
        authoritative status on the ENTRY level; some shapes inline the
        payload directly. Shared by get_order and
        find_order_by_client_id.

        Args:
            entry: One element of the response ``orders`` list.
            expected_amount: Optional caller-known original order size used to
                corroborate ambiguous ``quantity``/``filled`` status payloads.

        Returns:
            ExchangeOrderSnapshot for the entry.
        """
        inner = entry.get("order", {})
        if inner:
            if not isinstance(inner, dict) or _outer_inner_identity_contradicts(entry, inner):
                raise RuntimeError(
                    "Kraken Futures order-status entry disagrees with its nested order identity"
                )
            resolved_status = _resolve_status_entry_status(entry, inner)
            merged = inner
        else:
            resolved_status = _resolve_status_entry_status(entry)
            merged = entry
        snapshot = self._convert_sdk_order(
            merged,
            quantity_role="status",
            expected_amount=expected_amount,
            resolved_status=resolved_status,
        )
        if resolved_status == ExchangeOrderStatusEnum.EXPIRED and (
            not snapshot.filled_reported
            or (_status_entry_requires_positive_fill(entry) and snapshot.filled <= 0.0)
        ):
            raise RuntimeError(
                "Kraken Futures terminal order-status entry lacks proven fill quantity"
            )
        return snapshot

    async def find_order_by_client_id(
        self, client_order_id: str, symbol: str | None = None
    ) -> ExchangeOrderSnapshot | None:
        """Verify whether an order with the given cliOrdId exists on the venue.

        Uses ``get_orders_status(cliOrdIds=[...])`` — never combined
        with ``orderIds`` (the SDK's if/elif silently drops the second
        filter). Absence is claimed ONLY for the venue's explicit
        shapes: an ``orders`` list that exists and is empty, or a
        payload-less entry whose status spells not-found. Kraken gives
        the same answer five seconds after the end of an order, so its
        newest fills have to be without the order as well. A response
        without the ``orders`` key, a payload-less entry with any other
        status, a snapshot without an order id, or an echoed cliOrdId
        differing from the query are all treated as could-not-verify
        and RAISE — never as absence and never as a false match.

        Args:
            client_order_id: Client order id the submit was sent with.
            symbol: Optional native symbol expected for the order. When
                provided, a venue snapshot belonging to another symbol is
                rejected as could-not-verify rather than returned as a
                cross-symbol match.

        Returns:
            The order snapshot when found; None when authoritatively
            absent.

        Raises:
            RuntimeError: If API credentials are missing, or the venue
                response is malformed, lacks a usable id, or disagrees with
                ``client_order_id`` or ``symbol``.
            Exception: If the venue query fails — the caller must treat
                this as could-not-verify, never as absence.
        """
        self._require_authenticated()
        self._record_rest_call()
        trade_client = cast(Trade, self._trade_client)
        result = await self._dispatch_routed_rest(
            operation="find_order_by_client_id",
            kind="private_idempotent_read",
            target=futures_sdk_proxy_target(trade_client),
            sync_call=lambda: trade_client.get_orders_status(cliOrdIds=[client_order_id]),
        )
        orders = result.get("orders")
        if not isinstance(orders, list):
            raise RuntimeError(
                f"Kraken Futures order-status response lacks an 'orders' list for "
                f"{client_order_id}: cannot answer authoritatively ({result})"
            )
        if "result" in result and result["result"] != "success":
            raise RuntimeError(
                f"Kraken Futures order-status response for {client_order_id} "
                f"reported result={result['result']!r}"
            )
        if not orders or (
            len(orders) == 1
            and _is_not_listed(
                orders[0], expected_client_order_id=client_order_id, expected_symbol=symbol
            )
        ):
            return await self._find_order_in_fills(client_order_id, symbol)
        entry = orders[0]
        if not entry.get("order"):
            raise RuntimeError(
                f"Kraken Futures order-status entry for {client_order_id} has no order "
                f"payload and unrecognized status {str(entry.get('status', '')).lower()!r}: "
                f"cannot answer authoritatively"
            )
        snapshot = self._convert_status_entry(entry)
        echoed = entry.get("order", {}).get("cliOrdId")
        if (
            not is_usable_venue_order_id(snapshot.id)
            or echoed != client_order_id
            or (symbol is not None and snapshot.symbol != symbol)
        ):
            raise RuntimeError(
                f"Kraken Futures order-status entry for {client_order_id} is unusable "
                f"(id={snapshot.id!r}, symbol={snapshot.symbol!r}, expected_symbol={symbol!r}, "
                f"echoed cliOrdId={echoed!r}): refusing a false match"
            )
        return snapshot

    async def _find_order_in_fills(
        self, client_order_id: str, symbol: str | None
    ) -> ExchangeOrderSnapshot | None:
        """Look for an order that Kraken doesn't list among the newest fills.

        Args:
            client_order_id: Client order id the submit was sent with.
            symbol: Native symbol expected for the order, if known.

        Returns:
            The order as far as its fills describe it, or None when nothing of it
            was executed.

        Raises:
            RuntimeError: The fills can't answer. The reply is unusable, the list
                doesn't reach back to the order, or the fills with this client id
                don't belong to one order for ``symbol``.
        """
        fills = await self._read_recent_fills()
        own = [fill for fill in fills if fill.get("cliOrdId") == client_order_id]
        if not own:
            if _reaches_back_to_order(fills, client_order_id):
                return None
            raise RuntimeError(
                f"Kraken Futures doesn't list {client_order_id}, and its newest fills don't "
                f"reach back to that order: cannot answer authoritatively"
            )
        order_id = own[0].get("order_id")
        order = self._order_from_fills(own, order_id) if isinstance(order_id, str) else None
        if (
            order is None
            or not is_usable_venue_order_id(order.id)
            or any(fill.get("order_id") != order_id for fill in own)
            or (symbol is not None and order.symbol != symbol)
        ):
            raise RuntimeError(
                f"Kraken Futures fills for {client_order_id} are unusable: refusing a false match"
            )
        return order

    async def get_orders(
        self,
        symbol: str | None = None,
        status: ExchangeOrderStatusEnum | None = None,
        limit: int | None = None,
    ) -> list[ExchangeOrderSnapshot]:
        """Fetch open orders from Kraken Futures.

        Args:
            symbol: Filter by native symbol (optional).
            status: Filter by order status (optional).
            limit: Maximum number of orders to return (optional).

        Returns:
            List of ExchangeOrderSnapshot objects.

        Raises:
            RuntimeError: If API credentials are missing.
            ValueError: If the venue does not return a successful open-orders inventory.
            Exception: If orders fetch fails.
        """
        self._require_authenticated()
        self._record_rest_call()
        user_client = cast(User, self._user_client)
        result = await self._dispatch_routed_rest(
            operation="get_open_orders",
            kind="private_idempotent_read",
            target=futures_sdk_proxy_target(user_client),
            sync_call=user_client.get_open_orders,
        )
        if not isinstance(result, dict) or result.get("result") != "success":
            raise ValueError(_MALFORMED_OPEN_ORDERS_MSG)
        raw_orders = result.get("openOrders")
        if not isinstance(raw_orders, list):
            raise ValueError(_MALFORMED_OPEN_ORDERS_MSG)
        snapshots = [self._convert_sdk_order(o, quantity_role="status") for o in raw_orders]
        if symbol:
            snapshots = [s for s in snapshots if s.symbol == symbol]
        if status:
            snapshots = [s for s in snapshots if s.status == status]
        if limit:
            snapshots = snapshots[:limit]
        return snapshots

    @staticmethod
    def _parse_coin_margin_account(
        acct_data: dict[str, Any],
    ) -> list[AccountBalance]:
        """Parse a coin-margined account (has a ``balances`` dict).

        Args:
            acct_data: Raw account dictionary from get_wallets.

        Returns:
            List of AccountBalance entries for non-zero currencies.
        """
        acct_balances: dict[str, Any] = acct_data.get("balances", {})
        margin_req = acct_data.get("marginRequirements", {})
        total_margin = float(margin_req.get("im", 0)) if isinstance(margin_req, dict) else 0.0
        non_zero: dict[str, float] = {}
        grand_total = 0.0
        for curr, amount in acct_balances.items():
            val = float(amount)
            if val == 0:
                continue
            non_zero[curr] = val
            grand_total += val
        entries: list[AccountBalance] = []
        for curr, total in non_zero.items():
            share = (total / grand_total) if grand_total > 0 else 0.0
            used = total_margin * share
            entries.append(AccountBalance(currency=curr, free=total - used, used=used, total=total))
        return entries

    @staticmethod
    def _parse_flex_account(
        acct_name: str,
        acct_data: dict[str, Any],
    ) -> AccountBalance | None:
        """Parse a flex/cash multi-collateral account.

        Args:
            acct_name: Account name (``flex`` or ``cash``).
            acct_data: Raw account dictionary from get_wallets.

        Returns:
            AccountBalance or None if balance is zero.
        """
        balance_value = float(acct_data.get("balanceValue", 0))
        if balance_value == 0:
            return None
        available = min(float(acct_data.get("availableMargin", balance_value)), balance_value)
        used = balance_value - available
        return AccountBalance(
            currency=f"{acct_name}_usd",
            free=available,
            used=max(used, 0.0),
            total=balance_value,
        )

    async def get_balance(self, currency: str | None = None) -> dict[str, AccountBalance]:
        """Fetch wallet balances from Kraken Futures.

        Args:
            currency: Filter by specific currency (optional).

        Returns:
            Dictionary of currency to AccountBalance.

        Raises:
            RuntimeError: If API credentials are missing.
            Exception: If balance fetch fails.
        """
        self._require_authenticated()
        self._record_rest_call()
        user_client = cast(User, self._user_client)
        result = await self._dispatch_routed_rest(
            operation="get_wallets",
            kind="private_idempotent_read",
            target=futures_sdk_proxy_target(user_client),
            sync_call=user_client.get_wallets,
        )
        accounts: dict[str, Any] = result.get("accounts", {})
        balances: dict[str, AccountBalance] = {}
        for acct_name, acct_data in accounts.items():
            if not isinstance(acct_data, dict):
                continue
            if acct_data.get("balances"):
                for coin_bal in self._parse_coin_margin_account(acct_data):
                    balances[coin_bal.currency] = coin_bal
            elif acct_name in ("flex", "cash"):
                flex_bal = self._parse_flex_account(acct_name, acct_data)
                if flex_bal is not None:
                    balances[flex_bal.currency] = flex_bal
        if currency:
            return {k: v for k, v in balances.items() if k == currency}
        return balances

    async def get_open_positions(self) -> list[OpenPositionSnapshot]:
        """Fetch open positions from Kraken Futures.

        Returns:
            List of open position snapshots.

        Raises:
            RuntimeError: If API credentials are missing.
        """
        self._require_authenticated()
        self._record_rest_call()
        user_client = cast(User, self._user_client)
        result = await self._dispatch_routed_rest(
            operation="get_open_positions",
            kind="private_idempotent_read",
            target=futures_sdk_proxy_target(user_client),
            sync_call=user_client.get_open_positions,
        )
        raw_positions: list[dict[str, Any]] = result.get("openPositions", [])
        positions: list[OpenPositionSnapshot] = []
        for pos in raw_positions:
            kraken_symbol = (pos.get("symbol") or "").upper()
            try:
                native_symbol = kraken_futures_ws_to_native(kraken_symbol)
            except ValueError:
                native_symbol = kraken_symbol
            side_str = pos.get("side", "long")
            side = OrderSideEnum.BUY if side_str == "long" else OrderSideEnum.SELL
            positions.append(
                OpenPositionSnapshot(
                    symbol=native_symbol,
                    side=side,
                    size=float(pos.get("size", 0)),
                    entry_price=float(pos.get("price", 0)),
                    mark_price=float(pos.get("markPrice", 0)),
                    unrealized_pnl=float(pos.get("unrealizedPnl", 0)),
                    unrealized_funding=float(pos.get("unrealizedFunding", 0)),
                    timestamp=datetime.now(UTC),
                ),
            )
        return positions

    @staticmethod
    def _read_native_coin_margin(acct_data: dict[str, Any]) -> list[NativeBalanceEntry]:
        """Faithful per-currency totals from a coin-margin account (no fabrication).

        Reports the RAW per-currency balance as the total with NULL free/used —
        Kraken Futures coin-margin exposes only per-currency totals plus an
        account-level aggregate margin, never a faithful per-currency free/used
        split (``get_balance`` fabricates that split; this reader must not).
        Zero balances are skipped.

        Args:
            acct_data: Raw coin-margin account dict from get_wallets.

        Returns:
            Faithful native per-currency balance entries.

        Raises:
            ValueError: On a malformed balances map or a non-finite amount.
        """
        acct_balances = acct_data.get("balances", {})
        if not isinstance(acct_balances, dict):
            raise ValueError(_MALFORMED_WALLETS_MSG)
        entries: list[NativeBalanceEntry] = []
        for curr, amount in acct_balances.items():
            if not isinstance(curr, str) or not curr:
                raise ValueError(_MALFORMED_WALLETS_MSG)
            try:
                total = float(amount)
            except (TypeError, ValueError) as exc:
                raise ValueError(_MALFORMED_WALLETS_MSG) from exc
            if not math.isfinite(total):
                raise ValueError(_NON_FINITE_BALANCE_MSG)
            if total == 0:
                continue
            entries.append(NativeBalanceEntry(currency=curr, total=total, free=None, used=None))
        return entries

    @staticmethod
    def _read_native_flex(acct_name: str, acct_data: dict[str, Any]) -> NativeBalanceEntry | None:
        """Faithful flex/cash collateral value — the venue's ``balanceValue`` verbatim.

        A flex/cash account is a multi-collateral basket whose only
        venue-reported scalar is ``balanceValue`` (a valuation with no native
        per-collateral breakdown). Phase 3 stores it VERBATIM under an explicit
        ``{name}_collateral_value`` label with NULL free/used — it is OBSERVED,
        never recomputed (directive: no USD math), and its non-currency label
        keeps it from being mistaken for a spot balance. Zero → None.

        Args:
            acct_name: Account name (``flex`` or ``cash``).
            acct_data: Raw flex/cash account dict from get_wallets.

        Returns:
            The collateral-value entry, or None when the value is zero.

        Raises:
            ValueError: On a missing, non-numeric, or non-finite balanceValue.
        """
        if "balanceValue" not in acct_data:
            raise ValueError(_MALFORMED_WALLETS_MSG)
        try:
            balance_value = float(acct_data["balanceValue"])
        except (TypeError, ValueError) as exc:
            raise ValueError(_MALFORMED_WALLETS_MSG) from exc
        if not math.isfinite(balance_value):
            raise ValueError(_NON_FINITE_BALANCE_MSG)
        if balance_value == 0:
            return None
        return NativeBalanceEntry(
            currency=f"{acct_name}_collateral_value",
            total=balance_value,
            free=None,
            used=None,
        )

    async def read_native_balance_observation(self) -> NativeBalanceObservation:
        """Read legacy entries with independent current-connection WS source candidates.

        The profile proof retains its original callback clock and never
        certifies the separately read flattened legacy values or supplies an
        inferred margin account. Durable replay and admission remain separate.

        Returns:
            Existing native reader output and independently retained source profiles, without a route.
        """
        entries = await self.read_native_balances()
        return NativeBalanceObservation(
            entries, source_profiles=self._current_native_balance_profiles()
        )

    async def read_native_balances(self) -> list[NativeBalanceEntry]:
        """Read faithful native futures balances (PnL Phase 3, fail-closed).

        Unlike ``get_balance`` (consumed by the order-recon plane, which
        fabricates a per-currency free/used split from an account-level margin
        aggregate and synthesizes a ``_usd`` currency for flex/cash), this
        reader reports ONLY what the venue faithfully exposes: coin-margin raw
        per-currency totals (free/used NULL) and a flex/cash account's
        ``balanceValue`` verbatim under a ``_collateral_value`` label. A
        malformed wallets envelope or any non-finite number RAISES rather than
        degrading into an authoritative empty/zero balance.

        Returns:
            Faithful native balance entries (empty only when the venue holds
            nothing).

        Raises:
            RuntimeError: When API credentials are missing.
            ValueError: On a malformed envelope or a non-finite amount.
        """
        self._require_authenticated()
        self._record_rest_call()
        user_client = cast(User, self._user_client)
        result = await self._dispatch_routed_rest(
            operation="get_wallets",
            kind="private_idempotent_read",
            target=futures_sdk_proxy_target(user_client),
            sync_call=user_client.get_wallets,
        )
        accounts = result.get("accounts")
        if not isinstance(accounts, dict):
            raise ValueError(_MALFORMED_WALLETS_MSG)
        entries: list[NativeBalanceEntry] = []
        for acct_name, acct_data in accounts.items():
            if not isinstance(acct_data, dict):
                raise ValueError(_MALFORMED_WALLETS_MSG)
            if "balances" in acct_data:
                entries.extend(self._read_native_coin_margin(acct_data))
            elif acct_name in ("flex", "cash"):
                flex_entry = self._read_native_flex(str(acct_name), acct_data)
                if flex_entry is not None:
                    entries.append(flex_entry)
            else:
                raise ValueError(_MALFORMED_WALLETS_MSG)
        return entries

    @staticmethod
    def _require_finite_position_field(pos: dict[str, Any], key: str) -> float:
        """Extract a REQUIRED finite float position field or raise.

        Args:
            pos: Raw position dict.
            key: Field name.

        Returns:
            The finite float value.

        Raises:
            ValueError: When the field is missing, non-numeric, or non-finite.
        """
        if key not in pos:
            raise ValueError(_MISSING_POSITION_FIELD_MSG)
        try:
            value = float(pos[key])
        except (TypeError, ValueError) as exc:
            raise ValueError(_MISSING_POSITION_FIELD_MSG) from exc
        if not math.isfinite(value):
            raise ValueError(_NON_FINITE_POSITION_MSG)
        return value

    @classmethod
    def _read_native_position(cls, pos: dict[str, Any]) -> OpenPositionSnapshot:
        """Strictly validate one raw futures position — no coercion (Phase 3).

        Rejects (raises) a non-dict entry, an unresolvable symbol, a
        missing/unknown side, or any missing/non-finite numeric field, rather
        than the ``get_open_positions`` behaviour of defaulting a missing side
        to ``long`` and missing numbers to zero.

        Args:
            pos: Raw position dict from the openPositions envelope.

        Returns:
            A fully validated open-position snapshot.

        Raises:
            ValueError: On any malformed or missing field.
        """
        if not isinstance(pos, dict):
            raise ValueError(_MALFORMED_POSITIONS_MSG)
        symbol_raw = pos.get("symbol")
        if not isinstance(symbol_raw, str):
            raise ValueError(_MALFORMED_POSITIONS_MSG)
        native_symbol = kraken_futures_ws_to_native(symbol_raw.upper())
        side_str = pos.get("side")
        if side_str == "long":
            side = OrderSideEnum.BUY
        elif side_str == "short":
            side = OrderSideEnum.SELL
        else:
            raise ValueError(_UNKNOWN_POSITION_SIDE_MSG)
        return OpenPositionSnapshot(
            symbol=native_symbol,
            side=side,
            size=cls._require_finite_position_field(pos, "size"),
            entry_price=cls._require_finite_position_field(pos, "price"),
            mark_price=cls._require_finite_position_field(pos, "markPrice"),
            unrealized_pnl=cls._require_finite_position_field(pos, "unrealizedPnl"),
            unrealized_funding=cls._require_finite_position_field(pos, "unrealizedFunding"),
            timestamp=datetime.now(UTC),
        )

    async def read_native_positions(self) -> list[OpenPositionSnapshot]:
        """Read faithful native open positions with strict validation (Phase 3).

        Unlike ``get_open_positions`` (which coerces a missing envelope into an
        empty list, a missing side into ``long``, and missing numbers into
        zero), this reader RAISES on a malformed envelope or any invalid
        position; an empty list is authoritative ONLY when the venue genuinely
        reports zero open positions.

        Returns:
            Faithful open-position snapshots.

        Raises:
            RuntimeError: When API credentials are missing.
            ValueError: On a malformed envelope or an invalid position.
        """
        self._require_authenticated()
        self._record_rest_call()
        user_client = cast(User, self._user_client)
        result = await self._dispatch_routed_rest(
            operation="get_open_positions",
            kind="private_idempotent_read",
            target=futures_sdk_proxy_target(user_client),
            sync_call=user_client.get_open_positions,
        )
        raw_positions = result.get("openPositions")
        if not isinstance(raw_positions, list):
            raise ValueError(_MALFORMED_POSITIONS_MSG)
        return [self._read_native_position(pos) for pos in raw_positions]

    async def get_historical_funding_rates(
        self,
        symbol: str,
    ) -> list[FundingRateSnapshot]:
        """Fetch all historical funding rates for a perpetual contract.

        Calls ``Market.get_historical_funding_rates(symbol)`` on the
        Kraken Futures SDK. The SDK returns **absolute** ``fundingRate``
        (price units per contract per hour) and **relative**
        ``relativeFundingRate`` (fractional, e.g. 7e-05 ≈ 0.007%).
        We store the relative rate since it matches the
        ``max_funding_rate`` cap on InstrumentSpec.

        Args:
            symbol: Kraken WS symbol (e.g., ``PF_XBTUSD``).

        Returns:
            List of FundingRateSnapshot sorted by effective_from ascending.
        """
        if not self._market_client:
            self._market_client = Market(sandbox=self.sandbox)
        market_client = self._market_client
        self._record_rest_call()
        result = await self._dispatch_routed_rest(
            operation="get_historical_funding_rates",
            kind="public_read",
            target=futures_sdk_proxy_target(market_client),
            sync_call=lambda: market_client.get_historical_funding_rates(symbol),
        )
        if not isinstance(result, dict):
            logger.warning(f"Unexpected SDK response type for historical funding: {type(result)}")
            return []
        raw_rates = result.get("rates", [])
        if not isinstance(raw_rates, list):
            logger.warning(f"Expected list for 'rates', got {type(raw_rates)}")
            return []
        try:
            native_symbol = kraken_futures_ws_to_native(symbol.upper())
        except ValueError:
            native_symbol = symbol
        snapshots: list[FundingRateSnapshot] = []
        for entry in raw_rates:
            if not isinstance(entry, dict):
                continue
            ts_str = entry.get("timestamp", "")
            try:
                effective = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
            except ValueError, AttributeError:
                continue
            raw_rate = entry.get("relativeFundingRate")
            if raw_rate is None:
                continue
            try:
                rate = float(raw_rate)
            except ValueError, TypeError:
                continue
            snapshots.append(
                FundingRateSnapshot(
                    symbol=native_symbol,
                    exchange=ExchangeEnum.KRAKEN_FUTURES,
                    rate_type="perpetual_funding",
                    direction="both",
                    rate=rate,
                    effective_from=effective,
                    notional_asset="USD",
                    source="exchange_api",
                ),
            )
        snapshots.sort(key=lambda s: s.effective_from)
        return snapshots

    async def get_current_funding_rate(self, symbol: str) -> FundingRateSnapshot | None:
        """Extract the live funding rate from the ticker for a perpetual.

        Calls ``Market.get_tickers()`` and finds the ticker matching
        ``symbol``. Returns None if no ticker found or funding rate is
        absent.

        The REST ticker's ``fundingRate`` is already the **relative**
        (fractional) rate, despite sharing its name with the absolute
        rate field in the historical endpoint. Verified against live
        Kraken API: values are ~1e-05 order of magnitude, matching
        ``relativeFundingRate`` from the WS ticker feed. The REST
        ticker does NOT carry a separate ``relativeFundingRate`` field.

        Args:
            symbol: Kraken WS symbol (e.g., ``PF_XBTUSD``).

        Returns:
            FundingRateSnapshot with the current rate, or None.
        """
        if not self._market_client:
            self._market_client = Market(sandbox=self.sandbox)
        market_client = self._market_client
        self._record_rest_call()
        result = await self._dispatch_routed_rest(
            operation="get_tickers",
            kind="public_read",
            target=futures_sdk_proxy_target(market_client),
            sync_call=market_client.get_tickers,
        )
        if not isinstance(result, dict):
            logger.warning(f"Unexpected SDK response type for tickers: {type(result)}")
            return None
        tickers = result.get("tickers", [])
        if not isinstance(tickers, list):
            logger.warning(f"Expected list for 'tickers', got {type(tickers)}")
            return None
        ticker = self._find_ticker(tickers, symbol.upper())
        if ticker is None:
            return None
        return self._parse_funding_ticker(ticker, symbol)

    def _find_ticker(
        self,
        tickers: list[Any],
        symbol_upper: str,
    ) -> dict[str, Any] | None:
        """Find the ticker dict matching the given symbol.

        Args:
            tickers: List of ticker dicts from SDK.
            symbol_upper: Uppercase Kraken WS symbol to match.

        Returns:
            Matching ticker dict, or None.
        """
        for t in tickers:
            if not isinstance(t, dict):
                continue
            if (t.get("symbol") or "").upper() == symbol_upper:
                return t
        return None

    def _parse_funding_ticker(
        self,
        ticker: dict[str, Any],
        symbol: str,
    ) -> FundingRateSnapshot | None:
        """Parse a funding rate snapshot from a ticker dict.

        Args:
            ticker: Ticker dict from SDK containing fundingRate.
            symbol: Original Kraken WS symbol for fallback.

        Returns:
            FundingRateSnapshot, or None if rate is absent/invalid.
        """
        raw_rate = ticker.get("fundingRate")
        if raw_rate is None:
            return None
        try:
            rate = float(raw_rate)
        except ValueError, TypeError:
            return None
        symbol_upper = symbol.upper()
        try:
            native_symbol = kraken_futures_ws_to_native(symbol_upper)
        except ValueError:
            native_symbol = symbol
        now = datetime.now(UTC)
        effective = now.replace(minute=0, second=0, microsecond=0)
        return FundingRateSnapshot(
            symbol=native_symbol,
            exchange=ExchangeEnum.KRAKEN_FUTURES,
            rate_type="perpetual_funding",
            direction="both",
            rate=rate,
            effective_from=effective,
            notional_asset="USD",
            source="exchange_api",
        )

    def _convert_sdk_order(
        self,
        data: dict[str, Any],
        *,
        quantity_role: Literal["total", "status"] = "total",
        expected_amount: float | None = None,
        resolved_status: ExchangeOrderStatusEnum | None = None,
    ) -> ExchangeOrderSnapshot:
        """Convert a Kraken Futures SDK order dict to ExchangeOrderSnapshot.

        Handles both documented field variants from the SDK:
        ``order_id`` / ``orderId``, ``filledSize`` / ``filled``,
        ``unfilledSize`` / ``qty`` / ``quantity``, ``orderType`` / ``type``,
        and lowercase symbols (``pf_xbtusd`` → ``PF_XBTUSD``).

        Args:
            data: Raw order dictionary from SDK.
            quantity_role: Whether ``quantity`` follows cancel total-size
                semantics (``"total"``) or status-endpoint semantics
                (``"status"``).
            expected_amount: Optional caller-known original order size used to
                corroborate status-endpoint ``quantity`` payloads.
            resolved_status: Optional pre-validated order status mapped by an
                endpoint-specific status table.

        Returns:
            ExchangeOrderSnapshot with mapped fields.
        """
        order_id = data.get("order_id") or data.get("orderId", "")
        kraken_symbol = (data.get("symbol") or "").upper()
        try:
            native_symbol = kraken_futures_ws_to_native(kraken_symbol)
        except ValueError:
            native_symbol = kraken_symbol
        status = (
            resolved_status
            if resolved_status is not None
            else _map_kraken_status(data.get("status", "placed"))
        )
        amount, filled, remaining, filled_reported = _resolve_sdk_order_quantities(
            data,
            context=_QuantityResolutionContext(
                status=status,
                quantity_role=quantity_role,
                expected_amount=expected_amount,
            ),
        )
        order_type_raw = data.get("orderType") or data.get("type", "lmt")
        return ExchangeOrderSnapshot(
            id=order_id,
            client_order_id=data.get("cliOrdId"),
            symbol=native_symbol,
            side=_map_kraken_side(data.get("side", "buy")),
            type=_map_kraken_order_type(order_type_raw),
            amount=amount,
            price=data.get("limitPrice"),
            status=status,
            filled=filled,
            remaining=remaining,
            timestamp=datetime.now(UTC).timestamp(),
            filled_reported=filled_reported,
            reduce_only=data.get("reduceOnly") is True,
        )

    def subscribe_ticks(self, symbols: list[str]) -> AsyncIterator[TickerUpdate]:
        """Subscribe to real-time ticker updates via WebSocket.

        Args:
            symbols: Native symbols (e.g., ``BTC-USD-PERP``) — converted
                to Kraken Futures product IDs internally.

        Returns:
            AsyncIterator yielding TickerUpdate for each price change.
        """
        return self._subscribe_ticks_impl(symbols)

    async def _subscribe_in_chunks(
        self, feed: Literal["ticker", "trade"], ws_symbols: list[str]
    ) -> None:
        """Subscribe to a Kraken Futures feed one product at a time.

        Kraken Futures accepts a first multi-product ``subscribe`` call
        for a feed but live observation on 2026-05-24 showed subsequent
        chunks on the same feed are answered with ``event: alert`` and
        ``Already subscribed to feed, re-requesting`` while the new
        products remain unsubscribed. Use one product per call so every
        configured product receives its own ``event: subscribed`` ACK and
        the health tracker keeps a natural 1:1 pending-to-confirmed
        mapping. Per-product calls also attribute invalid-product alerts
        such as ``Couldn't subscribe to invalid product`` to the product
        that caused them.

        Args:
            feed: Kraken Futures feed name (``ticker`` or ``trade``).
            ws_symbols: WS-format product IDs (e.g. ``PF_XBTUSD``).
        """
        if self._ws_client is None:
            raise RuntimeError(_PUBLIC_WS_NOT_CONNECTED_MSG)
        for product in ws_symbols:
            await self._send_public_subscribe(feed=feed, product=product)

    async def _send_public_subscribe(
        self,
        feed: str,
        product: str,
        *,
        preserve_retry_count: bool = False,
        allow_suppressed: bool = False,
    ) -> bool:
        """Send one public WS subscribe with global throttle + mark_pending.

        The lock serializes ticker, trade, replay, and retry paths so they
        cannot collectively exceed the rate-limit. mark_pending is INSIDE
        the lock and AFTER the wait so health-tracker requested_at reflects
        actual send time, preventing false-overdue retries while requests
        queue behind the throttle.

        ``preserve_retry_count`` MUST be ``True`` when called from replay or
        retry paths so the health-tracker retry budget is not wiped. Initial
        subscribes leave it ``False`` so each fresh product starts with a
        full budget.

        The client is snapshotted INSIDE the lock and the SDK send is bounded
        by ``_SDK_SEND_TIMEOUT_S``: the SDK's ``send_message``
        spins forever on a client whose socket was never assigned, and an
        unbounded send here once wedged this lock permanently, starving every
        other subscribe path (the 2026-06-09 connected-but-dark incident). A
        timed-out or failed send raises out of the lock so callers retry and
        the lock is released.

        Raises:
            RuntimeError: If no WebSocket client is connected.
            ValueError: If ``feed`` is not a supported public feed.
            TimeoutError: If the SDK send exceeds the per-send bound.

        Returns:
            True when sent, False when skipped by a suppression tombstone.
        """
        if self._ws_client is None:
            raise RuntimeError(_PUBLIC_WS_NOT_CONNECTED_MSG)
        if feed == "ticker":
            channel: Literal["ticker", "trade"] = "ticker"
        elif feed == "trade":
            channel = "trade"
        else:
            raise ValueError(f"Unsupported public subscription feed: {feed}")
        async with self._public_subscribe_lock:
            client = self._ws_client
            if client is None:
                raise RuntimeError(_PUBLIC_WS_NOT_CONNECTED_MSG)
            now = time.monotonic()
            wait_s = self._next_public_subscribe_at - now
            if wait_s > 0:
                await asyncio.sleep(wait_s)
            if not allow_suppressed and (channel, product) in self._suppressed_public_subscriptions:
                return False
            req = SubscriptionRequest(channel=channel, symbols=(product,), parameters_json="{}")
            self._subscription_cache[req.key()] = req
            self._health_tracker.mark_pending(
                channel, product, preserve_retry_count=preserve_retry_count
            )
            async with asyncio.timeout(_SDK_SEND_TIMEOUT_S):
                await client.subscribe(feed=channel, products=[product])
            self._next_public_subscribe_at = time.monotonic() + _PUBLIC_SUBSCRIBE_MIN_INTERVAL_S
            return True

    async def _subscribe_ticks_impl(self, symbols: list[str]) -> AsyncIterator[TickerUpdate]:
        """Implement ticker subscription via callback-to-queue bridge.

        Converts native symbols (e.g., ``BTC-USD-PERP``) to Kraken Futures
        product IDs (e.g., ``PF_XBTUSD``) before subscribing. Kraken Futures
        subscriptions are issued one product per call so each product gets
        a server ACK and a dedicated health-tracker pending entry.

        Cleanup unsubscribes ONLY when ``_ws_client`` still holds the client
        this generator subscribed on — a dying generator must never bulk
        unsubscribe the whole universe from a fresh client installed by a
        concurrent recovery — and the unsubscribe send is bounded so cleanup
        cannot wedge on a socketless client.

        Args:
            symbols: Native symbols to subscribe.

        Yields:
            TickerUpdate for each price change.

        Raises:
            ConnectionError: If the WebSocket connection is lost.
        """
        await self._ensure_ws_connected()
        subscribed_client = self._ws_client
        if subscribed_client is None:
            raise RuntimeError(_PUBLIC_WS_NOT_CONNECTED_MSG)
        ws_symbols = [native_to_kraken_futures_ws(s) for s in symbols]
        await self._subscribe_in_chunks("ticker", ws_symbols)
        logger.info(
            f"Subscribed to Kraken Futures tickers: {len(symbols)} symbols (per-product mode)"
        )
        try:
            async for message in iter_ws_queue(self._tick_queue, self._public_ws_lost):
                yield message
            raise ConnectionError("Kraken Futures WS connection lost (tickers)")
        finally:
            current = self._ws_client
            if current is not None and current is subscribed_client:
                try:
                    async with asyncio.timeout(_SDK_SEND_TIMEOUT_S):
                        await current.unsubscribe(feed="ticker", products=ws_symbols)
                except Exception:
                    logger.debug("Failed to unsubscribe from tickers on cleanup")
                if getattr(current, "exception_occur", False) and self._ws_client is current:
                    self._ws_client = None

    def subscribe_candles(
        self,
        symbols: list[str],
        timeframe: str = "1m",
    ) -> AsyncIterator[CandleUpdate]:
        """Subscribe to 1-minute candles synthesized from the live trade stream.

        Kraken Futures has no WebSocket candle channel. Per-symbol
        REST/CCXT polling for the live wildcard would mean hundreds
        of REST calls per minute against the venue. This implementation
        folds every live WS ``trade`` message into a
        per-symbol-per-minute accumulator (see
        :class:`snapper.infrastructure.exchanges._trade_candle_builder.TradeCandleBuilder`)
        and emits the candle once the minute closes. ``trade_snapshot``
        replay batches are intentionally skipped before aggregation.
        Symbols with no trades in a minute simply have no candle row
        for that minute.

        Args:
            symbols: Native symbols (e.g. ``BTC-USD-PERP``). Advisory
                for the public interface; the builder emits a candle
                for every symbol whose trades it has actually seen.
            timeframe: Candle interval. Only ``"1m"`` is supported;
                anything else raises ``ValueError`` (use
                :meth:`get_ohlcv` for historical / multi-interval
                queries via the existing backfill paths).

        Returns:
            AsyncIterator yielding ``CandleUpdate`` for each completed
            1-minute bucket.

        Raises:
            ValueError: When ``timeframe`` is not ``"1m"``.
        """
        return self._subscribe_candles_impl(symbols, timeframe)

    async def _candle_aggregator(self) -> None:
        """Emit completed 1-minute candles roughly once per second.

        Wakes every second, asks :attr:`_candle_builder` for any
        bucket whose minute has finished, and routes each into
        :attr:`_candle_queue`.
        """
        while True:
            await asyncio.sleep(1.0)
            for candle in self._candle_builder.pop_completed(datetime.now(UTC)):
                enqueue_or_drop_oldest_candle(self._candle_queue, candle, "Candle")

    def subscribe_trades(self, symbols: list[str]) -> AsyncIterator[TradeUpdate]:
        """Subscribe to real-time trade updates via WebSocket.

        Args:
            symbols: Native symbols (e.g., ``BTC-USD-PERP``) — converted
                to Kraken Futures product IDs internally.

        Returns:
            AsyncIterator yielding TradeUpdate for each trade.
        """
        return self._subscribe_trades_impl(symbols)

    async def _subscribe_trades_impl(self, symbols: list[str]) -> AsyncIterator[TradeUpdate]:
        """Implement trade subscription via callback-to-queue bridge.

        Converts native symbols to Kraken Futures product IDs before subscribing.

        Cleanup unsubscribes ONLY when ``_ws_client`` still holds the client
        this generator subscribed on (see the ticker twin for rationale), and
        the unsubscribe send is bounded so cleanup cannot wedge on a
        socketless client.

        Args:
            symbols: Native symbols to subscribe.

        Yields:
            TradeUpdate for each execution.

        Raises:
            ConnectionError: If the WebSocket connection is lost.
        """
        await self._ensure_ws_connected()
        subscribed_client = self._ws_client
        if subscribed_client is None:
            raise RuntimeError(_PUBLIC_WS_NOT_CONNECTED_MSG)
        ws_symbols = [native_to_kraken_futures_ws(s) for s in symbols]
        await self._subscribe_in_chunks("trade", ws_symbols)
        logger.info(
            f"Subscribed to Kraken Futures trades: {len(symbols)} symbols (per-product mode)"
        )
        try:
            async for message in iter_ws_queue(self._trade_queue, self._public_ws_lost):
                yield message
            raise ConnectionError("Kraken Futures WS connection lost (trades)")
        finally:
            current = self._ws_client
            if current is not None and current is subscribed_client:
                try:
                    async with asyncio.timeout(_SDK_SEND_TIMEOUT_S):
                        await current.unsubscribe(feed="trade", products=ws_symbols)
                except Exception:
                    logger.debug("Failed to unsubscribe from trades on cleanup")
                if getattr(current, "exception_occur", False) and self._ws_client is current:
                    self._ws_client = None

    def subscribe_executions(self) -> AsyncIterator[ExecutionUpdate]:
        """Subscribe to real-time execution updates via authenticated WebSocket.

        Yields ExecutionUpdate from the ``fills`` private channel only.
        The ``open_orders`` channel is excluded because it carries
        cumulative order-state (not incremental fills).

        Returns:
            AsyncIterator yielding ExecutionUpdate for each fill event.

        Raises:
            RuntimeError: If API credentials are missing.
        """
        return self._subscribe_executions_impl()

    async def _subscribe_executions_impl(self) -> AsyncIterator[ExecutionUpdate]:
        """Implement execution subscription via authenticated WS.

        Subscribes to the ``fills`` private channel and yields parsed
        ExecutionUpdate objects for each individual fill.

        Yields:
            ExecutionUpdate for each fill event.

        Raises:
            RuntimeError: If credentials are missing or WS connection fails.
            ConnectionError: If the private WebSocket connection is lost.
        """
        await self._ensure_private_ws_connected()
        subscribed_client = self._private_ws_client
        if subscribed_client is None:
            raise RuntimeError("Private WebSocket client not connected")
        async with asyncio.timeout(_SDK_SEND_TIMEOUT_S):
            await subscribed_client.subscribe(feed="fills")
            await subscribed_client.subscribe(feed="account_log")
        logger.info("Subscribed to Kraken Futures private feeds: fills and account_log")
        try:
            while True:
                if self._private_ws_client and getattr(
                    self._private_ws_client, "exception_occur", False
                ):
                    raise ConnectionError("Kraken Futures private WS connection lost")
                try:
                    update = await asyncio.wait_for(
                        self._execution_queue.get(), timeout=_QUEUE_DRAIN_TIMEOUT
                    )
                    yield update
                except TimeoutError:
                    await asyncio.sleep(0.01)
        finally:
            current = self._private_ws_client
            if current is not None and current is subscribed_client:
                try:
                    async with asyncio.timeout(_SDK_SEND_TIMEOUT_S):
                        await current.unsubscribe(feed="fills")
                        await current.unsubscribe(feed="account_log")
                except Exception:
                    logger.debug("Failed to unsubscribe from private feeds on cleanup")
                if getattr(current, "exception_occur", False) and (
                    self._private_ws_client is current
                ):
                    self._private_ws_client = None

    def subscribe_instruments(self, **kwargs: Any) -> AsyncIterator[dict[str, Any]]:
        """Subscribe to instrument data via REST.

        Unlike Kraken Spot, Futures has no WS instrument feed.
        This fetches instruments once via REST and yields each.

        Returns:
            AsyncIterator yielding raw instrument dicts.
        """
        return self._subscribe_instruments_impl()

    async def _subscribe_instruments_impl(self) -> AsyncIterator[dict[str, Any]]:
        """Fetch instruments from REST and yield each as a dict.

        Yields:
            Raw instrument dict from Market.get_instruments().
        """
        if not self._market_client:
            self._market_client = Market(sandbox=self.sandbox)
        market_client = self._market_client
        self._record_rest_call()
        result = await self._dispatch_routed_rest(
            operation="get_instruments",
            kind="public_read",
            target=futures_sdk_proxy_target(market_client),
            sync_call=market_client.get_instruments,
        )
        instruments: list[dict[str, Any]] = result.get("instruments", [])
        for inst in instruments:
            yield inst

    def get_instruments_sync(self) -> list[dict[str, Any]]:
        """Fetch all instruments synchronously via REST.

        Returns:
            List of raw instrument dicts from Kraken Futures API.
        """
        if not self._market_client:
            self._market_client = Market(sandbox=self.sandbox)
        market_client = self._market_client
        result = route_kraken_rest_sync_call(
            exchange=str(self.exchange_name),
            operation="get_instruments_sync",
            kind="public_read",
            target=futures_sdk_proxy_target(market_client),
            proxy_lock=self._rest_egress_proxy_lock,
            sync_call=market_client.get_instruments,
        )
        return list(result.get("instruments", []))

    def get_parsed_instrument(self, data: dict[str, Any]) -> InstrumentPairDescriptor:
        """Parse a raw instrument dict into InstrumentPairDescriptor.

        Args:
            data: Raw instrument dict from Kraken Futures API.

        Returns:
            Parsed InstrumentPairDescriptor.
        """
        return parse_kraken_futures_instrument(data)
