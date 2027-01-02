"""Kraken cryptocurrency exchange client implementation.

This module provides KrakenExchangeClient, a full-featured client for
interacting with the Kraken exchange. It supports:

REST API Operations:
    - Market data: tickers, OHLCV candles
    - Order management: create, cancel, get orders
    - Account: balance inquiries

WebSocket Subscriptions:
    - Public: tickers, candles, trades, instruments
    - Private: executions (requires API credentials)

Features:
    - CCXT integration for standard operations
    - Native Kraken SDK for advanced features and fallbacks
    - Circuit breaker pattern for resilience
    - Automatic rate limit handling with exponential backoff
    - Symbol conversion between native, CCXT, and Kraken formats

The client maintains internal queues for each WebSocket channel to
decouple message reception from consumption, enabling async iteration
patterns for real-time data streaming.
"""

import asyncio
import contextlib
import inspect
import json
import math
import re
import threading
import time
from collections.abc import AsyncGenerator
from collections.abc import AsyncIterator
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Iterator
from collections.abc import Mapping
from collections.abc import Sequence
from contextlib import aclosing
from contextvars import ContextVar
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from decimal import InvalidOperation
from decimal import localcontext
from functools import cached_property
from functools import partial
from time import monotonic
from typing import Any
from typing import Final
from typing import Literal
from typing import cast

import ccxt
import requests
from ccxt.base.exchange import Exchange as CcxtExchange
from kraken.exceptions import KrakenDeadlineElapsedError
from kraken.spot import SpotWSClient
from kraken.spot import Trade
from kraken.spot import User
from loguru import logger
from pydantic import ValidationError

from snapper.config.settings import get_settings
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.live_wallet_risk import SETTLEMENT_CURRENCY
from snapper.core.live_wallet_risk import UNNAMED_WALLET_ASSET
from snapper.core.live_wallet_risk import WalletMarginSize
from snapper.core.live_wallet_risk import WalletOrderReport
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import WalletSpotTotals
from snapper.core.live_wallet_risk import WalletUnreadableOrder
from snapper.core.live_wallet_risk import WalletVenueOrder
from snapper.core.live_wallet_risk import WalletWorkingOrders
from snapper.core.live_wallet_risk import wallet_decimal
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeSideEnum
from snapper.data.repository import Repository
from snapper.infrastructure.exchanges._subscription_health import SubscriptionHealthTracker
from snapper.infrastructure.exchanges._subscription_health import _SymbolEntry
from snapper.infrastructure.exchanges._subscription_health import interval_to_label
from snapper.infrastructure.exchanges._subscription_health import label_to_interval
from snapper.infrastructure.exchanges._subscription_request import SubscriptionRequest
from snapper.infrastructure.exchanges._subscription_request import canonicalise_parameters
from snapper.infrastructure.exchanges._trade_candle_builder import TradeCandleBuilder
from snapper.infrastructure.exchanges._trade_candle_builder import stop_candle_producer
from snapper.infrastructure.exchanges._ws_queue import WS_QUEUE_WAKE
from snapper.infrastructure.exchanges._ws_queue import attach_connector_wake_hooks
from snapper.infrastructure.exchanges._ws_queue import dequeue_ws_queue
from snapper.infrastructure.exchanges._ws_queue import handoff_ws_queue
from snapper.infrastructure.exchanges._ws_queue import iter_ws_queue
from snapper.infrastructure.exchanges._ws_queue import wake_ws_queue
from snapper.infrastructure.exchanges.adapters.kraken import kraken_venue_time
from snapper.infrastructure.exchanges.adapters.kraken import parse_kraken_candle_list
from snapper.infrastructure.exchanges.adapters.kraken import parse_kraken_execution
from snapper.infrastructure.exchanges.adapters.kraken import parse_kraken_instrument
from snapper.infrastructure.exchanges.adapters.kraken import parse_kraken_ticker_list
from snapper.infrastructure.exchanges.adapters.kraken import parse_kraken_trade_list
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
from snapper.infrastructure.exchanges.contracts import InstrumentPairDescriptor
from snapper.infrastructure.exchanges.contracts import NativeBalanceEntry
from snapper.infrastructure.exchanges.contracts import OhlcvSnapshot
from snapper.infrastructure.exchanges.contracts import OpenPositionSnapshot
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.contracts import PrivateExecutionObservation
from snapper.infrastructure.exchanges.contracts import TickerSnapshot
from snapper.infrastructure.exchanges.contracts import TickerUpdate
from snapper.infrastructure.exchanges.contracts import TradeUpdate
from snapper.infrastructure.exchanges.contracts import VenueOrderFill
from snapper.infrastructure.exchanges.contracts import is_usable_venue_order_id
from snapper.infrastructure.exchanges.contracts import observed_quote_size
from snapper.infrastructure.exchanges.errors import AmbiguousOrderSubmitError
from snapper.infrastructure.exchanges.errors import CircuitBreakerOpenError
from snapper.infrastructure.exchanges.errors import KrakenOrderCredentialsError
from snapper.infrastructure.exchanges.errors import KrakenOrderValidationError
from snapper.infrastructure.exchanges.errors import OrderLimitPriceUnconfirmedError
from snapper.infrastructure.exchanges.errors import OrderNotionalWireBoundError
from snapper.infrastructure.exchanges.errors import RestPoolDispatchError
from snapper.infrastructure.exchanges.execution_observation_capture import (
    build_private_execution_observation,
)
from snapper.infrastructure.exchanges.execution_wire_receipts import (
    decode_private_execution_receipt,
)
from snapper.infrastructure.exchanges.execution_wire_receipts import (
    install_private_execution_wire_capture,
)
from snapper.infrastructure.exchanges.execution_wire_receipts import is_execution_control_message
from snapper.infrastructure.exchanges.kraken_call_counter import ACCOUNT_READING
from snapper.infrastructure.exchanges.kraken_call_counter import KrakenCallCounter
from snapper.infrastructure.exchanges.kraken_call_counter import call_limit
from snapper.infrastructure.exchanges.kraken_call_counter import is_call_limit_refusal
from snapper.infrastructure.exchanges.kraken_cancel_client import KRAKEN_CANCEL_READ_BACK_S
from snapper.infrastructure.exchanges.kraken_cancel_client import bounded_ccxt_cancel_method
from snapper.infrastructure.exchanges.kraken_cancel_client import bounded_spot_sdk_read_back
from snapper.infrastructure.exchanges.kraken_cancel_client import interpret_spot_cancel_send
from snapper.infrastructure.exchanges.kraken_cancel_client import run_bounded_spot_sdk_cancel
from snapper.infrastructure.exchanges.kraken_cancel_client import verify_spot_cancel_reply
from snapper.infrastructure.exchanges.kraken_closed_candles import ClosedCandleRequest
from snapper.infrastructure.exchanges.kraken_closed_candles import parse_closed_candles
from snapper.infrastructure.exchanges.kraken_cut_transport import CutEndpoint
from snapper.infrastructure.exchanges.kraken_cut_transport import read_cut_payload
from snapper.infrastructure.exchanges.kraken_execution_routes import spot_execution_route
from snapper.infrastructure.exchanges.kraken_instrument_feed import KrakenInstrumentFrame
from snapper.infrastructure.exchanges.kraken_instrument_feed import KrakenInstrumentInbox
from snapper.infrastructure.exchanges.kraken_instrument_feed import ScopedKrakenCatalogSnapshot
from snapper.infrastructure.exchanges.kraken_instrument_feed import parse_scoped_rest_catalog
from snapper.infrastructure.exchanges.kraken_instrument_feed import scoped_catalog_result
from snapper.infrastructure.exchanges.kraken_ledger import KrakenAccountReply
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerCursorPage
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerPage
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerPermissionMissingError
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerRequestTimeoutError
from snapper.infrastructure.exchanges.kraken_ledger import KrakenPrivateLookupOperation
from snapper.infrastructure.exchanges.kraken_ledger import KrakenTradeBalance
from snapper.infrastructure.exchanges.kraken_ledger import is_kraken_ledger_permission_error
from snapper.infrastructure.exchanges.kraken_ledger import parse_kraken_private_result
from snapper.infrastructure.exchanges.kraken_ledger import parse_ledger_cursor_token
from snapper.infrastructure.exchanges.kraken_ledger import parse_ledgers_cursor_payload
from snapper.infrastructure.exchanges.kraken_ledger import parse_ledgers_payload
from snapper.infrastructure.exchanges.kraken_ledger import parse_trade_balance_payload
from snapper.infrastructure.exchanges.kraken_ledger import read_kraken_order_fills
from snapper.infrastructure.exchanges.kraken_ledger import read_oneshot_quote_fee_evidence
from snapper.infrastructure.exchanges.kraken_rest_egress import KrakenRestOperationKind
from snapper.infrastructure.exchanges.kraken_rest_egress import RestProxyTarget
from snapper.infrastructure.exchanges.kraken_rest_egress import ccxt_proxy_target
from snapper.infrastructure.exchanges.kraken_rest_egress import route_kraken_rest_sync_call
from snapper.infrastructure.exchanges.kraken_rest_egress import spot_sdk_proxy_target
from snapper.infrastructure.exchanges.kraken_sdk_patches import apply_kraken_ws_teardown_hardening
from snapper.infrastructure.exchanges.kraken_sdk_patches import force_close_ws_client
from snapper.infrastructure.exchanges.kraken_sdk_patches import start_kraken_ws
from snapper.infrastructure.exchanges.schemas.kraken import KrakenExecutionSubscribeParamsSchema
from snapper.infrastructure.exchanges.schemas.kraken import KrakenExecutionSubscriptionAckSchema
from snapper.infrastructure.exchanges.schemas.kraken import KrakenInstrumentPairSchema
from snapper.infrastructure.exchanges.schemas.kraken import KrakenInstrumentSubscribeParamsSchema
from snapper.infrastructure.exchanges.schemas.kraken import KrakenOhlcSubscribeParamsSchema
from snapper.infrastructure.exchanges.schemas.kraken import KrakenOhlcSubscriptionAckSchema
from snapper.infrastructure.exchanges.schemas.kraken import KrakenTickerSubscribeParamsSchema
from snapper.infrastructure.exchanges.schemas.kraken import KrakenTickerSubscriptionAckSchema
from snapper.infrastructure.exchanges.schemas.kraken import KrakenTradeSubscribeParamsSchema
from snapper.infrastructure.exchanges.schemas.kraken import KrakenTradeSubscriptionAckSchema
from snapper.infrastructure.exchanges.trade_candle_stream import LostBars
from snapper.infrastructure.exchanges.trade_candle_stream import TradeCandleBreak
from snapper.infrastructure.exchanges.trade_candle_stream import TradeCandleBreakReason
from snapper.infrastructure.exchanges.trade_candle_stream import TradeCandleItem
from snapper.infrastructure.exchanges.trade_candle_stream import TradeCandleMark
from snapper.infrastructure.network.egress_context import egress_identity
from snapper.infrastructure.symbols.functions import ccxt_to_native
from snapper.infrastructure.symbols.functions import get_available_kraken_symbols
from snapper.infrastructure.symbols.functions import is_kraken_bitnomial_product
from snapper.infrastructure.symbols.functions import kraken_rest_to_native
from snapper.infrastructure.symbols.functions import kraken_websocket_to_native
from snapper.infrastructure.symbols.functions import native_to_ccxt
from snapper.infrastructure.symbols.functions import native_to_kraken_asset_class
from snapper.infrastructure.symbols.functions import native_to_kraken_rest
from snapper.infrastructure.symbols.functions import native_to_kraken_websocket

apply_kraken_ws_teardown_hardening()

_CREDENTIALS_REQUIRED_MSG = "API credentials required for trading"
_NATIVE_BALANCE_CREDENTIALS_MSG = "API credentials required for balance"
_NATIVE_POSITION_CREDENTIALS_MSG = "API credentials required for positions"
_LEDGER_CREDENTIALS_MSG = "API credentials required for ledger"
_LEDGER_READ_TIMEOUT_MS: Final = 10_000
_NATIVE_BALANCE_MALFORMED_ROW_MSG = (
    "Kraken spot balance currency row is not a mapping (malformed envelope)"
)
_NATIVE_POSITION_MALFORMED_ENVELOPE_MSG = "Kraken spot positions envelope is malformed"
_NATIVE_POSITION_MALFORMED_ROW_MSG = "Kraken spot position row is malformed"
_NATIVE_POSITION_PARTIAL_CLOSE_MSG = (
    "Kraken spot partially closed position is not faithfully interpretable: "
    "cost/value basis unverified"
)
_KRAKEN_NO_SEPARATE_UNREALIZED_FUNDING: Final[float] = 0.0
"""No separately venue-reported unrealized-funding component.

Kraken reports the margin rate in ``terms``, the next charge boundary in
``rollovertm``, and the opening fee in ``fee``. None is an accrued funding
amount, so this explicit zero means only that no separate component is present
in the position envelope. It does NOT mean the position has no carrying cost;
``net`` remains wholly represented as ``unrealized_pnl`` and no rollover amount
is estimated or prorated.
"""
_NATIVE_BALANCE_AGGREGATE_KEYS: Final = frozenset(
    {"free", "used", "total", "info", "timestamp", "datetime"}
)
_PRIVATE_REST_LOCK_WAIT_WARN_S: Final[float] = 5.0
_IN_PRIVATE_REST: Final[ContextVar[bool]] = ContextVar("kraken_in_private_rest", default=False)
_EXACT_TRADE_GROUP_READ: Final[ContextVar[bool]] = ContextVar(
    "kraken_exact_trade_group_read", default=False
)
_BUDGETED_LEDGER_READ: Final[ContextVar[bool]] = ContextVar(
    "kraken_budgeted_ledger_read",
    default=False,
)
"""Mark budgeted ledger reads for circuit-state isolation and, unless they queue, lock skipping."""
_QUEUED_LEDGER_READ: Final[ContextVar[bool]] = ContextVar(
    "kraken_queued_ledger_read",
    default=False,
)
"""Mark the budgeted reads an order decision waits for. They queue for the nonce lock."""
_ACCOUNT_READING: Final[ContextVar[bool]] = ContextVar(
    "kraken_account_reading",
    default=False,
)
"""Mark the reads that an order waits for at the wallet fence. They follow without a pause."""


@dataclass(slots=True)
class _LossReading:
    """Remaining points that one loss-guard bracket still needs below ``read_ceiling``."""

    remaining: int


_LOSS_READING: Final[ContextVar[_LossReading | None]] = ContextVar(
    "kraken_loss_reading",
    default=None,
)
"""Mark the reads of the live loss guard. They skip CCXT pauses and yield only to orders."""
_READ_AFTER_CANCEL: Final[str] = "fetch_order_after_cancel"
_CCXT_READ_COST: Final[int] = 3
_CCXT_LEDGERS_COST: Final[int] = 6
_OBSERVER_GUARD: Final[ContextVar[Callable[[], bool] | None]] = ContextVar(
    "kraken_observer_order_guard", default=None
)
_LEDGER_RETRY_CAN_SEND: Final[ContextVar[Callable[[], bool] | None]] = ContextVar(
    "kraken_ledger_retry_can_send", default=None
)
_BACKGROUND_READ: Final[ContextVar[bool]] = ContextVar(
    "kraken_background_read",
    default=False,
)
"""Mark periodic background reads that keep three counter points free for the loss guard."""


@contextlib.contextmanager
def background_private_reads() -> Iterator[None]:
    """Reserve three counter points below ``read_ceiling`` for the live loss guard.

    Periodic background readers opt in so their calls never consume the counter
    headroom between ``read_ceiling - ACCOUNT_READING`` and ``read_ceiling``.
    Unmarked callers keep ``read_ceiling``.

    Yields:
        Nothing.
    """
    token = _BACKGROUND_READ.set(True)
    try:
        yield
    finally:
        _BACKGROUND_READ.reset(token)


def _is_background_read() -> bool:
    """Return whether the active private read reserves counter room for the loss guard."""
    return (
        _BACKGROUND_READ.get()
        or _OBSERVER_GUARD.get() is not None
        or (_BUDGETED_LEDGER_READ.get() and not _QUEUED_LEDGER_READ.get())
    )


@contextlib.contextmanager
def loss_guard_reads(*, bracket: bool = False) -> Iterator[None]:
    """Run loss-guard reads without CCXT pauses and with a three-point opening reserve.

    A bracketed equity sample reserves :data:`ACCOUNT_READING` points below
    ``read_ceiling`` on its opening read so ``Balance``, ``TradeBalance`` and
    ``Balance`` follow each other in one go. Single reads such as the loss
    guard's ledger page or initial key lookup use ``read_ceiling`` without a
    pause as well.

    Args:
        bracket: Reserve three points for a bracketed equity sample.

    Yields:
        Nothing.
    """
    if _LOSS_READING.get() is not None and not bracket:
        yield
        return
    token = _LOSS_READING.set(_LossReading(ACCOUNT_READING if bracket else 1))
    try:
        yield
    finally:
        _LOSS_READING.reset(token)


@contextlib.contextmanager
def background_ledger_reads(order_changed: Callable[[], bool]) -> Iterator[None]:
    """Keep the observer's private calls interruptible and below trading priority.

    Only the account observer opts in. The order and loss sampler tasks retain
    their own read policies. The caller must bound the entire pass, including
    waits for an idle key, separately from the transport deadline.

    Args:
        order_changed: Sticky guard for any order started during this cycle.

    Yields:
        Nothing.
    """
    token = _OBSERVER_GUARD.set(order_changed)
    try:
        yield
    finally:
        _OBSERVER_GUARD.reset(token)


@contextlib.contextmanager
def ledger_retry_dispatch(can_send: Callable[[], bool]) -> Iterator[None]:
    """Apply the observation's synchronous dispatch guard to its single retry.

    Args:
        can_send: Check capture and pass time without performing I/O.

    Yields:
        Nothing.
    """
    token = _LEDGER_RETRY_CAN_SEND.set(can_send)
    try:
        yield
    finally:
        _LEDGER_RETRY_CAN_SEND.reset(token)


class PrivateRestBusyError(RuntimeError):
    """A budgeted private read skipped rather than queue for the nonce lock."""


def _check_observer_order() -> None:
    """Notice even an order that finished while the observer waited for its turn."""
    guard = _OBSERVER_GUARD.get()
    if guard is not None and guard():
        raise PrivateRestBusyError("Order interrupted Kraken ledger observation")


def _check_ledger_retry_window(can_send: Callable[[], bool]) -> None:
    """Skip a retry whose capture or pass can no longer admit a request."""
    if not can_send():
        raise PrivateRestBusyError("Kraken ledger retry dispatch cutoff reached")


def _equity_balance(payload: object) -> KrakenTradeBalance:
    """Keep unrelated optional liability evidence out of the EUR loss sampler."""
    result = parse_kraken_private_result(payload).copy()
    result.pop("cl", None)
    return parse_trade_balance_payload({"error": [], "result": result})


@dataclass(frozen=True, slots=True)
class _PrivateTurn:
    """What one private request waits for before it may take the nonce lock.

    Attributes:
        operation: Stable operation name for contention logs.
        points: What the request adds to Kraken's call counter.
        ceiling: Highest estimate of that counter right after it.
        paced: CCXT client whose pause the request keeps, if any.
        pause_ms: That pause, counted from the start of the client's last request.
    """

    operation: str
    points: int
    ceiling: float
    paced: CcxtExchange | None = None
    pause_ms: float = 0.0
    is_order: bool = False
    loss: _LossReading | None = None

    def pause_left(self) -> float:
        """Return how many seconds of the client's pause are left, at most the whole pause."""
        if self.paced is None:
            return 0.0
        passed_ms = _wall_clock_ms() - self.paced.lastRestRequestTimestamp
        return min(self.pause_ms, max(0.0, self.pause_ms - passed_ms)) / 1000


def _kraken_time_nonce() -> int:
    """Return the shared time-based nonce used by every Kraken CCXT signer."""
    return int(time.time() * 100_000_000)


def _kraken_native_txid(payload: dict[str, Any]) -> str:
    """Return the first native transaction id from a raw SDK payload.

    Only a string that is not blank counts as an id. Other values are never
    converted to text: ``str(None)`` would become ``"None"``, an id the venue
    never issued.

    Returns:
        The id as received, or ``""`` when the payload has no usable one.
    """
    txid = payload.get("txid")
    if isinstance(txid, list):
        txid = txid[0] if txid else None
    return txid if is_usable_venue_order_id(txid) else ""


_KRAKEN_ERROR: Final = re.compile(r"[EW][A-Z][A-Za-z]*:")
"""Start of every error that Kraken writes, for example ``EOrder:``."""


def _kraken_wrote_error(error: ccxt.ExchangeError) -> bool:
    """Report whether an unclassified ccxt error carries an error that Kraken itself wrote.

    ccxt puts Kraken's JSON answer behind the name of the exchange. For an
    unknown HTTP status, too many redirects or a broken TLS connection it
    names only the method and the URL.

    Args:
        error: Error of the bare type, which ccxt could not classify.

    Returns:
        True when the message holds a list with an error in Kraken's own form.
    """
    try:
        answer = json.loads(str(error).partition(" ")[2])
    except ValueError:
        return False
    errors = answer.get("error") if isinstance(answer, dict) else None
    return isinstance(errors, list) and any(
        isinstance(item, str) and _KRAKEN_ERROR.match(item) for item in errors
    )


_STOP_ORDER_TYPES = frozenset(
    {ExchangeOrderTypeEnum.STOP_LOSS, ExchangeOrderTypeEnum.STOP_LOSS_LIMIT}
)
_retry_sleep = asyncio.sleep
_turn_sleep = asyncio.sleep
_turn_timeout = asyncio.timeout


async def turn_sleep(seconds: float) -> None:
    """Pause through the Kraken pacing clock so virtual-time tests control waits.

    Args:
        seconds: Duration to wait in seconds.
    """
    await _turn_sleep(seconds)


def _wall_clock_ms() -> float:
    """Return the time on the clock that CCXT stamps its requests with."""
    return time.time() * 1000


def _require_stop_price(request: ExchangeOrderRequest) -> float:
    """Return the trigger price of a stop-typed request, or raise pre-send.

    Raising BEFORE any network call keeps the failure provably-not-placed,
    so the executor's definitive-reject branch is the correct disposition
    (#156). The executor's own gate makes this unreachable for outbox
    traffic; it defends direct client callers. A stop-loss-limit request
    must also carry its limit leg — silently submitting without it would
    either crash inside ccxt's price formatting or degrade the order on
    the native path, mirroring the futures client's pre-send gate.

    Raises:
        ValueError: When ``stop_price`` is missing, or a stop-loss-limit
            request carries no ``price``.
    """
    if request.stop_price is None:
        raise KrakenOrderValidationError(f"{request.type.value} order requires stop_price")
    if request.type is ExchangeOrderTypeEnum.STOP_LOSS_LIMIT and request.price is None:
        raise KrakenOrderValidationError("stop-loss-limit order requires price (the limit leg)")
    return float(request.stop_price)


def _validate_spot_reduce_only(request: ExchangeOrderRequest) -> None:
    """Refuse Kraken Spot cash orders that request reduce_only without leverage.

    Kraken Spot binds ``reduce_only`` to a leveraged margin position; a cash
    order (``leverage is None``) has no margin position for the venue to clamp
    against, and sending the flag risks an unclassified ``ccxt.ExchangeError``
    that parks the submit as ``UNKNOWN``. Raising ``ValueError`` before any
    network call keeps the failure provably-not-placed.

    Args:
        request: Order parameters about to be sent to Kraken Spot.

    Raises:
        ValueError: When ``reduce_only`` is True and ``leverage`` is None.
    """
    if request.reduce_only and request.leverage is None:
        raise KrakenOrderValidationError(
            f"Kraken spot order refused for {request.symbol}: "
            "reduce_only requires leverage (margin orders only)"
        )


_WS_CLIENT_CONNECTED_MSG = "WebSocket client should be connected"
_REPLAY_CLIENT_REPLACED_MSG = "WebSocket client replaced during subscription replay"
_CONNECT_OWNERSHIP_LOST_MSG = "WebSocket client replaced during connect"
_WS_CONNECT_TIMEOUT_S = 20.0
"""Upper bound on a WebSocket connect (``SpotWSClient.start``) so a connect that
never completes cannot wedge liveness recovery.

The python-kraken-sdk's ``start`` polls for the socket with a connect timeout
that never fires (``while (timeout := 0.0) < 10`` resets the counter every
iteration), so on a prolonged blackout — where the connector hits its reconnect
ceiling and exits without ever setting the socket — ``start`` loops forever.
Bounding it here turns that permanent hang into a timeout that tears the partial
client down and lets the recovery loop retry with a fresh client, which
reconnects once the network returns instead of requiring a process restart."""
_SDK_SEND_TIMEOUT_S = 5.0
"""Upper bound on a single private-channel SDK subscribe send.

A hung executions subscribe would otherwise wedge the generator BEFORE its
death-detection loop starts, making the death invisible to the executor-side
stream supervisor (the exact #144 wedge class, on the fills money path). On
timeout the subscribed client is closed (compare-and-clear) so the next
attempt rebuilds fresh instead of re-sending into the same dead socket.
Mirrors the Kraken Futures constant of the same name."""
_QUEUE_MAX_SIZE = 10_000
_TICK_QUEUE_MAX_SIZE = 50_000
"""Boot-time absorption budget for ticker and candle producer queues.

The Kraken Spot broker emits a wildcard replay/update burst in the
first 60 s after WS handshake — every subscribed pair on every
``ticker`` feed delivers its current snapshot, and every per-interval
``ohlc`` feed dumps its current bar plus seed history. The 2026-05-25
post-restart log review counted 34 drop-oldest WARN records on the
tick path; the 2026-05-26 follow-up (after the tick fix landed)
counted a 3 177-message candle drop burst in a single second once the
tick queue stopped being the bottleneck. The behaviour is correct
(bounded queue + drop-oldest is the right contract for a publisher
feeding live consumers) but the boot burst is a known transient that
the queue depth should absorb without dropping. ``trade``/
``instrument``/``execution`` queues remain at ``_QUEUE_MAX_SIZE``
(10 k) because no drops have been observed on those paths."""
_TRADE_SUBSCRIBE_CHUNK_SIZE = 100
_TRADE_SUBSCRIBE_CHUNK_DELAY_S = 0.1
_CANDLE_SUBSCRIBE_CHUNK_SIZE = 100
_CANDLE_SUBSCRIBE_CHUNK_DELAY_S = 0.1
_RESUBSCRIBE_CHUNK_DELAY_S = 0.5
"""Delay between cached subscription chunks when the app-level recovery
path rebuilds a fresh ``SpotWSClient`` and replays the subscription cache.

A freshly built client has an empty SDK subscription set, so the SDK's own
paced ``_recover_subscriptions`` cannot cover this rebuild path — the app
must replay. At the previous 5.0 s/chunk, replaying the Spot universe
(~39 cached chunks) took ~195 s, which the liveness-recovery path could
never complete inside its bounding window, leaving the feed permanently
dark after a multi-minute outage. 0.5 s/chunk replays the whole universe
in ~20 s while staying well under Kraken's per-connection subscribe
message-rate limit (the per-symbol chunk sends are themselves paced
``_TRADE_SUBSCRIBE_CHUNK_DELAY_S``/``_CANDLE_SUBSCRIBE_CHUNK_DELAY_S``)."""
_ALREADY_SUBSCRIBED_ERROR = "Already subscribed"
_UNKNOWN_SUBSCRIPTION_ERROR = "unknown subscription error"

_DROP_LOG_INTERVAL_S = 1.0
_drop_counters: dict[str, list[float]] = {}

_OHLC_DEPRECATED_TIMESTAMP_NOTICE: Final[str] = "timestamp is deprecated, use interval_begin"
"""Known Kraken WS deprecation notice for OHLC subscription ACKs.

Kraken v2 emits this in ``result.warnings`` on every OHLC subscribe — we
already parse ``interval_begin`` exclusively, so the notice is
informational and does not require operator action. Logged once per
process at INFO; subsequent occurrences are emitted at DEBUG. See
``snapper.infrastructure.exchanges.implementations.kraken
._handle_ohlc_subscription_ack``."""

_OHLC_NOTICES_LOGGED: set[str] = set()
"""Module-level set of OHLC ack warning strings already INFO-logged once.

Used by ``_log_ohlc_subscription_warning`` to deduplicate known
informational notices that Kraken emits on every subscribe. Mutating a
set in place does not require the ``global`` statement and keeps the
clean-signal-log behaviour without tripping Ruff's ``PLW0603`` lint
rule."""


def _subscription_ack_confirms(success: bool, error: str | None) -> bool:
    """Return whether a subscribe ACK confirms active server-side state.

    Args:
        success: ACK success flag.
        error: Optional ACK error string.

    Returns:
        True when the ACK is successful or reports an idempotent
        already-subscribed condition.
    """
    return success or error == _ALREADY_SUBSCRIBED_ERROR


def _read_venue_time(text: str | None) -> datetime | None:
    """Return a time that Kraken named, in UTC, or None if it is missing or unreadable."""
    try:
        moment = datetime.fromisoformat(text or "")
    except ValueError:
        return None
    return None if moment.tzinfo is None else moment.astimezone(UTC)


def _enqueue_or_drop_oldest(queue: asyncio.Queue[Any], item: Any, label: str) -> None:
    """Put item on queue, dropping the oldest if full.

    Matches the bounded-queue pattern already used by
    :py:mod:`~snapper.infrastructure.exchanges.implementations.kraken_futures`
    and
    :py:mod:`~snapper.infrastructure.exchanges.implementations.kraken_equities`.
    Drop-oldest is the safer default for market-data feeds: a slow
    consumer must never grow RSS without bound.

    Logs are rate-limited to one summary line per ``_DROP_LOG_INTERVAL_S``
    seconds per ``label`` — the previous per-drop ``logger.warning`` cost
    ~29 us each, which at sustained drop rates of hundreds per second
    became its own non-trivial fraction of the publisher hot path.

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


_CCXT_STATUS_MAP: Final[dict[str, ExchangeOrderStatusEnum]] = {
    "open": ExchangeOrderStatusEnum.OPEN,
    "closed": ExchangeOrderStatusEnum.CLOSED,
    "canceled": ExchangeOrderStatusEnum.CANCELED,
    "cancelled": ExchangeOrderStatusEnum.CANCELED,
    "expired": ExchangeOrderStatusEnum.EXPIRED,
    "pending": ExchangeOrderStatusEnum.PENDING,
}

_CCXT_SIDE_MAP: Final[dict[str, OrderSideEnum]] = {
    TradeSideEnum.BUY: OrderSideEnum.BUY,
    TradeSideEnum.SELL: OrderSideEnum.SELL,
}

_CCXT_TYPE_MAP: Final[dict[str, ExchangeOrderTypeEnum]] = {
    "market": ExchangeOrderTypeEnum.MARKET,
    "limit": ExchangeOrderTypeEnum.LIMIT,
    "stop": ExchangeOrderTypeEnum.STOP_LOSS,
    "stop-loss": ExchangeOrderTypeEnum.STOP_LOSS,
    "take-profit": ExchangeOrderTypeEnum.TAKE_PROFIT,
}

_TRIGGER_ORDER_TYPES: Final[frozenset[ExchangeOrderTypeEnum]] = frozenset(
    {
        ExchangeOrderTypeEnum.STOP_LOSS,
        ExchangeOrderTypeEnum.STOP_LOSS_LIMIT,
        ExchangeOrderTypeEnum.TAKE_PROFIT,
        ExchangeOrderTypeEnum.TAKE_PROFIT_LIMIT,
        ExchangeOrderTypeEnum.TRAILING_STOP,
        ExchangeOrderTypeEnum.TRAILING_STOP_LIMIT,
    }
)
"""Order types whose native ``descr.price`` is a TRIGGER, not a price.

For these, the executable limit leg lives in ``descr.price2`` (absent on
pure market-leg stops) — reading ``descr.price`` as a limit/fill price
would leak the trigger into snapshots.
"""


def _native_fee_currency(native_symbol: str, oflags: str) -> str | None:
    """Infer the fee currency of a native spot order from its oflags.

    Mirrors the vendored ccxt ``parse_order`` exactly: the currency is
    resolved ONLY when ``oflags`` explicitly carries ``fciq`` (quote) or
    ``fcib`` (base); otherwise it stays None and downstream fee
    accounting treats the snapshot as fee-less — the same behavior the
    CCXT-mapped path already has. The native symbol is ``BASE-QUOTE``.

    Args:
        native_symbol: Native symbol the order was placed on.
        oflags: Raw comma-delimited order flags from the payload.

    Returns:
        The fee currency code, or None when not explicitly flagged or
        the symbol shape is not BASE-QUOTE.
    """
    base, separator, quote = native_symbol.partition("-")
    if not separator or not base or not quote:
        return None
    if "fciq" in oflags:
        return quote
    if "fcib" in oflags:
        return base
    return None


def _resolve_ccxt_order_type(ccxt_order: dict[str, Any]) -> ExchangeOrderTypeEnum:
    """Resolve the wire order type of a fetched ccxt order.

    ccxt's unified ``type`` collapses Kraken stop orders to their BASE
    type (``parse_order_type`` maps raw ``stop-loss`` -> ``market`` and
    ``stop-loss-limit`` -> ``limit``), which would make an adopted or
    fetched protective stop indistinguishable from a plain order (#156).
    The raw Kraken ``ordertype`` survives under ``info.descr`` and its
    values coincide exactly with ``ExchangeOrderTypeEnum``, so it is
    preferred; the unified ``type`` via ``_CCXT_TYPE_MAP`` remains the
    fallback for payloads without a raw description.
    """
    info = ccxt_order.get("info")
    descr = info.get("descr") if isinstance(info, dict) else None
    raw = descr.get("ordertype") if isinstance(descr, dict) else None
    if isinstance(raw, str):
        try:
            return ExchangeOrderTypeEnum(raw)
        except ValueError:
            logger.warning(f"Unknown raw Kraken ordertype {raw!r}; falling back to unified type")
    return _CCXT_TYPE_MAP.get(ccxt_order.get("type", ""), ExchangeOrderTypeEnum.LIMIT)


def _resolve_ccxt_fill_price(ccxt_order: dict[str, Any]) -> float | None:
    """Resolve the snapshot price for a CCXT order.

    Prefers the explicit ``price`` (the limit price). When ``price`` is
    absent — the common case for market orders — falls back to the
    executed average (``average``, the venue's VWAP across fills), but
    only when the order has actually filled (``filled > 0``); an unfilled
    order with no price stays ``None``. This lets fill-gap reconciliation
    emit a corrective fill for filled market orders instead of skipping on
    a missing price. The venue's own VWAP is used directly — the price is
    never approximated from local ticks.

    Args:
        ccxt_order: Raw CCXT order dict (external SDK boundary).

    Returns:
        The resolved fill price, or ``None`` when neither a limit price
        nor an executed average is available for a filled order.
    """
    price = ccxt_order.get("price")
    if price:
        return float(price)
    return _resolve_ccxt_average_price(ccxt_order)


def _resolve_ccxt_average_price(ccxt_order: dict[str, Any]) -> float | None:
    """Return the venue's average over the fills of a CCXT order, once it has any."""
    average = ccxt_order.get("average")
    if not average:
        return None
    if float(ccxt_order.get("filled") or 0) <= 0:
        return None
    return float(average)


def _spot_market_native_symbol(market: Mapping[str, object]) -> str | None:
    """Resolve one loaded CCXT Kraken spot market entry to a native symbol.

    Args:
        market: Single market entry from ``ccxt.kraken.markets``.

    Returns:
        Native ``BASE-QUOTE`` symbol, or None when the market is non-spot or
        lacks usable symbol fields.
    """
    if market.get("spot") is not True or market.get("type") not in (None, "spot"):
        return None
    symbol = market.get("symbol")
    market_id = market.get("id")
    if isinstance(symbol, str) and ":" in symbol:
        return None
    if isinstance(market_id, str) and market_id:
        if ":" in market_id:
            return None
        with contextlib.suppress(ValueError):
            return kraken_rest_to_native(market_id)
    base = market.get("base")
    quote = market.get("quote")
    if isinstance(base, str) and base and isinstance(quote, str) and quote:
        return f"{base}-{quote}"
    return None


def _lookup_loaded_spot_market(
    markets: Mapping[object, object] | None,
    altname_map: Mapping[object, object] | None,
    pair: str,
) -> tuple[bool, str | None]:
    """Match an OpenOrders ``descr.pair`` against loaded CCXT spot metadata.

    Distinguishes an explicit catalog hit (including non-spot or malformed
    entries that must fail closed) from a cache miss so stale caches still
    consult ``kraken_rest_to_native``.

    Args:
        markets: Loaded ``ccxt.kraken.markets`` mapping, if populated.
        altname_map: Loaded ``ccxt.kraken.options["marketsByAltname"]`` map.
        pair: Kraken pair altname or AssetPairs id from ``OpenOrders``.

    Returns:
        ``(matched, native_symbol)`` where ``matched=False`` indicates a
        catalog miss that should fall through to symbol mapper lookup.
    """
    if markets is not None:
        for market in markets.values():
            if isinstance(market, Mapping) and pair in (market.get("id"), market.get("altname")):
                return True, _spot_market_native_symbol(market)
    if altname_map is not None:
        entry = altname_map.get(pair)
        if isinstance(entry, Mapping):
            return True, _spot_market_native_symbol(entry)
    return False, None


def _kraken_user_order_descr(payload: dict[str, Any]) -> dict[str, Any]:
    """Return the native Kraken order description mapping."""
    descr_raw = payload.get("descr")
    if isinstance(descr_raw, dict):
        return descr_raw
    return {}


def _mapping_nonneg_finite_float(mapping: dict[str, Any], key: str) -> float | None:
    """Return a non-negative finite float field value, or None when absent or invalid."""
    raw = mapping.get(key)
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, str):
        raw = raw.strip()
        if not raw:
            return None
    try:
        parsed = float(raw)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(parsed) or parsed < 0.0:
        return None
    return parsed


def _reported_float(value: float | None) -> float:
    """Return a parsed non-negative float or zero when absent."""
    return 0.0 if value is None else value


def _ccxt_order_fill_reported(
    ccxt_order: dict[str, Any],
    raw_amount: float | None,
    raw_filled: float | None,
    raw_remaining: float | None,
) -> bool:
    """Return whether a CCXT Kraken order carries raw venue quantity provenance.

    CCXT's ``safe_order`` can synthesize ``filled = 0.0`` and
    ``remaining = amount`` when Kraken's raw ``QueryOrders`` payload carries
    trade IDs alongside an absent, null, or blank ``vol_exec``. Require both
    explicit raw Kraken ``info.vol`` and ``info.vol_exec`` and agreement with
    the normalized CCXT quantities before treating the fill total as proven.
    """
    if raw_amount is None or raw_filled is None or raw_remaining is None:
        return False
    info = ccxt_order.get("info")
    if not isinstance(info, dict):
        return False
    info_amount = _mapping_nonneg_finite_float(info, "vol")
    info_filled = _mapping_nonneg_finite_float(info, "vol_exec")
    if info_amount is None or info_filled is None:
        return False
    return (
        math.isclose(raw_amount, info_amount)
        and math.isclose(raw_filled, info_filled)
        and math.isclose(raw_filled + raw_remaining, raw_amount)
    )


def _mapping_float_value(mapping: dict[str, Any], key: str) -> float:
    """Return a float field value, treating missing or blank values as zero."""
    value = mapping.get(key)
    if value:
        return float(value)
    return 0.0


def _mapping_optional_float_value(mapping: dict[str, Any], key: str) -> float | None:
    """Return an optional float field value."""
    value = mapping.get(key)
    if value:
        return float(value)
    return None


def _mapping_string_value(mapping: dict[str, Any], key: str) -> str:
    """Return a string field value, treating missing values as blank."""
    return str(mapping.get(key) or "")


def _resolve_kraken_user_order_type(raw_type: str) -> ExchangeOrderTypeEnum:
    """Resolve a native Kraken user-order type."""
    try:
        return ExchangeOrderTypeEnum(raw_type)
    except ValueError:
        logger.warning(f"Unknown raw Kraken ordertype {raw_type!r}; falling back to limit")
        return ExchangeOrderTypeEnum.LIMIT


def _resolve_kraken_user_limit_price(
    descr: dict[str, Any], order_type: ExchangeOrderTypeEnum
) -> float:
    """Resolve the executable limit price field for a native Kraken order."""
    price_key = "price2" if order_type in _TRIGGER_ORDER_TYPES else "price"
    return _mapping_float_value(descr, price_key)


def _resolve_native_order_price(
    limit_price: float, filled: float, average_price: float
) -> float | None:
    """Resolve the snapshot price for a native Kraken order."""
    if limit_price > 0:
        return limit_price
    if filled > 0 and average_price > 0:
        return average_price
    return None


def _resolve_kraken_user_order_timestamp(opentm: Any) -> float:
    """Resolve the snapshot timestamp for a native Kraken order."""
    if opentm:
        return float(opentm)
    return time.time()


def _resolve_kraken_user_fee_currency(
    native_symbol: str, oflags: str, fee: float | None
) -> str | None:
    """Resolve native Kraken fee currency when fee data is present."""
    if fee is None:
        return None
    return _native_fee_currency(native_symbol, oflags)


_WALLET_ACCOUNT_ID = re.compile(r"AA[A-Z0-9]{2}(?: [A-Z0-9]{4}){3}")
"""Shape of the internal IBAN that Kraken documents as the account of an API key."""

_WALLET_CURRENCY_CODE = re.compile(r"[^.\s]+(?:\.[^.\s]+)?")
"""Shape of a Kraken currency code with at most one non-empty suffix."""


def _is_finite_signed_balance(value: object) -> bool:
    """Return whether a raw Kraken balance parses to a finite signed Decimal."""
    if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
        return False
    try:
        return Decimal(str(value)).is_finite()
    except InvalidOperation:
        return False


_WALLET_ORDER_SETS: Final[tuple[tuple[KrakenPrivateLookupOperation, str], ...]] = (
    ("OpenOrders", "open"),
    ("ClosedOrders", "closed"),
)
"""Order sets in reading order, so an order that closes in between is still seen."""

_WALLET_WORKING_STATUSES = frozenset({"open", "pending"})
_WALLET_TERMINAL_STATUSES = frozenset({"closed", "canceled", "expired"})


def _kraken_deadline(value: datetime) -> str:
    """Format an AddOrder deadline as the whole-second RFC3339 value Kraken documents."""
    return value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _wallet_order_leverage(value: object) -> int | None:
    """Require Kraken's explicit spot or whole-ratio margin leverage field."""
    if value == "none":
        return None
    if not isinstance(value, str):
        raise ValueError("Missing Kraken working-order leverage")
    numerator, _, denominator = value.partition(":")
    if not numerator.isdecimal() or denominator != "1" or int(numerator) < 2:
        raise ValueError("Unsupported Kraken working-order leverage")
    return int(numerator)


def _strict_native_balance_field(currency: str, data: dict[str, Any], field: str) -> float:
    """Extract one required finite native-balance sub-field, or raise.

    The account-truth reader (:meth:`KrakenExchangeClient.read_native_balances`)
    must never invent a value: unlike ``get_balance`` (which coerces a missing
    sub-field to ``0`` for the order-reconciliation plane), a missing or
    non-finite ``total``/``free``/``used`` here is a corrupt venue envelope and
    is rejected loudly so a fabricated split can never read as authoritative.

    Args:
        currency: Currency code the sub-field belongs to, for diagnostics.
        data: Per-currency balance mapping from ccxt ``fetch_balance``.
        field: Sub-field name to read (``total``, ``free`` or ``used``).

    Returns:
        The finite float value of the requested sub-field.

    Raises:
        ValueError: When the sub-field is absent or not finite.
    """
    if field not in data:
        raise ValueError(f"Kraken native balance for {currency} is missing '{field}'")
    value = float(data[field])
    if not math.isfinite(value):
        raise ValueError(f"Kraken native balance for {currency} has non-finite '{field}'")
    return value


def _raw_native_balance_decimal(data: dict[str, Any], field: str) -> str | None:
    """Return one venue decimal string without coercing other values."""
    value = data.get(field)
    return value if isinstance(value, str) else None


def _parse_native_balance_entry(currency: object, data: object) -> NativeBalanceEntry:
    """Validate and project one faithful Kraken native balance row."""
    if not isinstance(currency, str) or not currency:
        raise ValueError(_NATIVE_BALANCE_MALFORMED_ROW_MSG)
    if not isinstance(data, dict):
        raise ValueError(_NATIVE_BALANCE_MALFORMED_ROW_MSG)
    decimal_fields = {
        field: _raw_native_balance_decimal(data, field) for field in ("total", "free", "used")
    }
    provenance = (
        "venue_raw"
        if any(value is not None for value in decimal_fields.values())
        else "legacy_float"
    )
    return NativeBalanceEntry(
        currency=currency,
        total=_strict_native_balance_field(currency, data, "total"),
        free=_strict_native_balance_field(currency, data, "free"),
        used=_strict_native_balance_field(currency, data, "used"),
        total_decimal=decimal_fields["total"],
        free_decimal=decimal_fields["free"],
        used_decimal=decimal_fields["used"],
        numeric_provenance=provenance,
    )


def _strict_native_position_number(data: dict[str, object], field: str) -> float:
    """Extract one required finite Kraken position number, or raise."""
    if field not in data:
        raise ValueError(f"Kraken spot position is missing '{field}'")
    raw_value = data[field]
    if isinstance(raw_value, bool) or not isinstance(raw_value, (str, int, float)):
        raise ValueError(f"Kraken spot position has invalid '{field}'")
    try:
        value = float(raw_value)
    except (OverflowError, ValueError) as exc:
        raise ValueError(f"Kraken spot position has invalid '{field}'") from exc
    if not math.isfinite(value):
        raise ValueError(f"Kraken spot position has non-finite '{field}'")
    return value


def _native_position_side(data: dict[str, object]) -> OrderSideEnum:
    """Map Kraken's raw buy/sell position direction without ccxt coercion."""
    side = data.get("type")
    if side == "buy":
        return OrderSideEnum.BUY
    if side == "sell":
        return OrderSideEnum.SELL
    raise ValueError("Kraken spot position has missing or unknown 'type'")


def _parse_native_position_entry(position: object, observed_at: datetime) -> OpenPositionSnapshot:
    """Validate and project one unambiguously priced ccxt Kraken position.

    A row with ``vol_closed == 0`` has one shared notional basis: ``vol`` is
    both the live size and the denominator for ``cost`` and ``value``. Kraken's
    partial-close semantics have not been measured: no real partially closed
    Kraken margin position has been observed. For ``vol_closed > 0``, either
    ``cost`` may retain the original ``vol`` basis while ``value`` covers only
    ``vol - vol_closed``, or both values may scale to the remaining position.
    Those readings produce different entry prices, so the parser refuses every
    partially closed row.

    The restriction can be lifted only after capturing a real
    ``OpenPositions`` payload with ``vol_closed > 0`` and measuring whether
    ``net`` matches ``value - cost`` for a long or ``cost - value`` for a short
    within fee tolerance. That experiment establishes the field basis; this
    parser deliberately does not approximate it with a runtime tolerance check
    because ``net`` may itself be net of fees.

    Args:
        position: One raw ccxt position containing retained Kraken ``info``.
        observed_at: Acquisition time shared by the position-book snapshot.

    Returns:
        A faithful native snapshot for an unambiguously unclosed position.

    Raises:
        ValueError: When the row is malformed, partially closed, or cannot be
            mapped without fabricating account truth.
    """
    if not isinstance(position, dict):
        raise ValueError(_NATIVE_POSITION_MALFORMED_ROW_MSG)
    row = cast(dict[str, object], position)
    symbol = row.get("symbol")
    raw_info = row.get("info")
    if not isinstance(symbol, str) or not symbol.strip() or not isinstance(raw_info, dict):
        raise ValueError(_NATIVE_POSITION_MALFORMED_ROW_MSG)
    info = cast(dict[str, object], raw_info)
    pair = info.get("pair")
    if not isinstance(pair, str) or not pair.strip():
        raise ValueError(_NATIVE_POSITION_MALFORMED_ROW_MSG)
    opening_size = _strict_native_position_number(info, "vol")
    closed_size = _strict_native_position_number(info, "vol_closed")
    if opening_size <= 0:
        raise ValueError("Kraken spot position has non-positive 'vol'")
    if closed_size < 0 or closed_size >= opening_size:
        raise ValueError("Kraken spot position has invalid 'vol_closed'")
    if closed_size > 0:
        raise ValueError(_NATIVE_POSITION_PARTIAL_CLOSE_MSG)
    position_size = opening_size
    cost = _strict_native_position_number(info, "cost")
    value = _strict_native_position_number(info, "value")
    price_denominator = position_size
    entry_price = cost / price_denominator
    mark_price = value / price_denominator
    if not math.isfinite(entry_price) or entry_price <= 0:
        raise ValueError("Kraken spot position has invalid derived entry price")
    if not math.isfinite(mark_price) or mark_price < 0:
        raise ValueError("Kraken spot position has invalid derived mark price")
    unrealized_pnl = _strict_native_position_number(info, "net")
    side = _native_position_side(info)
    native_symbol = ccxt_to_native(symbol)
    return OpenPositionSnapshot(
        symbol=native_symbol,
        side=side,
        size=position_size,
        entry_price=entry_price,
        mark_price=mark_price,
        unrealized_pnl=unrealized_pnl,
        unrealized_funding=_KRAKEN_NO_SEPARATE_UNREALIZED_FUNDING,
        timestamp=observed_at,
        vol_closed=closed_size,
        fee=_optional_position_text(info, "fee"),
        rollovertm=_optional_position_text(info, "rollovertm"),
    )


def _optional_position_text(info: dict[str, object], field: str) -> str | None:
    """Retain textual or numeric Kraken position evidence.

    Args:
        info: Raw OpenPositions object.
        field: Venue field name such as ``fee`` or ``rollovertm``.

    Returns:
        The original string or a finite number rendered as text. Absent, blank,
        boolean, and nonfinite fields return ``None``.
    """
    value = info.get(field)
    if isinstance(value, int | float) and not isinstance(value, bool) and math.isfinite(value):
        return str(value)
    if not isinstance(value, str) or not value.strip():
        return None
    return value


_TRADE_RETRY_ID_BASE = 1_000_000_000
"""Single-symbol trade retries use their own increasing IDs across WS replacements."""


@dataclass(frozen=True, slots=True)
class _TradeRetry:
    """One outstanding Spot trade request and the evidence it could restore."""

    socket: SpotWSClient
    entry: _SymbolEntry
    previous_start: float | None
    request_id: int | None = None
    requested_at: float | None = None


class KrakenExchangeClient(ExchangeClientBase):
    """Kraken exchange client with REST and WebSocket support.

    This client provides comprehensive access to the Kraken cryptocurrency
    exchange, combining CCXT for standard operations with the native Kraken
    SDK for advanced features like WebSocket trading.

    The client implements circuit breaker pattern to handle API failures
    gracefully and automatic retry with exponential backoff for rate limits.

    Attributes:
        settings: Application settings instance.
        api_key: Kraken API key for authenticated requests.
        api_secret: Kraken API secret for request signing.
        sandbox: Whether to use sandbox/demo environment.
    """

    _last_trade_retry_id = _TRADE_RETRY_ID_BASE
    _trade_candle_stream_owner: object | None = None
    _quote_funding_capture_enabled: bool = False
    balance_capability: CapabilityStatus = CapabilityStatus.SUPPORTED
    position_observation_capability: CapabilityStatus = CapabilityStatus.SUPPORTED
    """Observe unambiguous Kraken margin positions and fail closed otherwise."""
    position_capability: CapabilityStatus = CapabilityStatus.NOT_APPLICABLE
    """The current spot reconciliation method does not account for margin.

    This policy declaration deliberately disagrees with
    :attr:`position_observation_capability`: the account observer can see the
    evidence, while cash-only spot reconciliation remains fail-closed around it.
    """

    _trade_candle_fold_since: float | None = None
    """Monotonic start of the current trade builder, or None before the first."""

    _private_rest_started: float = 0.0
    """Event loop time when the current request took the nonce lock."""

    _private_rest_waiters: int = 0
    """Private requests queued directly on the nonce lock."""

    _order_turn_waiters: int = 0
    """Orders and order account readings waiting for counter room."""

    _room_rest_waiters: int = 0
    """Non-order, non-reconciliation readers waiting for counter room or a CCXT pause."""

    def __init__(
        self,
        api_key: str | None = None,
        api_secret: str | None = None,
        sandbox: bool = False,
        enable_rate_limit: bool = True,
        repository: Repository | None = None,
    ) -> None:
        """Initialize Kraken exchange client.

        Args:
            api_key: Kraken API key. Required for trading and private data.
            api_secret: Kraken API secret. Required for trading and private data.
            sandbox: Use sandbox environment for testing (default: False).
            enable_rate_limit: Enable automatic rate limiting (default: True).
            repository: Database repository for order/execution logging.
        """
        if sandbox:
            raise ValueError("Kraken Spot demo routing is not supported")
        super().__init__(repository=repository, exchange_name=ExchangeEnum.KRAKEN)
        install_private_execution_wire_capture()
        self._health_tracker: SubscriptionHealthTracker = SubscriptionHealthTracker(
            dark_recovery_channels=frozenset({"ticker", "trade"})
        )
        self.settings = get_settings()
        self.api_key = api_key
        self.api_secret = api_secret
        self.sandbox = sandbox
        self._ccxt_kwargs = with_stdlib_ccxt_json(
            {
                "apiKey": api_key,
                "secret": api_secret,
                "sandbox": sandbox,
                "enableRateLimit": enable_rate_limit,
                "timeout": 30000,
                "rateLimit": 1000,
            }
        )
        self._ccxt_client = cast(Any, ccxt.kraken)(dict(self._ccxt_kwargs))
        self._ledger_ccxt_client: ccxt.kraken | None = None
        self._wallet_account_id: str | None = None
        self._ws_client: SpotWSClient | None = None
        self._ws_connect_lock: asyncio.Lock = asyncio.Lock()
        self._private_rest_lock: asyncio.Lock = asyncio.Lock()
        self._call_counter = KrakenCallCounter(call_limit(None))
        self._private_rest_holder: str | None = None
        self._ws_connected = False
        self._trade_client: Trade | None = None
        self._user_client: User | None = None
        self._tick_queue: asyncio.Queue[TickerUpdate] = asyncio.Queue(maxsize=_TICK_QUEUE_MAX_SIZE)
        self._candle_queues: dict[int, asyncio.Queue[CandleUpdate]] = {}
        self._trade_queue: asyncio.Queue[TradeUpdate] = asyncio.Queue(maxsize=_QUEUE_MAX_SIZE)
        self._trade_built_candle_builder: TradeCandleBuilder = TradeCandleBuilder(
            interval_seconds=60
        )
        self._trade_built_candle_queue: asyncio.Queue[CandleUpdate | TradeCandleMark] = (
            asyncio.Queue(maxsize=_TICK_QUEUE_MAX_SIZE)
        )
        self._trade_built_candle_aggregator_task: asyncio.Task[None] | None = None
        self._trade_built_candles_enabled: bool = False
        self._trade_candle_generation: int = 0
        self._trade_candle_marked_through: datetime | None = None
        self._trade_candle_popped_through: datetime | None = None
        self._trade_candle_overflow: LostBars | None = None
        self._trade_candle_pending_break: TradeCandleBreak | None = None
        self._trade_candle_reset_listener: Callable[[TradeCandleBreak], None] | None = None
        self._trade_candle_last_tick_at: datetime | None = None
        self._trade_candle_overflows: int = 0
        self._trade_candle_discards: int = 0
        self._trade_candle_lost_bars: int = 0
        self._trade_candle_producer_restarts: int = 0
        self._execution_queue: asyncio.Queue[ExecutionUpdate] = asyncio.Queue(
            maxsize=_QUEUE_MAX_SIZE
        )
        self._raw_instrument_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(
            maxsize=_QUEUE_MAX_SIZE
        )
        self._instrument_queue: asyncio.Queue[InstrumentPairDescriptor] = asyncio.Queue(
            maxsize=_QUEUE_MAX_SIZE
        )
        self._raw_ticker_capture: dict[str, dict[str, Any]] | None = None
        self._subscription_cache: dict[tuple[str, frozenset[str], str], SubscriptionRequest] = {}
        self._circuit_failures = 0
        self._circuit_open_until = 0.0
        self._max_failures = 5
        self._circuit_timeout = 60.0
        self._rest_egress_proxy_lock = threading.RLock()

    def get_ccxt_client(self) -> Any:
        """Get the underlying CCXT client instance.

        Returns:
            The CCXT Kraken client for direct access to CCXT methods.
        """
        return self._ccxt_client

    def _get_ledger_ccxt_client(self) -> ccxt.kraken:
        """Build the dedicated short-timeout CCXT ledger client on first use.

        Constructor options mirror the main client except for the 10-second
        socket timeout and the pause between requests. CCXT would sleep that
        pause inside the nonce lock, so :meth:`_enter_private_rest` keeps it
        instead. Both clients use the same nonce function and private REST lock;
        egress scopes proxies on this client's own session.
        """
        client = self._ledger_ccxt_client
        if client is not None:
            return client
        kwargs = dict(self._ccxt_kwargs)
        kwargs["timeout"] = _LEDGER_READ_TIMEOUT_MS
        kwargs["enableRateLimit"] = False
        kwargs["on_json_response"] = self._decode_ledger_json
        client = ccxt.kraken(kwargs)
        client.nonce = _kraken_time_nonce
        self._ledger_ccxt_client = client
        return client

    @staticmethod
    def _decode_ledger_json(payload: str) -> object:
        """Preserve native fractional timestamps for the scoped trade-group proof."""
        if _EXACT_TRADE_GROUP_READ.get():
            return decode_private_execution_receipt(payload)
        return json.loads(payload)

    def _close_ledger_ccxt_session(self) -> None:
        """Close the dedicated ledger session when that lazy client exists."""
        if self._ledger_ccxt_client is not None:
            self._ledger_ccxt_client.session.close()

    def private_rest_busy(self) -> bool:
        """Return whether a higher-priority private REST caller owns or needs the connection.

        For the live loss guard, only a held nonce lock, a caller queued on the
        lock itself, or a waiting order or order account reading counts as busy.
        Readers waiting for counter room or for their CCXT pause do not count
        there, while for :data:`_OBSERVER_GUARD` reconciliation they do.

        Returns:
            True while the caller must yield the private REST connection.
        """
        if _OBSERVER_GUARD.get() is not None:
            return self._observer_should_yield()
        return self._order_rest_busy()

    def _order_rest_busy(self) -> bool:
        """Return whether the lock is held, queued on, or awaited by an order."""
        return (
            self._private_rest_lock.locked()
            or self._private_rest_waiters > 0
            or self._order_turn_waiters > 0
        )

    def _observer_should_yield(self) -> bool:
        """Return whether any order, lock waiter, or room/pause waiter is active."""
        return self._order_rest_busy() or self._room_rest_waiters > 0

    @contextlib.contextmanager
    def account_reading(self) -> Iterator[None]:
        """Let the reads of one account reading for an order follow each other at once.

        Kraken allows short bursts, so these reads skip the pause that every
        other read keeps. They may also use the room in Kraken's call counter
        that the other reads leave free for them. Use it for the reading under
        the wallet fence only, because an order waits behind that fence.

        Yields:
            Nothing.
        """
        token = _ACCOUNT_READING.set(True)
        try:
            yield
        finally:
            _ACCOUNT_READING.reset(token)

    async def wait_for_account_reading(self) -> None:
        """Wait until a background account reading leaves room for the loss guard and an order.

        Call it before taking the wallet fence. An order that arrives during
        the reading waits for the fence, and then needs its own room. The loss
        guard does not stand back during this wait; background reconciliation
        does.
        """
        while delay := self._seconds_until_background_reading():
            await self._wait_for_room(_turn_sleep(delay))

    def has_room_for_account_reading(self) -> bool:
        """Tell whether the room of :meth:`wait_for_account_reading` is still there.

        Ask this under the wallet fence. An order that was ahead in the queue
        for the fence, or another read, may have used some of the room. If the
        background reading took the rest, the loss guard or the next order
        would have to wait.

        Returns:
            Whether a background account reading still leaves room for the loss guard and an order.
        """
        return not self._seconds_until_background_reading()

    def _seconds_until_background_reading(self) -> float:
        """Return how long a background account reading has to wait for room.

        It needs room for its own reads below ``read_ceiling``, so that the
        points above it stay free for the next order. The first one of a client
        also asks which account its key belongs to.
        """
        own = ACCOUNT_READING if self._wallet_account_id else ACCOUNT_READING + 1
        counter = self._call_counter
        return counter.seconds_until_room(own, counter.limit.read_ceiling)

    def use_api_level(self, level: str | None) -> None:
        """Count private requests by the limits of the account's confirmed Kraken level.

        Args:
            level: The level, or None while nobody has confirmed one.
        """
        self._call_counter = KrakenCallCounter(call_limit(level))

    def execution_api_route(self) -> ExecutionApiRoute | None:
        """Prove the actual production read/write and constructed WebSocket endpoints.

        Returns:
            The supported actual route, absent when any selected SDK endpoint disagrees.
        """
        return spot_execution_route(
            self._ccxt_client, (self._trade_client, self._user_client), self._ws_client
        )

    async def _dispatch_routed_rest[ResultT](
        self,
        *,
        operation: str,
        kind: KrakenRestOperationKind,
        target: RestProxyTarget,
        sync_call: Callable[[], ResultT],
    ) -> ResultT:
        """Dispatch a blocking Kraken REST call through the egress router.

        The route helper runs inside the REST worker thread so mutable
        CCXT/SDK proxy state is scoped around the actual blocking HTTP
        send, not around an ``await`` in the event loop. Classified
        synchronous ``_with_retry`` calls and direct native order creation
        and cancellation all share this private locking path.

        Args:
            operation: Stable operation name for egress identity.
            kind: Public/private/idempotency classification.
            target: REST client whose proxy state should be scoped.
            sync_call: Blocking SDK call to execute.

        Returns:
            Result returned by ``sync_call``.
        """

        def routed_call() -> ResultT:
            return route_kraken_rest_sync_call(
                exchange=str(self.exchange_name),
                operation=operation,
                kind=kind,
                target=target,
                proxy_lock=self._rest_egress_proxy_lock,
                sync_call=sync_call,
            )

        if kind == "public_read":
            return await self._dispatch_blocking(routed_call)
        return await self._run_private_rest(
            lambda: self._dispatch_blocking(routed_call),
            turn=self._private_turn(operation, kind, target),
        )

    def _private_turn(
        self,
        operation: str,
        kind: KrakenRestOperationKind | None = None,
        target: RestProxyTarget | None = None,
    ) -> _PrivateTurn:
        """Work out what one private request has to wait for.

        Orders and cancels wait for nothing but the lock. Reads for an order
        under :meth:`account_reading` and reads for the live loss guard under
        :func:`loss_guard_reads` skip CCXT pauses too, and so does the read that
        checks a cancel, because an exit can wait behind it. Reads explicitly marked
        as background use ``read_ceiling - ACCOUNT_READING`` so three points
        stay free for the loss guard; every unmarked read keeps ``read_ceiling``.

        Args:
            operation: Stable operation name.
            kind: Routing classification, if the call has one.
            target: External client of the call, if it is known.

        Returns:
            Counter points, their ceiling and the pause of this request.
        """
        limit = self._call_counter.limit
        if kind == "private_mutation":
            return _PrivateTurn(operation, 0, limit.order_ceiling, is_order=True)
        points = limit.points(operation)
        if _ACCOUNT_READING.get():
            return _PrivateTurn(operation, points, limit.order_ceiling, is_order=True)
        loss = _LOSS_READING.get()
        if loss is not None:
            reserve = max(0, loss.remaining - 1)
            return _PrivateTurn(operation, points, limit.read_ceiling - reserve, loss=loss)
        if _is_background_read():
            ceiling = limit.read_ceiling - ACCOUNT_READING - int(operation == "cut:GetApiKeyInfo")
        else:
            ceiling = limit.read_ceiling
        client = None if target is None else target.client
        if (
            operation == _READ_AFTER_CANCEL
            or not isinstance(client, CcxtExchange)
            or not self._ccxt_kwargs["enableRateLimit"]
        ):
            return _PrivateTurn(operation, points, ceiling)
        cost = _CCXT_LEDGERS_COST if operation == "privatePostLedgers" else _CCXT_READ_COST
        pause_ms = client.rateLimit * cost
        return _PrivateTurn(operation, points, ceiling, client, pause_ms)

    async def connect(self) -> None:
        """Establish REST connection to Kraken exchange.

        Loads markets and configures nonce generation for authenticated
        requests. Resets circuit breaker state on successful connection.
        Reopens the bounded REST pool first (same-instance reconnects)
        and on ANY failure — including cancellation — shuts the pool
        back down AND closes the ccxt REST session, because manual
        ``connect()`` callers (publisher start, symbol updaters,
        snapshot utilities) have no ``__aexit__``/stop path that would
        release either resource after a failed connect. A later
        ``connect()`` on the same instance still works: requests
        recreates a closed session's connection pools lazily.

        Raises:
            Exception: If connection or market loading fails.
        """
        self._reopen_rest_pool()
        try:
            self._ccxt_client.nonce = _kraken_time_nonce
            await load_market_catalog(
                lambda: self._with_retry(
                    self._ccxt_client.load_markets,
                    egress_kind="public_read",
                    egress_operation="load_markets",
                    egress_target=ccxt_proxy_target(self._ccxt_client),
                )
            )
            logger.info("Kraken REST connection established")
            self._circuit_failures = 0
            self._circuit_open_until = 0.0
        except BaseException as e:
            self._shutdown_rest_pool()
            with contextlib.suppress(Exception):
                if self._ccxt_client and hasattr(self._ccxt_client, "session"):
                    self._ccxt_client.session.close()
            with contextlib.suppress(Exception):
                self._close_ledger_ccxt_session()
            logger.error(f"Failed to connect to Kraken: {e}")
            raise

    _WS_CLOSE_TIMEOUT_SECONDS = 10.0

    async def _close_ws_client(self) -> None:
        """Close WebSocket client with timeout protection.

        Closes whenever a client object exists, regardless of the
        ``_ws_connected`` flag. The flag is left ``False`` when a recovery
        attempt is cancelled mid subscription-replay (the success line that
        sets it is never reached); gating ``close()`` on the flag therefore
        leaked the SDK client, its background run task, and its aiohttp
        session on every cancelled recovery, accumulating orphaned
        reconnecting clients that competed for the same egress route and
        provoked rate-limit cascades. Closing by object existence tears the
        prior client down cleanly before a new one is built.

        The slot clear is compare-and-clear: this close may race a concurrent
        ``_ensure_ws_connected`` that already installed a NEWER client, and
        unconditionally nulling the slot would detach that live client
        (callback still attached, no owner). The ``_ws_connected`` flag write
        is owner-gated for the same reason: an unconditional ``False`` from a
        loser of that race would stamp the freshly built connection as
        disconnected after the winner already set it ``True``.

        Ensures the process does not hang indefinitely when the Kraken
        SDK fails to close the connection or its underlying aiohttp
        session in a timely manner. When the bounded ``close()`` times out
        or raises, :func:`force_close_ws_client` finishes the teardown
        explicitly — cancelling the connector run tasks and closing the
        aiohttp session the SDK's interrupted ``close()`` left open (#143).
        """
        client = self._ws_client
        if not client:
            return
        self._reset_trade_candle_epoch_for_feed_break()
        was_connected = self._ws_connected
        try:
            async with asyncio.timeout(self._WS_CLOSE_TIMEOUT_SECONDS):
                await client.close()
        except TimeoutError:
            logger.warning("WebSocket close timed out - forcing cleanup")
            await force_close_ws_client(client)
        except Exception as exc:
            logger.warning(f"WebSocket close failed - forcing cleanup: {exc!r}")
            await force_close_ws_client(client)
        finally:
            if self._ws_client is client:
                self._reset_trade_candle_epoch_for_feed_break()
                self._ws_client = None
                self._ws_connected = False
                if was_connected:
                    logger.info("Kraken WebSocket disconnected")
            self._wake_public_ws_queues()

    def _wake_trade_built_candle_queue(self) -> None:
        """Wake an active trade-built candle stream consumer after a feed break."""
        if getattr(self, "_trade_candle_stream_owner", None) is not None:
            wake_ws_queue(self._trade_built_candle_queue)

    def _wake_public_ws_queues(self) -> None:
        """Wake public market-data queue consumers on disconnect or socket close."""
        for attr in ("_tick_queue", "_trade_queue"):
            queue = getattr(self, attr, None)
            if queue is not None:
                wake_ws_queue(queue)
        self._wake_trade_built_candle_queue()
        candle_queues = getattr(self, "_candle_queues", None)
        if candle_queues is not None:
            for candle_queue in candle_queues.values():
                wake_ws_queue(candle_queue)

    async def disconnect_websocket(self) -> None:
        """Close WebSocket connection without disconnecting REST client."""
        await self._close_ws_client()

    async def disconnect(self) -> None:
        """Disconnect from Kraken exchange.

        Closes both WebSocket and REST client sessions, then shuts down
        the bounded REST thread pool (idempotent; a later ``connect()``
        on the same instance rebuilds it).
        """
        try:
            await self._close_ws_client()
            if self._ccxt_client and hasattr(self._ccxt_client, "session"):
                self._ccxt_client.session.close()
                logger.info("Kraken REST client session closed")
            self._close_ledger_ccxt_session()
        except Exception as e:
            logger.warning(f"Error during disconnect: {e}")
        finally:
            self._shutdown_rest_pool()

    async def get_ticker(
        self, symbol: str, *, allow_missing_timestamp: bool = False
    ) -> TickerSnapshot:
        """Fetch current ticker data for a symbol.

        Args:
            symbol: Trading pair in native format (e.g., 'BTC-USD').
            allow_missing_timestamp: Use zero for a missing timestamp in the live-order probe.

        Returns:
            Current ticker with bid, ask, last price and timestamp.

        Raises:
            Exception: If ticker fetch fails.
        """
        try:
            ccxt_symbol = native_to_ccxt(symbol)
            ticker_data = await self._with_retry(
                self._ccxt_client.fetch_ticker,
                ccxt_symbol,
                egress_kind="public_read",
                egress_operation="fetch_ticker",
                egress_target=ccxt_proxy_target(self._ccxt_client),
            )
            native_symbol = ccxt_to_native(ticker_data["symbol"])
            timestamp = (
                ticker_data.get("timestamp") or 0
                if allow_missing_timestamp
                else ticker_data["timestamp"]
            )
            return TickerSnapshot(
                symbol=native_symbol,
                bid=float(ticker_data["bid"]),
                ask=float(ticker_data["ask"]),
                last=float(ticker_data["last"]),
                timestamp=timestamp / 1000.0,
            )
        except Exception as e:
            logger.error(f"Failed to get ticker for {symbol}: {e}")
            raise

    def _closed_candle_pair(self, symbol: str) -> str:
        """Resolve the REST pair name that closed candle history is requested by.

        The generic client lists currency pairs only. Tokenized products are
        absent from it and are named by their catalog REST alias instead.

        Args:
            symbol: Canonical native instrument.

        Returns:
            The native REST pair name, which is also the response key.

        Raises:
            ValueError: When neither catalog names the product or they disagree.
        """
        try:
            canonical_symbol = native_to_ccxt(symbol)
        except ValueError:
            return native_to_kraken_rest(symbol)
        market = self._ccxt_client.market(canonical_symbol)
        if market.get("symbol") != canonical_symbol:
            raise ValueError("Kraken OHLC market differs from the requested canonical symbol")
        pair = market.get("id")
        if not isinstance(pair, str) or not pair:
            raise ValueError("Kraken OHLC product has no canonical REST identity")
        return pair

    async def get_closed_1m_candles(
        self, symbol: str, start: datetime, end: datetime
    ) -> list[CandleUpdate]:
        """Acquire full-field closed native candles in one routed REST attempt.

        Args:
            symbol: Canonical native instrument.
            start: Inclusive whole-minute UTC business-time lower bound.
            end: Exclusive whole-minute UTC closed business-time horizon.

        Returns:
            Native closed candles preserving OHLC, VWAP, volume and trade count.

        Raises:
            ValueError: When the request or native identity/fields disagree.
            Exception: Propagates the single routed acquisition failure.
        """
        pair = self._closed_candle_pair(symbol)
        request = ClosedCandleRequest(symbol, pair, start, end, datetime.now(UTC))
        parameters: dict[str, str | int] = {
            "pair": pair,
            "interval": 1,
            "since": int(start.timestamp()) - 60,
        }
        if native_to_kraken_asset_class(symbol) == "tokenized_asset":
            parameters["asset_class"] = "tokenized_asset"
        payload = await self._dispatch_routed_rest(
            operation="closed_ohlc_catchup",
            kind="public_read",
            target=ccxt_proxy_target(self._ccxt_client),
            sync_call=lambda: self._ccxt_client.publicGetOHLC(parameters),
        )
        return parse_closed_candles(payload, request)

    def reset_trade_candle_epoch(self) -> TradeCandleBreak:
        """Withhold unknown history until a new live trade is actually received.

        Replaces the builder and empties the queue, as a feed break requires,
        and starts a new generation of the trade-built stream.

        Returns:
            The break: the drained bars, the arming floor taken before the
            builder is replaced, and the new generation.
        """
        brk = self._take_trade_candle_break(TradeCandleBreakReason.RESET, builder_kept=False)
        self._trade_retries.clear()
        self._trade_built_candle_builder = TradeCandleBuilder(interval_seconds=60)
        self._trade_candle_fold_since = time.monotonic()
        return brk

    def set_trade_candle_reset_listener(
        self, listener: Callable[[TradeCandleBreak], None] | None
    ) -> None:
        """Register the consumer that handles the client's own resets synchronously.

        The live consumer then invalidates its completion and synthesis state at
        the instant of the reset, before any other task can emit from it, in
        either completion mode.

        Args:
            listener: Called with the break of every client-detected reset that
                lost evidence, or ``None`` to deliver those breaks in-band.
        """
        self._trade_candle_reset_listener = listener

    def _reset_trade_candle_epoch_for_feed_break(self) -> None:
        """Reset the epoch for a feed break the client detected on its own socket.

        No publisher hook sees these resets. The registered listener therefore
        receives the break synchronously; without one, the break is delivered
        in-band, and the stream yields it before any item of the new generation.
        Breaks not yet delivered in-band are combined into one.

        A reset before the stream has observed anything, such as the first
        connection at startup, loses nothing and is not delivered: the consumer
        already waits for its first mark, and the restart seed of its
        aggregator must survive.
        """
        observed = (
            self._trade_built_candle_builder.update_count > 0
            or self._trade_candle_popped_through is not None
        )
        brk = self.reset_trade_candle_epoch()
        if not observed:
            return
        listener = self._trade_candle_reset_listener
        if listener is not None:
            listener(brk)
            return
        pending = self._trade_candle_pending_break
        self._trade_candle_pending_break = brk if pending is None else pending.followed_by(brk)
        self._wake_trade_built_candle_queue()

    def _take_pending_trade_candle_break(self) -> TradeCandleBreak | None:
        """Take the break of a client-detected reset that is not yet delivered.

        Returns:
            The pending break, or ``None``.
        """
        pending = self._trade_candle_pending_break
        self._trade_candle_pending_break = None
        return pending

    def _next_trade_candle_break(self) -> TradeCandleBreak | None:
        """Return the break to deliver before the next dequeue, if any.

        Returns:
            A client-detected reset first, then a break for refused items, or
            ``None`` when the stream has no break to deliver.
        """
        pending = self._take_pending_trade_candle_break()
        if pending is not None or self._trade_candle_overflow is None:
            return pending
        return self._take_trade_candle_break(TradeCandleBreakReason.OVERFLOW, builder_kept=True)

    def discard_trade_candle_backlog(self) -> TradeCandleBreak:
        """Discard the queued backlog of a lagging consumer, keeping the builder.

        The socket was fine, so the builder and its in-progress minutes stay.

        Returns:
            The break: the drained bars, the arming floor and the new generation.
        """
        self._trade_candle_discards += 1
        return self._take_trade_candle_break(TradeCandleBreakReason.LAG, builder_kept=True)

    def _take_trade_candle_break(
        self, reason: TradeCandleBreakReason, *, builder_kept: bool
    ) -> TradeCandleBreak:
        """Drain the queue into one break and start a new generation.

        Args:
            reason: Why the stream breaks.
            builder_kept: Whether the builder survives the break.

        Returns:
            The break, counting the drained bars together with any bars the
            queue refused since its last overflow.
        """
        lost = self._trade_candle_overflow or LostBars()
        while not self._trade_built_candle_queue.empty():
            queued = self._trade_built_candle_queue.get_nowait()
            if queued is not WS_QUEUE_WAKE:
                lost.add_item(queued)
        self._trade_candle_overflow = None
        self._trade_candle_marked_through = None
        self._trade_candle_generation += 1
        self._trade_candle_lost_bars += lost.count
        return TradeCandleBreak(
            reason=reason,
            generation=self._trade_candle_generation,
            lost_bars=lost.count,
            lost_from=lost.oldest,
            lost_through=lost.newest,
            builder_kept=builder_kept,
            arm_after=self._trade_candle_popped_through,
        )

    def trade_candle_generation(self) -> int:
        """Return the current generation of the trade-built stream.

        Returns:
            The generation, which every break increments.
        """
        return self._trade_candle_generation

    def trade_candle_queue_depth(self) -> int:
        """Return the number of items waiting in the trade-built queue.

        Returns:
            Queued bars and marks.
        """
        return self._trade_built_candle_queue.qsize()

    def trade_candle_producer_alive(self) -> bool:
        """Return whether the trade-built producer task is running.

        Returns:
            True while a producer task exists and has not finished.
        """
        task = self._trade_built_candle_aggregator_task
        return task is not None and not task.done()

    def trade_candle_last_tick_age(self, now: datetime) -> float | None:
        """Return the age of the producer's last completed tick.

        Args:
            now: Current UTC wall clock.

        Returns:
            Seconds since the last completed tick, or ``None`` before the first.
        """
        last = self._trade_candle_last_tick_at
        return None if last is None else round((now - last).total_seconds(), 3)

    def trade_candle_producer_health(self, now: datetime) -> JsonObject:
        """Return the trade-built producer's health for the heartbeat.

        Args:
            now: Current UTC wall clock.

        Returns:
            Whether the producer task is alive, its restarts, the age of its last
            completed tick, and the overflow, discard and lost-bar counters.
        """
        return {
            "producer_alive": self.trade_candle_producer_alive(),
            "producer_restarts": self._trade_candle_producer_restarts,
            "last_tick_age_s": self.trade_candle_last_tick_age(now),
            "overflows": self._trade_candle_overflows,
            "discards": self._trade_candle_discards,
            "lost_bars": self._trade_candle_lost_bars,
        }

    def ensure_trade_candle_producer(self) -> bool:
        """Restart a producer task that has stopped without being cancelled.

        Returns:
            Whether a new producer task was started.
        """
        task = self._trade_built_candle_aggregator_task
        if not self._trade_built_candles_enabled or task is None or not task.done():
            return False
        if task.cancelled():
            return False
        logger.error("trade-built candle producer stopped ({!r}); restarting it", task.exception())
        self._trade_candle_producer_restarts += 1
        self._trade_built_candle_aggregator_task = asyncio.create_task(
            self._trade_built_candle_aggregator()
        )
        return True

    def _fold_observed_trade_candle(self, trade: TradeUpdate, ws_symbol: str | None = None) -> None:
        """Fence a new generation by receipt time before folding any event time.

        Args:
            trade: Actually received live trade with independent venue event time.
            ws_symbol: Wire-format symbol of the stream that delivered it, if known.
        """
        self._trade_built_candle_builder.update(
            trade,
            observed_at=datetime.now(UTC),
            complete_from=self._trade_minutes_complete_from(ws_symbol),
        )

    def _trade_minutes_complete_from(self, ws_symbol: str | None) -> datetime | None:
        """Return the first whole minute of which the builder has received every trade.

        A genuinely new subscription has no trade history. Without this boundary
        the first minute with a trade after that would never get a candle, however
        long the new subscription had been live.

        The boundary is in Kraken's time, like the trades, so an error of the local
        clock can't move it. An answer from before the current builder proves nothing,
        because the builder is replaced when a connection breaks.

        Args:
            ws_symbol: Wire-format symbol of the stream, if known.

        Returns:
            The minute after Kraken's answer to the subscription, or None if the stream
            isn't live, the answer names no time, or the builder is newer than the answer.
        """
        answer = None if ws_symbol is None else self._health_tracker.live_answer("trade", ws_symbol)
        fold_since = self._trade_candle_fold_since
        if answer is None or fold_since is None or answer.received_at < fold_since:
            return None
        return answer.sent_at.replace(second=0, microsecond=0) + timedelta(minutes=1)

    async def get_ohlcv(
        self,
        symbol: str,
        timeframe: str = "1m",
        since: int | None = None,
        limit: int | None = None,
    ) -> list[OhlcvSnapshot]:
        """Fetch OHLCV candle data for a symbol.

        Args:
            symbol: Trading pair in native format.
            timeframe: Candle interval (e.g., '1m', '1h', '1d').
            since: Start timestamp in milliseconds.
            limit: Maximum number of candles to return.

        Returns:
            List of OHLCV snapshots.

        Raises:
            Exception: If OHLCV fetch fails.
        """
        try:
            ccxt_symbol = native_to_ccxt(symbol)
            ohlcv_data = await self._with_retry(
                self._ccxt_client.fetch_ohlcv,
                ccxt_symbol,
                timeframe,
                since,
                limit,
                egress_kind="public_read",
                egress_operation="fetch_ohlcv",
                egress_target=ccxt_proxy_target(self._ccxt_client),
            )
            return [
                OhlcvSnapshot(
                    timestamp=float(candle[0]) / 1000.0,
                    open=float(candle[1]),
                    high=float(candle[2]),
                    low=float(candle[3]),
                    close=float(candle[4]),
                    volume=float(candle[5]),
                )
                for candle in ohlcv_data
            ]
        except Exception as e:
            logger.error(f"Failed to get OhlcvSnapshot for {symbol}: {e}")
            raise

    async def create_order(self, request: ExchangeOrderRequest) -> ExchangeOrderSnapshot:
        """Create a new order on the exchange.

        Uses CCXT for standard symbols, falls back to native Kraken API
        for unsupported symbols (e.g., tokenized assets) when no exact
        limit price is required.

        Args:
            request: Order parameters including symbol, side, type, amount.

        Returns:
            Created order snapshot with status.

        Raises:
            RuntimeError: If API credentials are missing.
            ValueError: If a stop-typed request carries no
                ``stop_price``, or if the symbol is a Bitnomial relay
                product, which is market data only — both raised BEFORE
                any private client or network send, so the failure is
                provably-not-placed (definitive reject).
            OrderLimitPriceUnconfirmedError: If an exact limit cannot be
                verified before submitting an order.
            Exception: If order creation fails.
        """
        if is_kraken_bitnomial_product(request.symbol):
            raise KrakenOrderValidationError(
                f"Kraken order refused for {request.symbol}: Bitnomial relay products "
                "are market data only"
            )
        if not self.api_key or not self.api_secret:
            raise KrakenOrderCredentialsError(_CREDENTIALS_REQUIRED_MSG)
        try:
            return await self._create_order_via_ccxt(request)
        except ValueError as e:
            if request.preserve_limit_price or "Unknown native symbol" not in str(e):
                raise
            logger.info(
                f"Symbol {request.symbol} not supported by CCXT, using native Kraken API fallback"
            )
            return await self._create_order_via_native(request)
        except Exception as e:
            logger.error(f"Failed to create order: {e}")
            raise

    async def _create_order_via_ccxt(self, request: ExchangeOrderRequest) -> ExchangeOrderSnapshot:
        """Create order using CCXT client.

        Order creation is sent with ``retry_network_errors=False``: it is
        the one non-idempotent venue mutation on this client, and a blind
        re-send after an ambiguous network failure (request possibly
        executed, response lost) can double-place a market order because
        Kraken's ``cl_ord_id`` dedupe covers only open orders. The
        ambiguous failure is re-raised as ``AmbiguousOrderSubmitError``
        so the executor routes it to the UNKNOWN/verify path instead of
        fabricating a rejection.
        ``RateLimitExceeded`` is re-raised plain FIRST because it
        subclasses ``NetworkError`` while being a definitive venue-side
        rejection (the exhausted 429 cannot have placed the order).
        A venue error ccxt could NOT classify (the exact
        ``ccxt.ExchangeError`` type) is treated the same way as a lost
        response: unproven placement is not a licence to reject. See
        ``_submit_ccxt_order`` for why that is decided by runtime type
        and never by matching the venue's error text.

        Stop types translate through ccxt's ``stopLossPrice`` param
        (verified against the pinned ccxt 4.5.68 kraken source,
        ``order_request``): the ccxt type is the BASE type (``market``
        for stop-loss, ``limit`` for stop-loss-limit) and ccxt itself
        derives ``ordertype`` from the param, putting the trigger in
        AddOrder ``price`` and the limit leg in ``price2``. Passing the
        wire value (``stop-loss``) as the ccxt type instead would make
        ccxt treat it as an already-triggered exotic type and skip the
        trigger wiring.

        Args:
            request: Order parameters.

        Returns:
            Created order snapshot.

        Raises:
            AmbiguousOrderSubmitError: If the venue call failed in a way
                where the order MAY exist on the venue.
        """
        ccxt_symbol, ccxt_type, ccxt_params = self._build_ccxt_order_submit(request)
        order_data = await self._submit_ccxt_order(request, ccxt_symbol, ccxt_type, ccxt_params)
        order = self._snapshot_submitted_ccxt_order(request, order_data)
        await self._attach_submitted_order_db_ids(request, order)
        return order

    def _build_ccxt_order_submit(
        self, request: ExchangeOrderRequest
    ) -> tuple[str, str, dict[str, Any]]:
        """Given an order request, when using CCXT, then build submit arguments.

        ``clientOrderId`` is set UNCONDITIONALLY. The request contract
        guarantees a non-empty id, so there is nothing to guard against,
        and guarding was actively harmful: with no id on the wire the
        venue stores no client id, the echo double-check in
        ``find_order_by_client_id`` can never match, and it returns
        ``None`` — which this client's own contract defines as an
        authoritative statement of ABSENCE. Two of those publish a false
        REJECTED for an order that may be live and filling. An empty
        string would be equally fatal: ``ccxt.safe_string`` drops it
        exactly as it drops ``None``, which is why the contract refuses
        ``""`` at construction rather than leaving it to this layer.

        Args:
            request: Order request from the exchange contract.

        Returns:
            Native symbol mapped to CCXT, CCXT order type, and CCXT params.

        Raises:
            ValueError: Propagates symbol mapping or stop-price validation failures.
        """
        _validate_spot_reduce_only(request)
        try:
            ccxt_symbol = native_to_ccxt(request.symbol)
        except ValueError as exc:
            if request.preserve_limit_price:
                raise OrderLimitPriceUnconfirmedError(
                    f"Cannot verify Kraken LIMIT BUY price for unmapped symbol {request.symbol}"
                ) from exc
            raise KrakenOrderValidationError(str(exc)) from exc
        ccxt_params: dict[str, Any] = {"clientOrderId": request.client_order_id}
        if request.leverage is not None:
            ccxt_params["leverage"] = request.leverage
        if request.post_only:
            ccxt_params["postOnly"] = True
        if request.prefer_quote_fee:
            ccxt_params["oflags"] = "fciq"
        if request.reduce_only:
            ccxt_params["reduceOnly"] = True
        if request.venue_deadline is not None:
            ccxt_params["deadline"] = _kraken_deadline(request.venue_deadline)
        ccxt_type = request.type.value
        if request.type in _STOP_ORDER_TYPES:
            ccxt_params["stopLossPrice"] = _require_stop_price(request)
            ccxt_type = (
                "limit" if request.type is ExchangeOrderTypeEnum.STOP_LOSS_LIMIT else "market"
            )
        return ccxt_symbol, ccxt_type, ccxt_params

    async def _submit_ccxt_order(
        self,
        request: ExchangeOrderRequest,
        ccxt_symbol: str,
        ccxt_type: str,
        ccxt_params: dict[str, Any],
    ) -> dict[str, Any]:
        """Given prepared CCXT arguments, when submitting, then map ambiguous failures.

        The governing invariant is that NO failure whose placement
        outcome is unproven may publish REJECTED. A bare
        ``ccxt.ExchangeError`` — the exact runtime type, carrying a venue
        string ccxt could not classify — does not mean "possibly
        accepted"; it means "not proven safe to reject", and that is
        enough to keep it off the rejection path. The asymmetry is
        deliberate: a false REJECTED on a resting order releases the
        engine's in-flight intent (it may re-emit and double exposure)
        and writes an ``order_rejected`` row that PERMANENTLY exempts the
        command from the unresolved-dispatched sweep, while a spurious
        UNKNOWN is merely noisy and self-heals through verification.

        NO ERROR-STRING MATCHING, deliberately, and a later maintainer
        must not "improve" this into one. The motivating case is a
        duplicate ``cl_ord_id`` (reachable because the outbox can publish
        the same client order id twice and Kraken's ``cl_ord_id`` dedupe
        covers only OPEN orders, so a resting limit or stop order
        genuinely collides). Kraken documents no duplicate-``cl_ord_id``
        error at all: its ``EOrder:`` catalogue has no such entry and its
        ``cl_ord_id`` guide states the uniqueness rule while saying
        nothing about collision behaviour. The pinned ccxt 4.5.68 kraken
        exception map has no ``exact`` or ``broad`` entry for it either,
        so ``handle_errors`` falls through to ``raise ExchangeError(...)``
        with raw venue text nobody here has ever observed. Matching on
        that text would be guessing, and a wrong guess restores the exact
        defect this method exists to prevent.

        The subclass test is ``type(e) is ccxt.ExchangeError`` and NOT
        ``isinstance``. Every definitive venue refusal ccxt DID classify
        — ``InvalidOrder``, ``InsufficientFunds``, ``BadSymbol``,
        ``PermissionDenied``, ``BadRequest`` and friends — subclasses
        ``ExchangeError``. An ``isinstance`` test would swallow all of
        them into the ambiguous path, turning every ordinary rejection
        into a ~62s blocking verification round before the same REJECTED
        it could have published immediately. Only the UNCLASSIFIED error
        is ambiguous; a classified one is venue truth.

        Classification stops here. This method must not call
        ``find_order_by_client_id`` or adopt anything: verification
        timing, absence-confidence policy, publishing and durable-event
        ordering all live in the executor's ``_handle_ambiguous_submit``,
        and duplicating them here would additionally force a submit
        method to fabricate a create-order response for an order it
        discovered independently.

        The unclassified raise carries ``venue_answered=True`` if Kraken
        wrote the error, while the two transport raises above do not, and
        that is a statement of venue fact rather than a timing preference.
        ccxt raises the same bare type for an HTTP status it doesn't know
        and for a broken TLS connection. Those say nothing about the order,
        so they count as a lost answer, see :func:`_kraken_wrote_error`. A transport failure
        means the response was LOST, so the venue may still be
        materializing an order this very request created and its
        listings need a moment. An unclassified error is a synchronous
        refusal from a HEALTHY venue: nothing is in flight, and any
        order standing under this client id has been resting since an
        earlier delivery. The executor turns that fact into an
        immediate first lookup so the common duplicate-``cl_ord_id``
        collision resolves without holding its sequential command loop.

        Args:
            request: Original order request used for error identity.
            ccxt_symbol: CCXT trading pair.
            ccxt_type: CCXT order type.
            ccxt_params: CCXT-specific order parameters.

        Returns:
            Raw CCXT order payload.

        Raises:
            AmbiguousOrderSubmitError: If the send failed ambiguously, or
                failed with an error ccxt could not classify.
            ccxt.RateLimitExceeded: Propagated unchanged for definitive venue rejection.
            ccxt.ExchangeError: Typed subclasses propagate unchanged for
                definitive venue rejection.
        """
        price = float(request.price) if request.price else None
        submit = self._ccxt_client.create_order
        submit_args: tuple[object, ...] = (
            ccxt_symbol,
            ccxt_type,
            request.side.value,
            float(request.amount),
            price,
            ccxt_params,
        )
        if request.preserve_limit_price or request.enforce_notional_bound:
            submit = partial(
                self._submit_ccxt_bounded_order,
                request,
                ccxt_symbol,
                partial(submit, *submit_args),
            )
            submit_args = ()
        try:
            order_data = await self._with_retry(
                submit,
                *submit_args,
                retry_network_errors=False,
                egress_kind="private_mutation",
                egress_operation="create_order",
                egress_target=ccxt_proxy_target(self._ccxt_client),
            )
        except ccxt.RateLimitExceeded:
            raise
        except RestPoolDispatchError as e:
            raise AmbiguousOrderSubmitError(
                client_order_id=request.client_order_id,
                instrument=request.symbol,
                message=f"Kraken Spot create_order pool dispatch failure (order may exist): {e}",
            ) from e
        except (ccxt.NetworkError, ccxt.ExchangeNotAvailable) as e:
            raise AmbiguousOrderSubmitError(
                client_order_id=request.client_order_id,
                instrument=request.symbol,
                message=f"Kraken Spot create_order network failure (order may exist): {e}",
            ) from e
        except ccxt.ExchangeError as e:
            if type(e) is not ccxt.ExchangeError:
                raise
            raise AmbiguousOrderSubmitError(
                client_order_id=request.client_order_id,
                instrument=request.symbol,
                message=f"Kraken Spot create_order unclassified venue error "
                f"(placement unproven, order may exist): {e}",
                venue_answered=_kraken_wrote_error(e),
            ) from e
        return cast(dict[str, Any], order_data)

    def _submit_ccxt_bounded_order[ResultT](
        self,
        request: ExchangeOrderRequest,
        ccxt_symbol: str,
        submit: Callable[[], ResultT],
    ) -> ResultT:
        """Check CCXT's amount and limit formatting inside the routed send."""
        bounded_submit = partial(
            self._submit_ccxt_bounded_volume, ccxt_symbol, request.amount, submit
        )
        if request.type is ExchangeOrderTypeEnum.MARKET and not request.preserve_limit_price:
            return bounded_submit()
        price = request.price
        if (
            request.type is not ExchangeOrderTypeEnum.LIMIT
            or (request.preserve_limit_price and request.side is not OrderSideEnum.BUY)
            or price is None
            or not math.isfinite(price)
            or price <= 0
        ):
            raise OrderLimitPriceUnconfirmedError(
                "Exact Kraken order price requires a positive finite LIMIT BUY price"
                if request.preserve_limit_price
                else "Kraken order notional requires a positive finite limit price"
            )
        return self._submit_ccxt_bounded_limit(
            ccxt_symbol, price, bounded_submit, exact=request.preserve_limit_price
        )

    def _submit_ccxt_bounded_volume[ResultT](
        self,
        ccxt_symbol: str,
        amount: float,
        submit: Callable[[], ResultT],
    ) -> ResultT:
        """Verify truncation using the same market metadata as AddOrder."""
        self._wire_volume(ccxt_symbol, amount)
        return submit()

    def _wire_volume(self, ccxt_symbol: str, amount: float) -> Decimal:
        """Return the volume CCXT puts in AddOrder, and refuse one above the request.

        The wallet check calls this in the event loop. CCXT changes the ``Decimal``
        context that it runs in, so it gets one of its own.
        """
        try:
            with localcontext():
                formatted = self._ccxt_client.amount_to_precision(ccxt_symbol, amount)
            wire = Decimal(str(formatted))
            bounded = wire.is_finite() and 0 < wire <= Decimal(str(amount))
        except Exception as exc:
            raise OrderNotionalWireBoundError(
                f"Cannot verify Kraken volume for {ccxt_symbol}"
            ) from exc
        if not bounded:
            raise OrderNotionalWireBoundError(
                f"Kraken volume for {ccxt_symbol} would change from {amount} to {wire}"
            )
        return wire

    def wallet_wire_quantity(self, request: ExchangeOrderRequest) -> Decimal:
        """Return the exact quantity Kraken will receive for a request.

        Args:
            request: Order about to be reserved and sent.

        Returns:
            The quantity after CCXT's precision rounding. The native fallback
            for pairs without a CCXT market sends the amount unchanged.

        Raises:
            OrderNotionalWireBoundError: If the volume cannot be confirmed.
        """
        try:
            ccxt_symbol = native_to_ccxt(request.symbol)
        except ValueError:
            return Decimal(str(request.amount))
        return self._wire_volume(ccxt_symbol, request.amount)

    def _submit_ccxt_bounded_limit[ResultT](
        self,
        ccxt_symbol: str,
        limit_price: float,
        submit: Callable[[], ResultT],
        *,
        exact: bool,
    ) -> ResultT:
        """Submit only if Kraken CCXT preserves the approved limit bound.

        Kraken CCXT's AddOrder formatter can round a price up. This check
        runs in the same synchronous routed call and proxy lock as formatting
        and sending, using the same cached market. A cold or invalid market
        prevents submission before the SDK can fetch metadata or send an order.

        Args:
            ccxt_symbol: Market used by the Kraken CCXT formatter.
            limit_price: Exact price bound in the submit callable.
            submit: The normal CCXT AddOrder callable with bound arguments.
            exact: Require the journaled one-shot buy's exact price.

        Returns:
            Raw CCXT order payload.

        Raises:
            OrderLimitPriceUnconfirmedError: If the exact price cannot be confirmed.
        """
        price_label = "LIMIT BUY" if exact else "limit"
        try:
            wire_price = Decimal(
                str(self._ccxt_client.price_to_precision(ccxt_symbol, limit_price))
            )
            bound = Decimal(str(limit_price))
            matches = wire_price == bound if exact else 0 < wire_price <= bound
        except Exception as exc:
            raise OrderLimitPriceUnconfirmedError(
                f"Cannot verify Kraken {price_label} price for {ccxt_symbol}"
            ) from exc
        if not matches:
            raise OrderLimitPriceUnconfirmedError(
                f"Kraken {price_label} price for {ccxt_symbol} would change from {limit_price} to {wire_price}"
            )
        return submit()

    def _snapshot_submitted_ccxt_order(
        self, request: ExchangeOrderRequest, order_data: dict[str, Any]
    ) -> ExchangeOrderSnapshot:
        """Given a raw CCXT submit answer, when accepted, then build a snapshot.

        Args:
            request: Original order request.
            order_data: Raw CCXT order payload.

        Returns:
            Pending order snapshot matching the previous inline construction.

        Raises:
            This helper does not raise directly.
        """
        raw_order_id = order_data.get("id")
        order_id = raw_order_id if is_usable_venue_order_id(raw_order_id) else ""
        return ExchangeOrderSnapshot(
            id=order_id,
            client_order_id=request.client_order_id,
            symbol=request.symbol,
            side=request.side,
            type=request.type,
            amount=float(request.amount),
            price=float(request.price) if request.price else None,
            status=ExchangeOrderStatusEnum.PENDING,
            filled=0.0,
            remaining=float(request.amount),
            timestamp=time.time(),
        )

    async def _attach_submitted_order_db_ids(
        self, request: ExchangeOrderRequest, order: ExchangeOrderSnapshot
    ) -> None:
        """Given a submitted order, when it has a venue id, then attach DB ids.

        Args:
            request: Original order request.
            order: Submitted order snapshot to mutate with DB identifiers.

        Returns:
            None.

        Raises:
            Exception: Propagates database logging failures unchanged.
        """
        if is_usable_venue_order_id(order.id):
            db_result = await self._log_order_to_db(request, order)
            if db_result is not None:
                order.db_order_id = db_result[0]
                order.db_order_public_id = db_result[1]

    async def _create_order_via_native(
        self, request: ExchangeOrderRequest
    ) -> ExchangeOrderSnapshot:
        """Create order using native Kraken Trade API (fallback for unsupported CCXT symbols).

        For stop types the AddOrder mapping is the documented Kraken
        one: ``price`` carries the STOP TRIGGER and ``price2`` the
        limit leg of ``stop-loss-limit`` (#156).

        ``cl_ord_id`` is set UNCONDITIONALLY, for the reason given on
        ``_build_ccxt_order_submit``: an order the venue holds under no
        client id makes ``find_order_by_client_id`` answer ``None``, and
        that answer is contractually ABSENCE, which fabricates a
        REJECTED for an order that may be live. No ``str()`` coercion —
        the contract types the field ``str`` and refuses ``""``, so a
        coercion could only ever have manufactured a value, and on this
        path specifically it would have put the literal ``"None"`` on a
        Kraken wire while the ccxt path silently dropped it.
        Consequently ``extra_params`` is never empty and the
        ``extra_params or None`` guard below can no longer collapse to
        ``None``.

        ``reduce_only`` is sent as the STRING ``"true"``, not the bool
        ``True``, and that is deliberate. The SDK writes the value
        straight into its params dict and the transport urlencodes it,
        so a Python bool reaches Kraken as the literal ``True`` with a
        capital T. The venue already receives ``reduce_only=False`` on
        every native order — the SDK emits the key unconditionally —
        which proves only that an unrecognised literal is read as FALSE,
        never that ``True`` is read as true. Guessing wrong here is the
        one failure this flag cannot tolerate: a leveraged order placed
        with no clamp while the envelope reports success. ``ccxt`` sends
        the lowercase string for exactly this reason, so both transports
        now put the same bytes on the wire.

        Args:
            request: Order parameters.

        Returns:
            Created order snapshot.

        Raises:
            ValueError: If a stop-typed request carries no ``stop_price``, or
                if ``reduce_only`` is requested without ``leverage``
                (pre-send, provably-not-placed).
            Exception: If native API order creation fails.
        """
        try:
            _validate_spot_reduce_only(request)
            kraken_rest_symbol = self._native_submit_symbol(request.symbol)
            trade_client = self._get_trade_client()
            kraken_params: dict[str, Any] = {
                "ordertype": request.type.value,
                "side": request.side.value,
                "pair": kraken_rest_symbol,
                "volume": str(request.amount),
            }
            if request.type in _STOP_ORDER_TYPES:
                kraken_params["price"] = str(_require_stop_price(request))
                if request.price:
                    kraken_params["price2"] = str(request.price)
            elif request.price:
                kraken_params["price"] = str(request.price)
            if request.leverage is not None:
                kraken_params["leverage"] = str(request.leverage)
            if request.post_only or request.prefer_quote_fee:
                flags = (("post", request.post_only), ("fciq", request.prefer_quote_fee))
                kraken_params["oflags"] = ",".join(flag for flag, enabled in flags if enabled)
            if request.reduce_only:
                kraken_params["reduce_only"] = "true"
            result = await self._submit_native_order(
                trade_client, request, kraken_params, self._native_extra_params(request)
            )
            order = self._convert_kraken_native_order(result, request)
            await self._attach_submitted_order_db_ids(request, order)
            return order
        except Exception as fallback_error:
            logger.error(f"Failed to create order with native Kraken API: {fallback_error}")
            raise

    @staticmethod
    def _native_extra_params(request: ExchangeOrderRequest) -> dict[str, Any]:
        """Build the AddOrder fields that the native SDK does not name itself."""
        extra_params: dict[str, Any] = {"cl_ord_id": request.client_order_id}
        if native_to_kraken_asset_class(request.symbol) == "tokenized_asset":
            extra_params["asset_class"] = "tokenized_asset"
        if request.venue_deadline is not None:
            extra_params["deadline"] = _kraken_deadline(request.venue_deadline)
        return extra_params

    @staticmethod
    def _native_submit_symbol(symbol: str) -> str:
        """Classify a missing native symbol mapping before any placement attempt."""
        try:
            return native_to_kraken_rest(symbol)
        except ValueError as exc:
            raise KrakenOrderValidationError(str(exc)) from exc

    async def _submit_native_order(
        self,
        trade_client: Trade,
        request: ExchangeOrderRequest,
        kraken_params: dict[str, Any],
        extra_params: dict[str, Any],
    ) -> dict[str, Any]:
        """Send a native order and classify every unproven placement outcome."""
        try:
            result = await self._dispatch_routed_rest(
                operation="native_create_order",
                kind="private_mutation",
                target=spot_sdk_proxy_target(trade_client),
                sync_call=lambda: trade_client.create_order(
                    **kraken_params,
                    extra_params=extra_params or None,
                ),
            )
        except (requests.exceptions.RequestException, RestPoolDispatchError) as e:
            raise AmbiguousOrderSubmitError(
                client_order_id=request.client_order_id,
                instrument=request.symbol,
                message=f"Kraken native create_order transport failure (order may exist): {e}",
            ) from e
        except KrakenDeadlineElapsedError as e:
            raise AmbiguousOrderSubmitError(
                client_order_id=request.client_order_id,
                instrument=request.symbol,
                message=f"Kraken native create_order deadline elapsed "
                f"(placement unproven, order may exist): {e}",
                venue_answered=True,
            ) from e
        if (
            isinstance(result, dict)
            and isinstance(result.get("error"), list)
            and not _kraken_native_txid(result)
        ):
            raise AmbiguousOrderSubmitError(
                client_order_id=request.client_order_id,
                instrument=request.symbol,
                message=f"Kraken native create_order unclassified venue error "
                f"(placement unproven, order may exist): {result}",
                venue_answered=bool(result["error"]),
            )
        return cast(dict[str, Any], result)

    async def cancel_order(self, order_id: str, symbol: str | None = None) -> ExchangeOrderSnapshot:
        """Cancel an existing order.

        Args:
            order_id: Exchange order ID to cancel.
            symbol: Trading pair (optional, improves performance).

        Returns:
            The order snapshot read back from Kraken after the cancel request.
            The native fallback does not invent a canceled, zero-filled order.

        Raises:
            RuntimeError: If API credentials are missing.
            AmbiguousOrderCancelError: If the cancel may have executed without proof.
            Exception: If the venue refuses the cancel or the request fails before send.
        """
        if not self.api_key or not self.api_secret:
            raise RuntimeError(_CREDENTIALS_REQUIRED_MSG)
        ccxt_symbol = None
        if symbol:
            try:
                ccxt_symbol = native_to_ccxt(symbol)
            except ValueError as exc:
                if "Unknown native symbol" not in str(exc):
                    raise
                logger.info(
                    f"Symbol {symbol} not supported by CCXT, using native Kraken API fallback"
                )
                return await self._cancel_order_native(order_id, symbol)
        with interpret_spot_cancel_send():
            await self._with_retry(
                bounded_ccxt_cancel_method(self._ccxt_client, "cancel_order"),
                order_id,
                ccxt_symbol,
                retry_network_errors=False,
                retry_rate_limit_errors=False,
                egress_kind="private_mutation",
                egress_operation="cancel_order",
                egress_target=ccxt_proxy_target(self._ccxt_client),
            )
        with verify_spot_cancel_reply():
            return await self.get_order_after_cancel(order_id, symbol)

    async def _cancel_order_native(self, order_id: str, symbol: str) -> ExchangeOrderSnapshot:
        """Cancel a native-only instrument and verify its order on the native API."""
        trade_client = self._get_trade_client()
        with interpret_spot_cancel_send():
            await self._dispatch_routed_rest(
                operation="native_cancel_order",
                kind="private_mutation",
                target=spot_sdk_proxy_target(trade_client),
                sync_call=lambda: run_bounded_spot_sdk_cancel(
                    trade_client, lambda: trade_client.cancel_order(txid=order_id)
                ),
            )
        with verify_spot_cancel_reply():
            return await self.get_order_after_cancel(order_id, symbol)

    async def get_order_after_cancel(
        self, order_id: str, symbol: str | None = None
    ) -> ExchangeOrderSnapshot:
        """Read an order right after its cancel without keeping other commands waiting.

        The executor sends one command after another, so an exit can wait behind
        this read. The read follows the cancel without a pause, has the cancel's
        short socket limit and isn't repeated when Kraken refuses it. It ends
        after :data:`KRAKEN_CANCEL_READ_BACK_S` at the latest. A read that still
        waits for its turn is then never sent. One that is under way keeps the
        connection until its socket limits end, so the next private request can
        have to wait about five seconds more.

        Args:
            order_id: Exchange order ID.
            symbol: Trading pair (optional).

        Returns:
            Order snapshot with current status.

        Raises:
            TimeoutError: If there is no answer in time, or no turn for the read.
            Exception: If order fetch fails.
        """
        async with _turn_timeout(KRAKEN_CANCEL_READ_BACK_S):
            return await self.get_order(order_id, symbol, after_cancel=True)

    async def get_order(
        self,
        order_id: str,
        symbol: str | None = None,
        *,
        retry_rate_limit_errors: bool = True,
        after_cancel: bool = False,
    ) -> ExchangeOrderSnapshot:
        """Fetch details of a specific order.

        Args:
            order_id: Exchange order ID.
            symbol: Trading pair (optional).
            retry_rate_limit_errors: Whether rate-limit errors should back off
                and retry inside ``_with_retry``.
            after_cancel: Whether the read checks a cancel. It is then sent once,
                without a pause and with the cancel's socket limit.

        Returns:
            Order snapshot with current status.

        Raises:
            RuntimeError: If API credentials are missing.
            Exception: If order fetch fails.
        """
        if not self.api_key or not self.api_secret:
            raise RuntimeError(_CREDENTIALS_REQUIRED_MSG)
        try:
            ccxt_symbol: str | None = None
            if symbol is not None:
                try:
                    ccxt_symbol = native_to_ccxt(symbol)
                except ValueError:
                    return await self._get_order_native(
                        order_id,
                        symbol,
                        retry_rate_limit_errors=retry_rate_limit_errors,
                        after_cancel=after_cancel,
                    )
            order_data = await self._with_retry(
                (
                    bounded_ccxt_cancel_method(self._ccxt_client, "fetch_order")
                    if after_cancel
                    else self._ccxt_client.fetch_order
                ),
                order_id,
                ccxt_symbol,
                retry_network_errors=False,
                retry_rate_limit_errors=retry_rate_limit_errors and not after_cancel,
                egress_kind="private_idempotent_read",
                egress_operation=_READ_AFTER_CANCEL if after_cancel else "fetch_order",
                egress_target=ccxt_proxy_target(self._ccxt_client),
            )
            return self._convert_ccxt_order(order_data)
        except Exception as e:
            logger.error(f"Failed to get order {order_id}: {e}")
            raise

    async def _get_order_native(
        self,
        order_id: str,
        symbol: str,
        *,
        retry_rate_limit_errors: bool = True,
        after_cancel: bool = False,
    ) -> ExchangeOrderSnapshot:
        """Fetch one order via the native User REST API.

        Fallback for CCXT-unmapped (native-only) symbols so an order
        adopted through the native client-id verification can still be
        re-fetched by post-adoption reconciliation — the CCXT
        ``fetch_order`` path would raise out of the symbol mapping
        forever.

        Args:
            order_id: Venue order id (txid).
            symbol: Native symbol expected on the order.
            retry_rate_limit_errors: Whether rate-limit errors should back off
                and retry inside ``_with_retry``.
            after_cancel: Whether the read checks a cancel, see :meth:`get_order`.

        Returns:
            The converted order snapshot.

        Raises:
            RuntimeError: If the answer shape or instrument identity is unverifiable.
            Exception: If the venue query fails.
        """
        user_client = self._get_user_client()
        response = await self._with_retry(
            (
                bounded_spot_sdk_read_back(user_client, user_client.get_orders_info)
                if after_cancel
                else user_client.get_orders_info
            ),
            order_id,
            retry_network_errors=False,
            retry_rate_limit_errors=retry_rate_limit_errors and not after_cancel,
            egress_kind="private_idempotent_read",
            egress_operation="native_get_orders_info",
            egress_target=spot_sdk_proxy_target(user_client),
        )
        entry = response.get(order_id) if isinstance(response, dict) else None
        if not isinstance(entry, dict):
            raise RuntimeError(
                f"Kraken returned a malformed orders-info answer for {order_id}: "
                f"cannot interpret the order state"
            )
        return self._convert_kraken_user_order(order_id, entry, symbol)

    async def find_order_by_client_id(
        self, client_order_id: str, symbol: str | None = None
    ) -> ExchangeOrderSnapshot | None:
        """Verify whether an order with the given cl_ord_id exists on Kraken.

        Queries open AND closed orders with the ``clientOrderId``
        param, which ccxt maps to Kraken's ``cl_ord_id`` filter on both
        endpoints. ``fetch_order`` is deliberately NOT used: its
        ``clientOrderId`` param maps to the integer ``userref`` field —
        a silent wrong-identifier query for our uuid7 client ids. The
        echoed client id on each result is double-checked so a venue
        ignoring the filter cannot produce a false match. Symbols
        without a CCXT mapping (native-only instruments) verify through
        the native ``kraken.spot.User`` endpoints instead, under the
        same echo and shape strictness.

        Args:
            client_order_id: Client order id the submit was sent with.
            symbol: Optional native symbol to narrow the query.

        Returns:
            The order snapshot when found; None only after BOTH queries
            succeeded and neither contains the client id, so None is an
            authoritative statement of absence.

        Raises:
            RuntimeError: If API credentials are missing.
            Exception: If either venue query fails — the caller must
                treat this as could-not-verify, never as absence.
        """
        if not self.api_key or not self.api_secret:
            raise RuntimeError(_CREDENTIALS_REQUIRED_MSG)
        ccxt_symbol: str | None = None
        if symbol is not None:
            try:
                ccxt_symbol = native_to_ccxt(symbol)
            except ValueError:
                return await self._find_order_by_client_id_native(client_order_id, symbol)
        params = {"clientOrderId": client_order_id}
        for fetch, key in (
            (self._ccxt_client.fetch_open_orders, "open"),
            (self._ccxt_client.fetch_closed_orders, "closed"),
        ):
            orders = await self._with_retry(
                fetch,
                ccxt_symbol,
                None,
                None,
                params,
                retry_network_errors=False,
                egress_kind="private_idempotent_read",
                egress_operation=f"find_order_by_client_id_{key}",
                egress_target=ccxt_proxy_target(self._ccxt_client),
            )
            if not isinstance(orders, list):
                raise RuntimeError(
                    f"Kraken returned a non-list order set for {client_order_id}: "
                    f"cannot answer authoritatively"
                )
            for order_data in orders:
                snapshot = self._convert_ccxt_order(order_data)
                if snapshot.client_order_id == client_order_id:
                    return snapshot
        return None

    async def _find_order_by_client_id_native(
        self, client_order_id: str, symbol: str
    ) -> ExchangeOrderSnapshot | None:
        """Client-id lookup via the native User REST API.

        Fallback for CCXT-unmapped (native-only) symbols, which the
        CCXT path cannot verify. Mirrors its authority contract:
        queries open AND closed orders through ``kraken.spot.User``
        with the ``cl_ord_id`` filter (``extra_params`` merges into the
        signed request body), demands well-formed dict shapes, and
        double-checks the echoed ``cl_ord_id`` on every order — so a
        venue ignoring the filter or a misbehaving transport can never
        read as venue-confirmed absence.

        Args:
            client_order_id: Client order id the submit was sent with.
            symbol: Expected native symbol. The matching row must identify
                this instrument through its reported Kraken pair.

        Returns:
            The order snapshot when found; None only after BOTH queries
            succeeded with well-formed shapes and neither contains the
            client id (authoritative absence).

        Raises:
            RuntimeError: If a response shape or the matched instrument is unverifiable.
            Exception: If either venue query fails — could-not-verify,
                never absence.
        """
        user_client = self._get_user_client()
        extra_params = {"cl_ord_id": client_order_id}
        for fetch, key in self._native_client_id_queries(user_client):
            response = await self._with_retry(
                fetch,
                extra_params=extra_params,
                retry_network_errors=False,
                egress_kind="private_idempotent_read",
                egress_operation=f"native_find_order_by_client_id_{key}",
                egress_target=spot_sdk_proxy_target(user_client),
            )
            response_dict = cast(dict[str, Any], response)
            orders = self._native_order_set(response_dict, key, client_order_id)
            match = self._matching_native_client_order(orders, key, client_order_id, symbol)
            if match is not None:
                return match
            if key == "closed":
                self._ensure_closed_orders_exhaustive(response_dict, orders, client_order_id)
        return None

    def _native_client_id_queries(
        self, user_client: User
    ) -> tuple[tuple[Callable[..., dict[str, Any]], str], ...]:
        """Given a native user client, when verifying id, then return query order.

        Args:
            user_client: Native Kraken User REST client.

        Returns:
            Open-order query followed by closed-order query.

        Raises:
            This helper does not raise directly.
        """
        return (
            (user_client.get_open_orders, "open"),
            (user_client.get_closed_orders, "closed"),
        )

    @staticmethod
    def _native_order_set(
        response: dict[str, Any], key: str, client_order_id: str
    ) -> dict[str, Any]:
        """Given a native response, when reading one set, then validate its shape.

        Args:
            response: Native Kraken response payload.
            key: Response key being read, either ``open`` or ``closed``.
            client_order_id: Client id used in the query, for diagnostics.

        Returns:
            Mapping of order txid to native order payload.

        Raises:
            RuntimeError: If the response does not contain an order mapping.
        """
        orders = response.get(key) if isinstance(response, dict) else None
        if not isinstance(orders, dict):
            raise RuntimeError(
                f"Kraken returned a malformed {key}-orders set for "
                f"{client_order_id}: cannot answer authoritatively"
            )
        return orders

    def _matching_native_client_order(
        self,
        orders: dict[str, Any],
        key: str,
        client_order_id: str,
        symbol: str,
    ) -> ExchangeOrderSnapshot | None:
        """Given native orders, when scanning, then return the matching client id.

        Args:
            orders: Native order mapping keyed by txid.
            key: Response set name used for diagnostics.
            client_order_id: Client id being verified.
            symbol: Expected native symbol of the matched order.

        Returns:
            Verified order snapshot when the echoed client id matches, else ``None``.

        Raises:
            RuntimeError: For a malformed native payload or unverifiable matching pair.
        """
        for txid, payload in orders.items():
            if not isinstance(payload, dict):
                raise RuntimeError(
                    f"Kraken returned a malformed {key} order entry for "
                    f"{client_order_id}: cannot answer authoritatively"
                )
            if payload.get("cl_ord_id") == client_order_id:
                return self._convert_kraken_user_order(str(txid), payload, symbol)
        return None

    @staticmethod
    def _ensure_closed_orders_exhaustive(
        response: dict[str, Any], orders: dict[str, Any], client_order_id: str
    ) -> None:
        """Given closed-order response, when proving absence, then require exhaustiveness.

        Args:
            response: Native closed-orders response payload.
            orders: Closed orders returned in the response.
            client_order_id: Client id being verified.

        Returns:
            None.

        Raises:
            RuntimeError: If the closed-order count is invalid or disagrees with the rows.
        """
        count = response.get("count")
        if type(count) is not int or count != len(orders):
            raise RuntimeError(
                f"Kraken closed-orders answer for {client_order_id} is not "
                f"provably exhaustive (count={count!r}, rows={len(orders)}): "
                "expected an integer count equal to the number of returned orders"
            )

    async def _fetch_orders_from_exchange(
        self,
        symbol: str | None,
        status: ExchangeOrderStatusEnum | None,
        limit: int | None,
    ) -> list[dict[str, Any]]:
        """Fetch raw order data from exchange via CCXT.

        Args:
            symbol: Filter by trading pair (native format).
            status: If OPEN, fetches only open orders.
            limit: Maximum number of orders to return.

        Returns:
            List of raw CCXT order dictionaries.
        """
        ccxt_symbol = native_to_ccxt(symbol) if symbol else None
        fetch_func = (
            self._ccxt_client.fetch_open_orders
            if status == ExchangeOrderStatusEnum.OPEN
            else self._ccxt_client.fetch_orders
        )
        result: list[dict[str, Any]] = await self._with_retry(
            fetch_func,
            ccxt_symbol,
            None,
            limit,
            retry_network_errors=False,
            egress_kind="private_idempotent_read",
            egress_operation="fetch_orders",
            egress_target=ccxt_proxy_target(self._ccxt_client),
        )
        return result

    async def get_orders(
        self,
        symbol: str | None = None,
        status: ExchangeOrderStatusEnum | None = None,
        limit: int | None = None,
    ) -> list[ExchangeOrderSnapshot]:
        """Fetch multiple orders with optional filtering.

        Args:
            symbol: Filter by trading pair.
            status: Filter by order status (OPEN, CLOSED, etc.).
            limit: Maximum number of orders to return.

        Returns:
            List of order snapshots.

        Raises:
            RuntimeError: If API credentials are missing.
            Exception: If orders fetch fails.
        """
        if not self.api_key or not self.api_secret:
            raise RuntimeError(_CREDENTIALS_REQUIRED_MSG)
        try:
            orders_data = await self._fetch_orders_from_exchange(symbol, status, limit)
            orders = [self._convert_ccxt_order(order) for order in orders_data]
            if status:
                orders = [order for order in orders if order.status == status]
            return orders
        except Exception as e:
            logger.error(f"Failed to get orders: {e}")
            raise

    async def get_balance(self, currency: str | None = None) -> dict[str, AccountBalance]:
        """Fetch account balances.

        Args:
            currency: Filter by specific currency (e.g., 'BTC', 'USD').

        Returns:
            Dictionary of currency to balance info.

        Raises:
            RuntimeError: If API credentials are missing.
            Exception: If balance fetch fails.
        """
        if not self.api_key or not self.api_secret:
            raise RuntimeError("API credentials required for balance")
        try:
            balance_data = await self._with_retry(
                self._ccxt_client.fetch_balance,
                retry_network_errors=False,
                egress_kind="private_idempotent_read",
                egress_operation="fetch_balance",
                egress_target=ccxt_proxy_target(self._ccxt_client),
            )
            balances = {}
            for curr, data in balance_data.items():
                if curr in ["free", "used", "total", "info", "timestamp", "datetime"]:
                    continue
                if not isinstance(data, dict):
                    continue
                balances[curr] = AccountBalance(
                    currency=curr,
                    free=float(data.get("free", 0)),
                    used=float(data.get("used", 0)),
                    total=float(data.get("total", 0)),
                )
            if currency:
                return {
                    currency: balances.get(
                        currency, AccountBalance(currency, float("0"), float("0"), float("0"))
                    )
                }
            return balances
        except Exception as e:
            logger.error(f"Failed to get balance: {e}")
            raise

    async def read_native_balances(self) -> list[NativeBalanceEntry]:
        """Read faithful native per-currency balances (PnL Phase 3).

        Uses the SAME ccxt ``fetch_balance`` egress path as ``get_balance`` but
        applies account-truth STRICTNESS: every currency entry MUST carry finite
        ``total``/``free``/``used`` sub-fields. A missing or non-finite sub-field
        is a corrupt venue envelope and raises ``ValueError`` rather than being
        coerced to ``0`` (which ``get_balance`` does for the order-reconciliation
        plane). Aggregate metadata keys are skipped, but a currency row whose
        value is not a mapping is a corrupt envelope and RAISES (never silently
        dropped into an authoritative observed-empty). A genuinely empty balance
        mapping yields an empty list (observed-empty), never a fabricated zero
        entry. Kraken spot always exposes a faithful free/used split, so no
        entry carries a null sub-field.

        Returns:
            One faithful ``NativeBalanceEntry`` per venue-reported currency.

        Raises:
            RuntimeError: When API credentials are not configured.
            ValueError: When any currency entry omits or reports a non-finite
                ``total``/``free``/``used`` sub-field.
        """
        if not self.api_key or not self.api_secret:
            raise RuntimeError(_NATIVE_BALANCE_CREDENTIALS_MSG)
        with background_private_reads():
            balance_data = await self._with_retry(
                self._ccxt_client.fetch_balance,
                retry_network_errors=False,
                egress_kind="private_idempotent_read",
                egress_operation="fetch_balance",
                egress_target=ccxt_proxy_target(self._ccxt_client),
            )
        entries: list[NativeBalanceEntry] = []
        for currency, data in balance_data.items():
            if currency in _NATIVE_BALANCE_AGGREGATE_KEYS:
                continue
            entries.append(_parse_native_balance_entry(currency, data))
        return entries

    async def read_native_positions(self) -> list[OpenPositionSnapshot]:
        """Read faithful Kraken spot-margin positions with strict validation.

        Uses ccxt ``fetch_positions`` through the same authenticated,
        private-idempotent egress route as native balances. The pinned adapter
        requests Kraken ``OpenPositions`` with calculations and market
        consolidation, then retains the venue row under ``info``. Every row
        must carry a resolvable symbol, an exact raw buy/sell direction, and
        finite ``vol``/``vol_closed``/``cost``/``value``/``net`` values. When
        ``vol_closed == 0``, live ``size`` is ``vol`` and both ``entry_price``
        and ``mark_price`` use that single shared denominator. A row with
        ``vol_closed > 0`` raises because Kraken's cost/value basis after a
        partial close has not been measured faithfully. The response
        acquisition time is the snapshot timestamp because consolidated rows
        carry no trade timestamp.

        Kraken exposes no accrued rollover amount: ``unrealized_funding`` is
        explicitly ``0.0`` meaning "no separately venue-reported
        unrealized-funding component", NOT "no carrying cost". ``net`` maps
        wholly to ``unrealized_pnl``. ``vol_closed``, the opening ``fee``, and
        ``rollovertm`` are retained on the snapshot as evidence and are not
        estimated, prorated, or relabelled as funding. A positive ``vol_closed``
        still raises because the cost/value basis after a partial close is
        unverified.

        A genuine empty list is authoritative observed-empty. Any malformed
        envelope raises so the observer records a position failure instead.
        That failure text enters the account observation's shared ``error``
        column even when balances succeeded; consumers must use
        ``balance_status`` and ``position_status`` rather than treating a
        non-null shared error as proof that the balance read failed.

        Returns:
            Faithful open-position snapshots, or an empty list when Kraken
            reports no open margin positions.

        Raises:
            RuntimeError: When API credentials are not configured.
            ValueError: When the positions envelope or any row is malformed,
                partially closed, missing a required field, or carries a
                non-finite number.
        """
        if not self.api_key or not self.api_secret:
            raise RuntimeError(_NATIVE_POSITION_CREDENTIALS_MSG)
        with background_private_reads():
            positions_data = await self._with_retry(
                self._ccxt_client.fetch_positions,
                retry_network_errors=False,
                egress_kind="private_idempotent_read",
                egress_operation="fetch_positions",
                egress_target=ccxt_proxy_target(self._ccxt_client),
            )
        if not isinstance(positions_data, list):
            raise ValueError(_NATIVE_POSITION_MALFORMED_ENVELOPE_MSG)
        observed_at = datetime.now(UTC)
        return [_parse_native_position_entry(position, observed_at) for position in positions_data]

    async def read_venue_ledger_page(self, start: int, end: int, offset: int) -> KrakenLedgerPage:
        """Read one Kraken Ledgers page through this client's private nonce.

        Args:
            start: Inclusive window start as a unix second.
            end: Inclusive window end as a unix second.
            offset: Newest-first ``ofs`` inside the frozen window.

        Returns:
            The page entries and Kraken's window count.

        Raises:
            RuntimeError: When API credentials are missing.
            KrakenLedgerPermissionMissingError: When the key cannot query ledgers.
            ValueError: When the envelope is malformed.
        """
        return await self._read_private_ledger_payload(
            self._get_ledger_ccxt_client().privatePostLedgers,
            {"start": start, "end": end, "ofs": offset},
            "privatePostLedgers",
            parse_ledgers_payload,
        )

    async def read_venue_ledger_cursor_page(
        self, start: int, end: int, cursor: str | None = None
    ) -> KrakenLedgerCursorPage:
        """Read one cursor page through the same budgeted private Ledgers client.

        CCXT's private Kraken path uses nested form encoding, so pass the lowercase
        boolean wire literal explicitly.

        Args:
            start: Exclusive Unix second at the start of the original request window.
            end: Inclusive Unix second at the end of the original request window.
            cursor: Previous page's opaque token, or None for the initial page.

        Returns:
            The page entries and an optional next token for the same bounds.

        Raises:
            RuntimeError: When API credentials are missing.
            KrakenLedgerPermissionMissingError: When the key cannot query ledgers.
            KrakenLedgerRequestTimeoutError: When a bounded observer page times out.
            ValueError: When the request token or response envelope is malformed.
        """
        params: dict[str, object] = {"start": start, "end": end, "with_cursor": "true"}
        token = parse_ledger_cursor_token(cursor)
        if token is not None:
            params["cursor"] = token
        if _OBSERVER_GUARD.get() is not None:
            try:
                return await self._read_cut("Ledgers", parse_ledgers_cursor_payload, params)
            except TimeoutError as exc:
                if isinstance(exc.__cause__, ccxt.RequestTimeout):
                    raise KrakenLedgerRequestTimeoutError(str(exc)) from exc
                raise
        return await self._read_private_ledger_payload(
            self._get_ledger_ccxt_client().privatePostLedgers,
            params,
            "privatePostLedgers",
            parse_ledgers_cursor_payload,
        )

    async def read_wallet_account_id(self, *, queue: bool = True) -> str:
        """Read the account behind this client's API key.

        Kraken documents ``iban`` in GetApiKeyInfo as the internal IBAN of the
        account linked to the key, and the call needs no key permission. A
        rotated key of the same account returns the same value. The answer is
        kept for the life of the client because its key never changes.

        Args:
            queue: Whether to wait for the private REST lock on a cache miss.

        Returns:
            The internal account identifier.
        """
        if not queue and _OBSERVER_GUARD.get() is not None:
            return await self.read_cut_account_id()
        if self._wallet_account_id is None:
            result = await self._read_oneshot_private_result("GetApiKeyInfo", {}, queue=queue)
            self._wallet_account_id = self._validated_account_id(result)
        return self._wallet_account_id

    @staticmethod
    def _validated_account_id(result: dict[str, object]) -> str:
        """Accept only a complete Kraken account identifier."""
        account_id = result.get("iban")
        if not isinstance(account_id, str) or not _WALLET_ACCOUNT_ID.fullmatch(account_id):
            raise ValueError("Kraken did not identify the account of this API key")
        return account_id

    async def read_wallet_open_orders(self) -> tuple[WalletVenueOrder, ...]:
        """Read the complete native Kraken working set, or fail if any order is unreadable.

        Returns:
            Every open order of the account, including orders placed elsewhere.

        Raises:
            ValueError: If the product or the open size of any order is unknown.
        """
        orders = await self.read_wallet_working_orders()
        if orders.unreadable:
            first = orders.unreadable[0]
            raise ValueError(f"Cannot read Kraken order {first.exchange_id}: {first.reason}")
        return orders.readable

    async def read_wallet_working_orders(self) -> WalletWorkingOrders:
        """Read the complete native Kraken working set without CCXT status filtering.

        One order that somebody placed by hand, for example with an attached
        close order, must not hide the rest of the account. It is named instead.

        Returns:
            Every open order of the account, including orders placed elsewhere.

        Raises:
            ValueError: If an unreadable order may be one of Snapper's own.
        """
        result = await self._read_oneshot_private_result("OpenOrders", {})
        rows = self._native_order_set(result, "open", "wallet exposure")
        readable: list[WalletVenueOrder] = []
        unreadable: list[WalletUnreadableOrder] = []
        for txid, row in rows.items():
            try:
                readable.append(self._wallet_open_order(txid, row))
            except ValueError as exc:
                unreadable.append(self._unreadable_foreign_order(txid, row, exc))
        return WalletWorkingOrders(tuple(readable), tuple(unreadable))

    def _unreadable_foreign_order(
        self, txid: object, row: object, error: ValueError
    ) -> WalletUnreadableOrder:
        """Name an order placed elsewhere, or raise the error when it may be Snapper's own.

        Snapper gives each of its orders a client ID, and a person who trades on
        Kraken's own page gives none.
        """
        if not isinstance(txid, str) or not txid or not isinstance(row, dict):
            raise error
        if row.get("cl_ord_id"):
            raise error
        pair = _mapping_string_value(_kraken_user_order_descr(row), "pair")
        return WalletUnreadableOrder(txid, str(error), self._resolve_oneshot_open_order_pair(pair))

    def _wallet_open_order(self, txid: object, row: object) -> WalletVenueOrder:
        """Reject an open order whose remaining base quantity cannot be established."""
        report = self._wallet_order_report(txid, row)
        order = cast(dict[str, object], row)
        flags = order.get("oflags")
        if (
            not report.working
            or report.filled is None
            or not isinstance(flags, str)
            or "viqc" in flags.split(",")
            or _kraken_user_order_descr(order).get("close")
        ):
            raise ValueError("Kraken working order status, units or attached order are unsupported")
        return WalletVenueOrder(
            _mapping_string_value(order, "cl_ord_id") or None,
            report.terms,
            report.filled,
            report.exchange_id,
        )

    def _wallet_order_report(self, txid: object, row: object) -> WalletOrderReport:
        """Parse one raw order and keep a missing executed quantity as missing."""
        if not isinstance(txid, str) or not txid or not isinstance(row, dict):
            raise ValueError("Malformed Kraken wallet order")
        status = row.get("status")
        if status not in _WALLET_WORKING_STATUSES | _WALLET_TERMINAL_STATUSES:
            raise ValueError("Unknown Kraken wallet order status")
        descr = _kraken_user_order_descr(row)
        order_type = _mapping_string_value(descr, "ordertype")
        terms = WalletOrderTerms(
            self._resolve_oneshot_open_order_pair(_mapping_string_value(descr, "pair")) or "",
            _mapping_string_value(descr, "type"),
            order_type,
            wallet_decimal(row.get("vol")),
            wallet_decimal(descr.get("price")) if order_type == "limit" else None,
            _wallet_order_leverage(descr.get("leverage")),
        )
        filled = None if row.get("vol_exec") is None else wallet_decimal(row["vol_exec"])
        if filled is not None and filled > terms.quantity:
            raise ValueError("Kraken wallet order executed more than its volume")
        return WalletOrderReport(txid, terms, status in _WALLET_WORKING_STATUSES, filled)

    async def read_wallet_order_report(self, client_order_id: str) -> WalletOrderReport | None:
        """Ask Kraken for one order by its client ID, in open and then closed orders.

        Open orders are read first, so an order that closes between the two
        reads is still found. An answer that contains any other order means the
        filter was not applied, and an answer without an exact count may be
        paged. Neither can prove that the order is absent.

        Args:
            client_order_id: Client ID the order was sent with.

        Returns:
            Kraken's report, or None when both sets are proven not to hold it.

        Raises:
            ValueError: If an answer is ambiguous or malformed.
            RuntimeError: If an answer is malformed or may be incomplete.
        """
        for operation, key in _WALLET_ORDER_SETS:
            result = await self._read_oneshot_private_result(
                operation, {"cl_ord_id": client_order_id}
            )
            rows = self._native_order_set(result, key, client_order_id)
            if key == "closed":
                self._ensure_closed_orders_exhaustive(result, rows, client_order_id)
            if rows:
                ((txid, row),) = rows.items()
                if not isinstance(row, dict) or row.get("cl_ord_id") != client_order_id:
                    raise ValueError("Kraken answered a client ID lookup with another order")
                return self._wallet_order_report(txid, row)
        return None

    def _wallet_currency_code(self, raw_asset: str) -> str | None:
        """Decode a Kraken balance key without allowing empty parts or extra suffixes."""
        if not _WALLET_CURRENCY_CODE.fullmatch(raw_asset):
            return None
        code = self._ccxt_client.safe_currency_code(raw_asset)
        if not isinstance(code, str) or not _WALLET_CURRENCY_CODE.fullmatch(code):
            return None
        return code

    def _unresolved_currency_key(self, raw_asset: str) -> str:
        """Map an unambiguous outer-whitespace or single-trailing-dot key, else unnamed."""
        stripped = raw_asset.strip()
        candidate = stripped[:-1] if stripped.endswith(".") else stripped
        return self._wallet_currency_code(candidate) or UNNAMED_WALLET_ASSET

    def _record_unresolved_spot_asset(
        self,
        raw_asset: str,
        seen: set[str],
        held: dict[str, Decimal],
        unresolved: dict[str, str],
    ) -> None:
        """Record a malformed Kraken balance key and strip any usable balance for that identity."""
        target = self._unresolved_currency_key(raw_asset)
        if target != UNNAMED_WALLET_ASSET:
            seen.add(target)
            held.pop(target, None)
        unresolved.setdefault(target, "Invalid Kraken currency code")

    async def read_wallet_spot_totals(self) -> WalletSpotTotals:
        """Read exact authenticated native balance totals and isolate corrupt rows.

        The settlement currency is left out when finite. It is not exposure, and
        margin fees may take its balance below zero. Zero rows are omitted after
        validating key uniqueness and numeric format. Any negative, malformed or
        duplicate row is recorded in ``unresolved`` under its canonical identity
        with zero usable quantity, so unrelated exits continue while affected or
        exposure-increasing orders fail closed.

        Returns:
            Positive non-settlement balances by canonical currency and any
            unresolved currency rows.
        """
        result = await self._read_oneshot_private_result("Balance", {})
        seen: set[str] = set()
        held: dict[str, Decimal] = {}
        unresolved: dict[str, str] = {}
        for raw_asset, raw_amount in result.items():
            asset = self._wallet_currency_code(raw_asset)
            if asset is None:
                self._record_unresolved_spot_asset(raw_asset, seen, held, unresolved)
                continue
            if asset in seen:
                unresolved[asset] = "Kraken reports it under two names"
                held.pop(asset, None)
                continue
            seen.add(asset)
            if asset == SETTLEMENT_CURRENCY:
                if not _is_finite_signed_balance(raw_amount):
                    unresolved[asset] = "Invalid settlement balance"
                continue
            try:
                amount = wallet_decimal(raw_amount)
            except ValueError as exc:
                unresolved[asset] = str(exc)
                continue
            if amount:
                held[asset] = amount
        return WalletSpotTotals(held, unresolved)

    async def read_account_balances(self) -> dict[str, Decimal]:
        """Read every account balance, with EUR and the amounts held by open orders.

        Kraken documents Balance as "all cash balances, net of pending
        withdrawals". It does not subtract amounts that open orders hold.
        The loss sampler reads this in the background, so it never queues.

        Returns:
            Signed units by canonical asset.

        Raises:
            PrivateRestBusyError: When another private call holds the connection.
            ValueError: When two entries name one asset or an amount is no number.
        """
        with loss_guard_reads():
            result = await self._read_oneshot_private_result("Balance", {}, queue=False)
        balances: dict[str, Decimal] = {}
        for raw_asset, raw_amount in result.items():
            asset = self._wallet_currency_code(raw_asset)
            if asset is None or asset in balances:
                raise ValueError("Ambiguous Kraken balance asset")
            if not _is_finite_signed_balance(raw_amount):
                raise ValueError("Nonfinite Kraken balance")
            balances[asset] = Decimal(str(raw_amount))
        return balances

    async def _read_cut[ResultT](
        self,
        endpoint: CutEndpoint,
        parse: Callable[[object], ResultT],
        query: dict[str, object] | None = None,
    ) -> ResultT:
        """Keep the deadline inside the private invocation, even after caller cancellation.

        A cut has its own operation names. The key lookup must leave an extra
        counter point for an order that still needs the ID if this lookup fails.
        """

        async def send(params: dict[str, object]) -> object:
            """Start the deadline at lock acquisition, including the first scheduling delay."""
            _check_observer_order()
            can_send = _LEDGER_RETRY_CAN_SEND.get()
            if endpoint == "Ledgers" and can_send is not None:
                _check_ledger_retry_window(can_send)

                def admit_retry() -> None:
                    """Check the latest cutoff before charging for the HTTP request."""
                    _check_observer_order()
                    _check_ledger_retry_window(can_send)
                    self._call_counter.add(self._call_counter.limit.points("privatePostLedgers"))

                return await read_cut_payload(
                    self._get_ledger_ccxt_client(),
                    endpoint,
                    params,
                    started_at=self._private_rest_started,
                    before_send=admit_retry,
                )
            return await read_cut_payload(
                self._get_ledger_ccxt_client(),
                endpoint,
                params,
                started_at=self._private_rest_started,
            )

        return await self._read_private_ledger_payload(
            send,
            query or {},
            "privatePostLedgers" if endpoint == "Ledgers" else f"cut:{endpoint}",
            parse,
            egress_kind="private_direct_read",
        )

    async def read_cut_account_id(self) -> str:
        """Identify the account without queueing behind any pending private request.

        Returns:
            The same validated identifier used by the order path.
        """
        if self._wallet_account_id is None:
            result = await self._read_cut("GetApiKeyInfo", parse_kraken_private_result)
            self._wallet_account_id = self._validated_account_id(result)
        return self._wallet_account_id

    async def read_cut_trade_balance(self) -> KrakenTradeBalance:
        """Read margin totals within a single background request deadline.

        Returns:
            The same trade balance fields as a regular ledger observation.
        """
        return await self._read_cut("TradeBalance", parse_trade_balance_payload)

    async def read_account_reply(self, reply: KrakenAccountReply) -> dict[str, object]:
        """Read one reply about the account in the background, as Kraken sent it.

        The ledger comparison follows raw asset codes and exact texts, which the
        converting readers don't keep. The read gives up instead of getting in line
        behind another private call. An order that arrives while the read is under
        way waits for its answer, because Kraken needs the requests of a key in order.

        Args:
            reply: Name of the private endpoint.

        Returns:
            The result object of the reply.

        Raises:
            PrivateRestBusyError: When another private call holds the connection.
            KrakenLedgerPermissionMissingError: When the key cannot query the endpoint.
            ValueError: When Kraken returned an error or the result is malformed.
        """
        return await self._read_cut(reply, parse_kraken_private_result)

    def ledger_asset(self, asset: str) -> str:
        """Decode the asset of a ledger entry like the asset of a balance.

        Args:
            asset: Kraken asset code.

        Returns:
            Canonical asset code.
        """
        return self._oneshot_currency_code(asset)

    async def read_wallet_margin_sizes(self) -> dict[str, WalletMarginSize]:
        """Read the gross long and short size of every open margin pair.

        Returns:
            Remaining base units on each side, never netted.
        """
        result = await self._read_oneshot_private_result("OpenPositions", {})
        sizes: dict[str, WalletMarginSize] = {}
        for raw in result.values():
            native, side, remaining = self._wallet_margin_position(raw)
            size = sizes.get(native, WalletMarginSize())
            sizes[native] = (
                replace(size, long=size.long + remaining)
                if side == "buy"
                else replace(size, short=size.short + remaining)
            )
        return sizes

    def _wallet_margin_position(self, raw: object) -> tuple[str, str, Decimal]:
        """Read pair, side and unclosed base units of one position."""
        if not isinstance(raw, dict):
            raise ValueError("Malformed Kraken margin position")
        native = self._resolve_oneshot_open_order_pair(_mapping_string_value(raw, "pair"))
        side = _mapping_string_value(raw, "type")
        if native is None or side not in {"buy", "sell"}:
            raise ValueError("Unidentified Kraken margin position")
        opened, closed = wallet_decimal(raw.get("vol")), wallet_decimal(raw.get("vol_closed"))
        if not opened or closed > opened:
            raise ValueError("Invalid Kraken margin position quantities")
        return native, side, opened - closed

    def _resolve_oneshot_open_order_pair(self, pair: str) -> str | None:
        """Resolve a raw Kraken pair to a native spot symbol.

        Checks the loaded CCXT spot catalog and ``marketsByAltname`` map first;
        when an entry is present and non-spot or malformed it fails closed
        immediately, while a cache miss falls through to
        :func:`kraken_rest_to_native`.

        Args:
            pair: Raw pair name, usually a Kraken altname such as ``XBTUSD``
                or an AssetPairs ID such as ``XXBTZUSD``.

        Returns:
            Native symbol, or None when unknown or unclassifiable.
        """
        if not pair:
            return None
        markets = getattr(self._ccxt_client, "markets", None)
        options = getattr(self._ccxt_client, "options", None)
        altname_map = options.get("marketsByAltname") if isinstance(options, Mapping) else None
        matched, resolved = _lookup_loaded_spot_market(
            markets if isinstance(markets, Mapping) else None,
            altname_map if isinstance(altname_map, Mapping) else None,
            pair,
        )
        if matched:
            return resolved
        try:
            return kraken_rest_to_native(pair)
        except ValueError:
            return None

    supports_native_order_fills: bool = True

    async def get_native_order_fills(
        self, order_id: str, symbol: str | None = None, *, confirmed_margin_close: bool = False
    ) -> list[VenueOrderFill] | None:
        """Read complete per-fill records and native ledger fees for ``order_id``.

        Args:
            order_id: Exact Kraken order identifier (``txid``).
            symbol: Optional native symbol for matching Kraken's trade pair.
            confirmed_margin_close: The tracked request was leveraged and reduce-only.

        Returns:
            Chronologically ordered :class:`VenueOrderFill` records, or ``None``
            while Kraken's order, trade, or ledger books are incomplete.
        """

        def _resolve_fill_pair(pair: str) -> str | None:
            """Match the trade's native pair to the instrument on the tracked order."""
            native = self._resolve_oneshot_open_order_pair(pair)
            return native if symbol is None or native == symbol else None

        return await read_kraken_order_fills(
            self._read_oneshot_private_result,
            order_id,
            self._oneshot_currency_code,
            resolve_pair=_resolve_fill_pair,
            confirmed_margin_close=confirmed_margin_close,
        )

    async def verify_oneshot_quote_fees(
        self, exchange_order_id: str, instrument: str, quantity: Decimal
    ) -> bool | None:
        """Read actual ledger debits through the executor's private Kraken client.

        Args:
            exchange_order_id: Exact venue order ID of one journaled leg.
            instrument: Native cash spot pair.
            quantity: Exact filled base quantity of the leg.

        Returns:
            True for complete quote-only evidence, False for a non-quote fee,
            or None when Kraken has yet to supply the full trade ledger.
        """
        return await read_oneshot_quote_fee_evidence(
            self._read_oneshot_private_result,
            exchange_order_id,
            instrument,
            quantity,
            self._oneshot_currency_code,
        )

    def _oneshot_currency_code(self, asset: str) -> str:
        """Decode a Kraken REST currency identifier."""
        return str(self._ccxt_client.safe_currency_code(asset))

    async def _read_oneshot_private_result(
        self,
        operation: KrakenPrivateLookupOperation,
        params: dict[str, object],
        *,
        queue: bool = True,
    ) -> dict[str, object]:
        """Run an authenticated spot lookup under the executor's private REST lock.

        An order or its proof waits for these reads, so they queue for the
        lock like the order itself. The caller limits the time. While one is
        queued, background readers see a busy connection and stand back.

        If Kraken refuses such a read because of too many requests, it is sent
        once more. The refusal has filled the call counter, so the second try
        waits until there is room again.
        """
        method = f"privatePost{operation}"
        client = self._get_ledger_ccxt_client()
        call = getattr(client, method)

        def exact_call(query: dict[str, object]) -> object:
            """Set a short socket timeout only while the private turn owns the client."""
            original_timeout = client.timeout
            client.timeout = min(original_timeout, 1_000)
            try:
                return call(query)
            finally:
                client.timeout = original_timeout

        read = partial(
            self._read_private_ledger_payload,
            exact_call if _EXACT_TRADE_GROUP_READ.get() else call,
            params,
            method,
            parse_kraken_private_result,
            egress_kind="private_direct_read",
        )
        token = _QUEUED_LEDGER_READ.set(queue)
        try:
            try:
                return await read()
            except ccxt.NetworkError as exc:
                if not queue or not is_call_limit_refusal(exc):
                    raise
            logger.warning(f"Kraken refused {method} for too many requests, sending it once more")
            return await read()
        finally:
            _QUEUED_LEDGER_READ.reset(token)

    async def read_spot_trade_group_lookup(
        self, operation: KrakenPrivateLookupOperation, params: dict[str, object]
    ) -> dict[str, object]:
        """Read exact decimals for a Spot trade group without delaying higher-priority reads.

        Args:
            operation: Native order or trade history endpoint.
            params: Exact order or trade identifiers and their requested evidence.

        Returns:
            The native result map with JSON fractional numbers preserved as decimals.

        Raises:
            ValueError: If the operation is outside the trade-group history lookup.
        """
        if operation not in {"QueryOrders", "QueryTrades"}:
            raise ValueError("Unsupported Kraken Spot trade group history lookup")
        wire_params = {
            key: str(value).lower() if isinstance(value, bool) else value
            for key, value in params.items()
        }
        token = _EXACT_TRADE_GROUP_READ.set(True)
        try:
            return await self._read_oneshot_private_result(operation, wire_params, queue=False)
        finally:
            _EXACT_TRADE_GROUP_READ.reset(token)

    async def read_trade_balance(self) -> KrakenTradeBalance:
        """Read Kraken TradeBalance through this client's private nonce.

        Returns:
            Evidence fields ``eb``, ``tb``, ``m``, ``n``, ``c``, ``v``, and ``ml``.

        Raises:
            RuntimeError: When API credentials are missing.
            KrakenLedgerPermissionMissingError: When the key cannot query the endpoint.
            ValueError: When the envelope is malformed.
        """
        if _OBSERVER_GUARD.get() is not None:
            return await self.read_cut_trade_balance()
        return await self._read_private_ledger_payload(
            self._get_ledger_ccxt_client().privatePostTradeBalance,
            {},
            "privatePostTradeBalance",
            parse_trade_balance_payload,
        )

    async def read_eur_trade_balance(self) -> KrakenTradeBalance:
        """Read TradeBalance valued in EUR.

        Returns:
            Evidence fields, with every amount in EUR.

        Raises:
            RuntimeError: When API credentials are missing.
            KrakenLedgerPermissionMissingError: When the key cannot query the endpoint.
            ValueError: When the envelope is malformed.
        """
        with loss_guard_reads():
            return await self._read_private_ledger_payload(
                self._get_ledger_ccxt_client().privatePostTradeBalance,
                {"asset": "ZEUR"},
                "privatePostTradeBalance",
                _equity_balance,
            )

    async def _read_private_ledger_payload[PayloadT](
        self,
        func: Callable[..., object],
        params: dict[str, object],
        operation: str,
        parse: Callable[[object], PayloadT],
        *,
        egress_kind: KrakenRestOperationKind = "private_idempotent_read",
    ) -> PayloadT:
        """Call one private read on the dedicated ledger client and parse it.

        The scoped budgeted-read marker keeps both successful and failed
        observations out of trading circuit state. It also selects atomic lock
        skipping, unless the caller marked the read as one that queues.

        Args:
            func: Bound method of this instance's ccxt client.
            params: Endpoint parameters.
            operation: Egress operation name.
            parse: Envelope parser.
            egress_kind: Routing policy for the selected private read.

        Returns:
            The parsed payload.

        Raises:
            RuntimeError: When API credentials are missing.
            PrivateRestBusyError: When the private lock or its wait queue is occupied.
            KrakenLedgerPermissionMissingError: When Kraken denies the read.
            TimeoutError: When the CCXT private request times out.
            ValueError: When the envelope is malformed.
        """
        if not self.api_key or not self.api_secret:
            raise RuntimeError(_LEDGER_CREDENTIALS_MSG)
        token = _BUDGETED_LEDGER_READ.set(True)
        try:
            try:
                payload = await self._with_retry(
                    func,
                    params,
                    retry_network_errors=False,
                    retry_rate_limit_errors=False,
                    egress_kind=egress_kind,
                    egress_operation=operation,
                    egress_target=ccxt_proxy_target(self._get_ledger_ccxt_client()),
                )
            except PrivateRestBusyError:
                raise
            except KrakenLedgerPermissionMissingError:
                raise
            except ccxt.RequestTimeout as exc:
                raise TimeoutError(str(exc)) from exc
            except Exception as exc:
                if is_kraken_ledger_permission_error(exc):
                    raise KrakenLedgerPermissionMissingError(str(exc)) from exc
                raise
        finally:
            _BUDGETED_LEDGER_READ.reset(token)
        return parse(payload)

    def subscribe_ticks(
        self, symbols: list[str], *, req_id: int | None = None
    ) -> AsyncIterator[TickerUpdate]:
        """Subscribe to real-time ticker updates via WebSocket.

        Args:
            symbols: List of symbols or ['*'] for all.
            req_id: Optional request ID for tracking.

        Returns:
            AsyncIterator yielding TickerUpdate for each price change.

        Raises:
            Exception: If subscription fails.
        """
        return self._subscribe_ticks_impl(symbols, req_id=req_id)

    async def _subscribe_ticks_impl(
        self, symbols: list[str], *, req_id: int | None
    ) -> AsyncIterator[TickerUpdate]:
        """Implement WebSocket ticker subscription.

        Args:
            symbols: List of symbols or ['*'] for all.
            req_id: Optional request ID for tracking.

        Yields:
            TickerUpdate for each price change.

        Raises:
            Exception: If subscription fails.
        """
        try:
            await self._ensure_ws_connected()
            assert self._ws_client is not None, _WS_CLIENT_CONNECTED_MSG
            if symbols == ["*"]:
                ws_symbols = ["*"]
            else:
                ws_symbols = [native_to_kraken_websocket(symbol) for symbol in symbols]
            logger.info(f"Subscribing to ticks: {symbols} -> {ws_symbols}")
            async with self._ws_client as ws:
                self._reserve_subscription_id(req_id)
                params = KrakenTickerSubscribeParamsSchema(symbol=ws_symbols).as_params()
                req = SubscriptionRequest(
                    channel="ticker",
                    symbols=tuple(ws_symbols),
                    parameters_json=canonicalise_parameters(cast(dict[str, JsonValue], params)),
                )
                self._subscription_cache[req.key()] = req
                is_wildcard = ws_symbols == ["*"]
                seeded = self._seed_ticker_health(ws_symbols)
                await ws.subscribe(params=params, req_id=req_id)
                logger.info(
                    "Subscribed to {} ticks on kraken/ticker: tracking {} symbol(s) ({})",
                    "wildcard" if is_wildcard else "explicit",
                    seeded,
                    "confirmed; data pending" if is_wildcard else "data/ACK pending",
                )
                try:
                    async for message in iter_ws_queue(
                        self._tick_queue, lambda: self._ws_exception_occurred(ws)
                    ):
                        yield message
                except Exception as e:
                    logger.error(f"Error receiving WebSocket message: {e}")
        except Exception as e:
            logger.error(f"WebSocket tick subscription error: {e}")
            raise

    def trade_live_since(self, ws_symbol: str) -> float | None:
        """Return when a trade stream's current live stretch began, if it is live.

        Args:
            ws_symbol: Wire-format symbol.

        Returns:
            Wall-clock start of the live stretch, or None.
        """
        return self._health_tracker.live_since("trade", ws_symbol)

    def await_trade_replay(self, ws_symbols: list[str]) -> int:
        """Stop treating these trade streams as live until the replay re-confirms them.

        The trade builder also forgets each symbol's history, so the first minute
        that streams again is withheld rather than emitted without its earlier
        trades.

        Args:
            ws_symbols: Wire-format symbols of the trade subscriptions that a
                broken connection carried.

        Returns:
            How many confirmed trade entries now await their replay.
        """
        for ws_symbol in ws_symbols:
            self._trade_retries.pop(ws_symbol, None)
            self._forget_trade_history(ws_symbol)
        return self._health_tracker.await_replay("trade", ws_symbols)

    @cached_property
    def _caller_subscription_ids(self) -> set[int]:
        """Return IDs in the retry range already used by explicit subscriptions."""
        return set()

    def _reserve_subscription_id(self, request_id: int | None) -> None:
        """Exclude caller IDs from retry correlation, even on a concurrent request.

        Args:
            request_id: Explicit subscription ID, when supplied.

        Raises:
            ValueError: If a trade retry already owns this ID. Delayed ACKs from
                that retry must remain distinguishable after a replay.
        """
        if request_id is not None and request_id > _TRADE_RETRY_ID_BASE:
            if (
                request_id <= self._last_trade_retry_id
                and request_id not in self._caller_subscription_ids
            ):
                raise ValueError("Request ID already used by a Spot trade retry")
            self._caller_subscription_ids.add(request_id)

    @cached_property
    def _trade_retries(self) -> dict[str, _TradeRetry]:
        """Return the outstanding per-symbol requests owned by this Spot client."""
        return {}

    def _on_dark_recovery_claimed(
        self, channel: str, symbol: str, *, previous_start: float | None = None
    ) -> None:
        """Hold history in reserve until Kraken answers the first trade probe.

        Args:
            channel: Tracker channel key of the claimed stream.
            symbol: Wire-format symbol of the claimed stream.
            previous_start: Live start before the claim withdrew confirmation.
        """
        if channel != "trade":
            return
        entry = self._health_tracker.pending_attempt(channel, symbol)
        if previous_start is None or self._ws_client is None or entry is None:
            self._forget_trade_history(symbol)
            return
        self._trade_retries[symbol] = _TradeRetry(self._ws_client, entry, previous_start)

    def _discard_trade_retry(self, symbol: str) -> None:
        """Withhold the first traded minute if a pending probe lost its proof.

        Args:
            symbol: Wire-format symbol whose continuity is now uncertain.
        """
        if self._trade_retries.pop(symbol, None) is not None:
            self._forget_trade_history(symbol)

    def _forget_trade_history(self, ws_symbol: str) -> None:
        """Reinstate the trade builder's cold-start guard for one interrupted stream.

        Args:
            ws_symbol: Wire-format symbol of the interrupted trade stream.
        """
        try:
            native = kraken_websocket_to_native(ws_symbol)
        except ValueError:
            return
        self._trade_built_candle_builder.forget_symbol_history(native)

    def _seed_ticker_health(self, ws_symbols: list[str]) -> int:
        """Seed ticker health entries for the subscribed universe.

        The ``ticker`` channel is the only Kraken Spot channel that accepts
        the server-side ``["*"]`` wildcard, so the wildcard path never lists
        the individual symbols it covers. Before this seeding a symbol inside
        the wildcard universe that never streamed a frame had NO tracker entry
        and NO log line, leaving it invisible to both the background health
        loop and the persisted ``instrument_feed_health`` table.

        The wildcard and explicit paths seed DIFFERENT statuses because the
        subscription mechanics differ:

        - Wildcard ``["*"]`` has NO per-symbol ACK; the single ``["*"]``
          subscribe IS the subscription, so each resolved symbol is already
          "confirmed/subscribed" at seed time. Seeding them ``confirmed``
          means a symbol that never streams data is surfaced by
          :meth:`SubscriptionHealthTracker.list_stale_data` (dark detection,
          log-once) and persisted via the feed-health snapshot, but is NEVER
          pending-retried — so no false per-symbol re-subscribe traffic and
          no false ``failed`` state. These entries are seeded
          ``dark_recovery_enabled=False`` so dark auto-recovery also skips
          them: there is no per-symbol ticker subscription to re-issue under
          the wildcard, and the wildcard itself is replayed on reconnect.
          The literal ``"*"`` sentinel is never
          inserted; only the resolved wire symbols are. The universe is
          resolved from :func:`get_available_kraken_symbols` (the same
          market-data-capable set the trade and ohlc channels expand ``["*"]``
          to) and converted to wire format, matching the keys used by
          ``mark_data_seen`` so a later frame keeps the entry fresh.
        - Explicit (non-wildcard) subscribes are real per-symbol subscribes
          confirmed by per-symbol ACKs, so they seed ``pending`` and are
          confirmed (or failed) by the ACK handler as before.

        Args:
            ws_symbols: Wire-format symbols passed to the subscribe call, or
                the literal ``["*"]`` wildcard sentinel.

        Returns:
            Number of ticker entries seeded.
        """
        if ws_symbols == ["*"]:
            universe = [
                native_to_kraken_websocket(symbol) for symbol in get_available_kraken_symbols()
            ]
            for ws_symbol in universe:
                self._health_tracker.mark_confirmed(
                    "ticker", ws_symbol, dark_recovery_enabled=False
                )
            return len(universe)
        for ws_symbol in ws_symbols:
            self._health_tracker.mark_pending("ticker", ws_symbol)
        return len(ws_symbols)

    async def collect_raw_ticker_symbols(self, window_seconds: float) -> dict[str, dict[str, Any]]:
        """Capture raw ticker frames for symbol-updater discovery.

        Subscribes to the wildcard ticker channel ``["*"]`` and records
        the first raw frame seen for each distinct exchange symbol over
        a fixed wall-clock window. The capture runs alongside the
        normal parse pipeline; ``_handle_ticker_data`` records the raw
        symbol BEFORE ``parse_kraken_ticker_list`` filters out frames
        whose ``symbol`` is not mapped to a native form. This is the
        only way to discover product-type listings such as
        ``BTC/USD:BTNL`` (Kraken Bitnomial perpetuals) that are absent
        from REST ``get_asset_pairs`` and CCXT markets.

        Args:
            window_seconds: Wall-clock duration to keep the subscription
                open. Sized 60-120s in the symbol updater because BTNL
                ticker updates are 5-100x less frequent than spot
                updates, so shorter windows miss several pairs.

        Returns:
            Dict mapping the raw exchange symbol string to the first
            ticker frame dict observed for that symbol.

        Raises:
            Exception: If the WebSocket subscription itself fails.
        """
        capture: dict[str, dict[str, Any]] = {}
        previous_capture = self._raw_ticker_capture
        self._raw_ticker_capture = capture
        progress_interval = 15.0
        try:
            await self._ensure_ws_connected()
            assert self._ws_client is not None, _WS_CLIENT_CONNECTED_MSG
            async with self._ws_client as ws:
                params = KrakenTickerSubscribeParamsSchema(symbol=["*"]).as_params()
                await ws.subscribe(params=params)
                logger.info(
                    "Raw ticker capture: subscribed to wildcard, holding {:.0f}s "
                    "to observe low-frequency symbols",
                    window_seconds,
                )
                elapsed = 0.0
                while elapsed < window_seconds:
                    step = min(progress_interval, window_seconds - elapsed)
                    await asyncio.sleep(step)
                    elapsed += step
                    if elapsed < window_seconds:
                        logger.info(
                            "Raw ticker capture: {} symbols seen so far ({:.0f}/{:.0f}s)",
                            len(capture),
                            elapsed,
                            window_seconds,
                        )
        finally:
            self._raw_ticker_capture = previous_capture
        logger.info(
            "Raw ticker capture complete: {} distinct symbols in {:.0f}s",
            len(capture),
            window_seconds,
        )
        return capture

    def subscribe_candles(
        self,
        symbols: list[str],
        timeframe: str = "1m",
        *,
        req_id: int | None = None,
    ) -> AsyncIterator[CandleUpdate]:
        """Subscribe to real-time OHLC candle updates.

        Args:
            symbols: List of symbols or ['*'] for all.
            timeframe: Candle interval (e.g., '1m', '1h').
            req_id: Optional request ID.

        Returns:
            AsyncIterator yielding CandleUpdate for each candle change.

        Raises:
            Exception: If subscription fails.
        """
        return self._subscribe_candles_impl(symbols, timeframe=timeframe, req_id=req_id)

    async def _subscribe_candles_impl(
        self,
        symbols: list[str],
        *,
        timeframe: str,
        req_id: int | None,
    ) -> AsyncIterator[CandleUpdate]:
        """Implement WebSocket candle subscription.

        Args:
            symbols: List of symbols or ['*'] for all.
            timeframe: Candle interval (e.g., '1m', '1h').
            req_id: Optional request ID.

        Yields:
            CandleUpdate for each candle change.

        Raises:
            Exception: If subscription fails.
        """
        try:
            await self._ensure_ws_connected()
            ws_client = self._connected_ws_client()
            native_syms = self._expand_spot_symbols(
                symbols,
                channel_label=f"{timeframe} candles",
                wildcard_note="Kraken Spot ohlc channel does not accept '*'",
            )
            ws_symbols = [native_to_kraken_websocket(symbol) for symbol in native_syms]
            interval = self._candle_interval(timeframe)
            channel_key = f"ohlc:{interval_to_label(interval)}"
            self._ensure_candle_queue(interval)
            logger.info(
                f"Subscribing to {timeframe} candles: {len(ws_symbols)} symbols in "
                f"{self._chunk_count(len(ws_symbols), _CANDLE_SUBSCRIBE_CHUNK_SIZE)} "
                f"chunks of <={_CANDLE_SUBSCRIBE_CHUNK_SIZE}"
            )
            async with ws_client as ws:
                await self._subscribe_candle_chunks(ws, ws_symbols, interval, channel_key, req_id)
                logger.info(
                    "Subscribed to {} candles on kraken/{}: "
                    "tracking {} symbol(s) (data/ACK pending)",
                    timeframe,
                    channel_key,
                    len(ws_symbols),
                )
                async for message in self._iter_candle_messages(ws, interval):
                    yield message
        except Exception as e:
            logger.error(f"WebSocket candle subscription error: {e}")
            raise

    def subscribe_trade_built_candles(
        self,
        symbols: list[str],
        timeframe: str = "1m",
    ) -> AsyncIterator[CandleUpdate]:
        """Stream trade-built 1m candles synthesized from the spot trade feed.

        Phase-4 SHADOW path: spot 1m candles built locally from the
        already-consumed trade stream (mirroring Kraken futures/equities),
        for a live A/B against the venue-native ``ohlc:1m``. This NEVER
        subscribes to Kraken again and NEVER touches the native candle
        queues (:attr:`_candle_queues`); it only starts the local aggregator
        and yields completed buckets from the dedicated trade-built queue.

        Args:
            symbols: Native symbols (advisory; the builder emits a candle for
                every symbol whose trades it has actually folded).
            timeframe: Candle interval. Only ``"1m"`` is supported.

        Returns:
            AsyncIterator yielding ``CandleUpdate`` for each completed
            1-minute trade-built bucket.

        Raises:
            ValueError: When ``timeframe`` is not ``"1m"``.
        """
        return self._subscribe_trade_built_candles_impl(symbols, timeframe)

    async def _subscribe_trade_built_candles_impl(
        self,
        symbols: list[str],
        timeframe: str,
    ) -> AsyncIterator[CandleUpdate]:
        """Yield trade-built 1m candles from the dedicated shadow queue.

        Starts the background :meth:`_trade_built_candle_aggregator` task on
        first call and cancels it cleanly on iterator close so a publisher
        shutdown does not leak the task.

        Args:
            symbols: Native symbols (advisory; see
                :meth:`subscribe_trade_built_candles`).
            timeframe: Candle interval. Must be ``"1m"``.

        Yields:
            ``CandleUpdate`` for each completed 1-minute trade-built bucket.

        Raises:
            ValueError: When ``timeframe`` is not ``"1m"``.
        """
        if timeframe != "1m":
            raise ValueError(
                f"Kraken spot trade-built candles only support 1m "
                f"(synthesized from trades). Got {timeframe!r}."
            )
        async with contextlib.aclosing(self._trade_built_items()) as items:
            async for item in items:
                if isinstance(item, CandleUpdate):
                    yield item
                elif isinstance(item, TradeCandleBreak):
                    logger.warning(
                        "trade-built candle stream break ({}): {} bars lost from {} to {}",
                        item.reason.value,
                        item.lost_bars,
                        item.lost_from,
                        item.lost_through,
                    )

    def subscribe_trade_built_stream(self, symbols: list[str]) -> AsyncIterator[TradeCandleItem]:
        """Stream trade-built 1m bars together with their marks and breaks.

        The live candle consumer in trade-built mode reads this stream: a mark
        is the in-band boundary its completion follows, and a break replaces
        items the queue lost. Only one of this stream and
        :meth:`subscribe_trade_built_candles` runs at a time.

        Args:
            symbols: Native symbols (advisory; see
                :meth:`subscribe_trade_built_candles`).

        Returns:
            AsyncIterator yielding bars, marks and breaks in queue order.
        """
        del symbols
        return self._trade_built_items()

    async def _trade_built_items(self) -> AsyncGenerator[TradeCandleItem]:
        """Yield the trade-built queue's items, turning an overflow into a break.

        Starts the background producer on first call and cancels it cleanly on
        iterator close, so a publisher shutdown does not leak the task.

        Yields:
            Bars and marks in queue order; before the next dequeue, a break the
            client detected on its own socket, then a break for items the queue
            refused. A reset detected while this iterator waits for an item is
            yielded before that item, which already belongs to the new
            generation because the reset emptied the queue.

        The newest iterator owns the shared flag and producer. A failed
        consumer's iterator can be closed long after its replacement started,
        because the raised error keeps it alive until a garbage collection, so
        an iterator that no longer owns them leaves them alone. An owner that
        closes stops trade folding, and the next iterator starts a new
        generation, because the minutes in between lack trades.
        """
        owner = object()
        previous_owner = getattr(self, "_trade_candle_stream_owner", None)
        self._trade_candle_stream_owner = owner
        if previous_owner is not None:
            self._trade_built_candle_queue = handoff_ws_queue(self._trade_built_candle_queue)
        queue = self._trade_built_candle_queue
        if not self._trade_built_candles_enabled and (
            self._trade_built_candle_builder.update_count > 0
        ):
            self._reset_trade_candle_epoch_for_feed_break()
        if not self._trade_built_candles_enabled:
            self._trade_candle_fold_since = time.monotonic()
        self._trade_built_candles_enabled = True
        if (
            self._trade_built_candle_aggregator_task is None
            or self._trade_built_candle_aggregator_task.done()
        ):
            self._trade_built_candle_aggregator_task = asyncio.create_task(
                self._trade_built_candle_aggregator()
            )
        try:
            ready_burst = 0
            while self._trade_candle_stream_owner is owner:
                brk = self._next_trade_candle_break()
                if brk is not None:
                    yield brk
                    continue
                item_or_wake, ready_burst = await dequeue_ws_queue(queue, ready_burst)
                if item_or_wake is WS_QUEUE_WAKE:
                    continue
                pending = self._take_pending_trade_candle_break()
                if pending is not None:
                    yield pending
                yield cast(TradeCandleItem, item_or_wake)
        finally:
            if self._trade_candle_stream_owner is owner:
                self._trade_candle_stream_owner = None
                self._trade_built_candles_enabled = False
                task, self._trade_built_candle_aggregator_task = (
                    self._trade_built_candle_aggregator_task,
                    None,
                )
                await stop_candle_producer(task)

    async def _trade_built_candle_aggregator(self) -> None:
        """Emit completed trade-built 1m candles roughly once per second.

        Wakes every second, asks :attr:`_trade_built_candle_builder` for any
        bucket whose minute has finished beyond the configured late-trade
        grace, and routes each into :attr:`_trade_built_candle_queue`.

        A failing tick (e.g. a transient settings read) is logged with its
        traceback and swallowed rather than propagated: the aggregator runs as
        an unsupervised task, so an unhandled exception would silently kill it
        and stall Spot candle production while trades keep flowing (the
        2026-06-23 trade-built stall). ``asyncio.CancelledError`` is a
        ``BaseException`` and is therefore NOT caught here, so a publisher
        shutdown can still cancel the task cleanly.
        """
        while True:
            await asyncio.sleep(1.0)
            try:
                self._produce_trade_candle_tick(datetime.now(UTC))
            except Exception:
                logger.exception(
                    "trade-built candle aggregator tick failed; continuing so a "
                    "transient fault does not silently stall Spot candle production"
                )

    def _produce_trade_candle_tick(self, now: datetime) -> None:
        """Pop every completed minute and enqueue it behind its certifying marks.

        Before each minute group that advances the boundary, a mark certifies
        every earlier minute; after the last group, a mark certifies the tick's
        own boundary. A group for an older minute is a correction or a late
        first emission, and gets no mark. A tick that raises enqueues nothing and
        leaves the popped boundary where it was.

        Args:
            now: UTC wall clock of the tick, read once.
        """
        cutoff = now - timedelta(seconds=self.settings.trade_built_finalize_grace_seconds)
        through = cutoff.replace(second=0, microsecond=0)
        bars = self._trade_built_candle_builder.pop_completed(cutoff)
        self._trade_candle_last_tick_at = now
        for bar in bars:
            marked = self._trade_candle_marked_through
            if marked is None or bar.interval_begin > marked:
                self._put_trade_candle_mark(bar.interval_begin, now)
            bar.acquired_at = now
            self._put_trade_candle_item(bar)
        marked = self._trade_candle_marked_through
        if marked is None or through > marked:
            self._put_trade_candle_mark(through, now)
        popped = self._trade_candle_popped_through
        self._trade_candle_popped_through = through if popped is None else max(popped, through)

    def _put_trade_candle_mark(self, through: datetime, now: datetime) -> None:
        """Enqueue one mark of the current generation.

        Args:
            through: Boundary the mark certifies.
            now: UTC wall clock of the producer tick.
        """
        self._put_trade_candle_item(
            TradeCandleMark(
                through=through, generation=self._trade_candle_generation, produced_at=now
            )
        )
        self._trade_candle_marked_through = through

    def _put_trade_candle_item(self, item: CandleUpdate | TradeCandleMark) -> None:
        """Enqueue an item, refusing instead of evicting when the queue is full.

        After the first refusal every item is refused, and counted, until the
        consumer has turned the overflow into a break. A queued bar is never
        evicted.

        Args:
            item: Bar or mark to enqueue.
        """
        overflow = self._trade_candle_overflow
        if overflow is not None:
            overflow.add_item(item)
            return
        try:
            self._trade_built_candle_queue.put_nowait(item)
        except asyncio.QueueFull:
            self._trade_candle_overflows += 1
            lost = LostBars()
            lost.add_item(item)
            self._trade_candle_overflow = lost
            logger.warning(
                "trade-built candle queue full: refusing items until the consumer takes a break"
            )

    def _expand_spot_symbols(
        self, symbols: list[str], *, channel_label: str, wildcard_note: str
    ) -> list[str]:
        """Expand Kraken Spot wildcard subscriptions when the channel needs it.

        Args:
            symbols: Native symbol list, possibly ``["*"]``.
            channel_label: Human-readable channel label for the log line.
            wildcard_note: Operational note explaining why expansion is required.

        Returns:
            Native symbols to convert and subscribe.
        """
        if symbols != ["*"]:
            return symbols
        native_syms = get_available_kraken_symbols()
        logger.info(
            "Subscribing to {}: wildcard expansion -> {} native symbols ({})",
            channel_label,
            len(native_syms),
            wildcard_note,
        )
        return native_syms

    @staticmethod
    def _candle_interval(timeframe: str) -> int:
        """Return Kraken OHLC interval minutes for a Snapper timeframe.

        Args:
            timeframe: Snapper candle timeframe.

        Returns:
            Kraken OHLC interval minutes.
        """
        interval_map = {
            "1m": 1,
            "5m": 5,
            "15m": 15,
            "30m": 30,
            "1h": 60,
            "4h": 240,
            "1d": 1440,
        }
        return interval_map.get(timeframe, 1)

    @staticmethod
    def _chunk_count(total: int, chunk_size: int) -> int:
        """Return the number of chunks needed for ``total`` items.

        Args:
            total: Number of items to chunk.
            chunk_size: Maximum items per chunk.

        Returns:
            Number of chunks.
        """
        return (total + chunk_size - 1) // chunk_size

    def _ensure_candle_queue(self, interval: int) -> None:
        """Create the interval candle queue if it does not exist.

        Args:
            interval: Kraken OHLC interval minutes.

        Returns:
            None.
        """
        if interval not in self._candle_queues:
            self._candle_queues[interval] = asyncio.Queue(maxsize=_TICK_QUEUE_MAX_SIZE)

    def _connected_ws_client(self) -> SpotWSClient:
        """Return the active WebSocket client or raise.

        Returns:
            Active Kraken Spot WebSocket client.

        Raises:
            RuntimeError: If the WebSocket client is not connected.
        """
        if self._ws_client is None:
            raise RuntimeError(_WS_CLIENT_CONNECTED_MSG)
        return self._ws_client

    def _cache_subscription(
        self,
        channel: Literal["ticker", "trade", "ohlc", "book"],
        symbols: list[str],
        params: dict[str, JsonValue],
    ) -> None:
        """Cache one subscription request for reconnect replay.

        Args:
            channel: Kraken channel name.
            symbols: Wire-format symbols for this request.
            params: Canonical subscription parameters.

        Returns:
            None.
        """
        req = SubscriptionRequest(
            channel=channel,
            symbols=tuple(symbols),
            parameters_json=canonicalise_parameters(params),
        )
        self._subscription_cache[req.key()] = req

    async def _subscribe_candle_chunks(
        self,
        ws: SpotWSClient,
        ws_symbols: list[str],
        interval: int,
        channel_key: str,
        req_id: int | None,
    ) -> None:
        """Subscribe to OHLC symbols in bounded chunks.

        Args:
            ws: Active Kraken Spot WebSocket client.
            ws_symbols: Kraken wire-format symbols.
            interval: Kraken OHLC interval minutes.
            channel_key: Health tracker channel key for this interval.
            req_id: Optional request id for the first chunk.

        Returns:
            None.
        """
        self._reserve_subscription_id(req_id)
        for index in range(0, len(ws_symbols), _CANDLE_SUBSCRIBE_CHUNK_SIZE):
            chunk = ws_symbols[index : index + _CANDLE_SUBSCRIBE_CHUNK_SIZE]
            params = cast(
                dict[str, JsonValue],
                KrakenOhlcSubscribeParamsSchema(symbol=chunk, interval=interval).as_params(),
            )
            self._cache_subscription("ohlc", chunk, params)
            for ws_symbol in chunk:
                self._health_tracker.mark_pending(channel_key, ws_symbol)
            chunk_req_id = req_id if index == 0 else None
            await ws.subscribe(params=params, req_id=chunk_req_id)
            if index + _CANDLE_SUBSCRIBE_CHUNK_SIZE < len(ws_symbols):
                await asyncio.sleep(_CANDLE_SUBSCRIBE_CHUNK_DELAY_S)

    async def _iter_candle_messages(
        self, ws: SpotWSClient, interval: int
    ) -> AsyncIterator[CandleUpdate]:
        """Yield queued candle messages while the WebSocket is healthy.

        Args:
            ws: Active Kraken Spot WebSocket client.
            interval: Kraken OHLC interval minutes.

        Yields:
            Candle updates from the interval queue.
        """
        try:
            async for message in iter_ws_queue(
                self._candle_queues[interval], lambda: self._ws_exception_occurred(ws)
            ):
                yield message
        except Exception as e:
            logger.error(f"Error receiving WebSocket message: {e}")

    @staticmethod
    def _ws_exception_occurred(ws: SpotWSClient) -> bool:
        """Return whether the Kraken SDK WebSocket reports an exception.

        Args:
            ws: Kraken Spot WebSocket client.

        Returns:
            True when ``exception_occur`` exists and is truthy.
        """
        return bool(getattr(ws, "exception_occur", False))

    def subscribe_trades(
        self, symbols: list[str], *, req_id: int | None = None
    ) -> AsyncIterator[TradeUpdate]:
        """Subscribe to real-time trade updates.

        Args:
            symbols: List of symbols or ['*'] for all.
            req_id: Optional request ID.

        Returns:
            AsyncIterator yielding TradeUpdate for each trade execution.

        Raises:
            Exception: If subscription fails.
        """
        return self._subscribe_trades_impl(symbols, req_id=req_id)

    async def _subscribe_trades_impl(
        self, symbols: list[str], *, req_id: int | None
    ) -> AsyncIterator[TradeUpdate]:
        """Implement WebSocket trades subscription.

        Kraken Spot WS v2 caveat (live-validated 2026-05-12): the
        ``trade`` channel does NOT accept the ``["*"]`` wildcard
        accepted by the ``ticker`` channel. Sending ``["*"]`` results
        in a synchronous subscribe-ack with
        ``success: false`` and
        ``error: "Currency pair not in ISO 4217-A3 format *"``, and no
        trade frames ever arrive. The ticker wildcard path is left
        untouched because it works server-side; the trade path expands
        ``["*"]`` to the full Kraken-spot native-symbol catalog via
        :func:`get_available_kraken_symbols` and chunks the subscribe
        at :data:`_TRADE_SUBSCRIBE_CHUNK_SIZE` to keep individual
        frames within the WS server's accepted size envelope.

        Args:
            symbols: List of native symbols or ``["*"]`` for all
                Kraken-spot symbols loaded by the mapper.
            req_id: Optional request ID (passed to the first chunk
                only; subsequent chunks use the same WS connection).

        Yields:
            TradeUpdate for each trade execution.

        Raises:
            Exception: If subscription fails.
        """
        try:
            await self._ensure_ws_connected()
            ws_client = self._connected_ws_client()
            native_syms = self._expand_spot_symbols(
                symbols,
                channel_label="trades",
                wildcard_note="Kraken Spot trade channel does not accept '*'",
            )
            ws_symbols = [native_to_kraken_websocket(symbol) for symbol in native_syms]
            logger.info(
                f"Subscribing to trades: {len(ws_symbols)} symbols in "
                f"{self._chunk_count(len(ws_symbols), _TRADE_SUBSCRIBE_CHUNK_SIZE)} "
                f"chunks of <={_TRADE_SUBSCRIBE_CHUNK_SIZE}"
            )
            async with ws_client as ws:
                await self._subscribe_trade_chunks(ws, ws_symbols, req_id)
                logger.info(
                    "Subscribed to trades on kraken/trade: "
                    "tracking {} symbol(s) (data/ACK pending)",
                    len(ws_symbols),
                )
                async for message in self._iter_trade_messages(ws):
                    yield message
        except Exception as e:
            logger.error(f"WebSocket trade subscription error: {e}")
            raise

    async def _subscribe_trade_chunks(
        self, ws: SpotWSClient, ws_symbols: list[str], req_id: int | None
    ) -> None:
        """Subscribe to trade symbols in bounded chunks.

        Args:
            ws: Active Kraken Spot WebSocket client.
            ws_symbols: Kraken wire-format symbols.
            req_id: Optional request id for the first chunk.

        Returns:
            None.
        """
        self._reserve_subscription_id(req_id)
        for index in range(0, len(ws_symbols), _TRADE_SUBSCRIBE_CHUNK_SIZE):
            chunk = ws_symbols[index : index + _TRADE_SUBSCRIBE_CHUNK_SIZE]
            params = cast(
                dict[str, JsonValue],
                KrakenTradeSubscribeParamsSchema(symbol=chunk).as_params(),
            )
            self._cache_subscription("trade", chunk, params)
            for ws_symbol in chunk:
                self._discard_trade_retry(ws_symbol)
                self._health_tracker.mark_pending("trade", ws_symbol)
            chunk_req_id = req_id if index == 0 else None
            await ws.subscribe(params=params, req_id=chunk_req_id)
            if index + _TRADE_SUBSCRIBE_CHUNK_SIZE < len(ws_symbols):
                await asyncio.sleep(_TRADE_SUBSCRIBE_CHUNK_DELAY_S)

    async def _iter_trade_messages(self, ws: SpotWSClient) -> AsyncIterator[TradeUpdate]:
        """Yield queued trade messages while the WebSocket is healthy.

        Args:
            ws: Active Kraken Spot WebSocket client.

        Yields:
            Trade updates from the producer queue.
        """
        try:
            async for message in iter_ws_queue(
                self._trade_queue, lambda: self._ws_exception_occurred(ws)
            ):
                yield message
        except Exception as e:
            logger.error(f"Error receiving WebSocket trade message: {e}")

    def subscribe_executions(
        self,
        *,
        snap_orders: bool | None = False,
        snap_trades: bool | None = False,
        order_status: bool | None = True,
        ratecounter: bool | None = None,
        users: Literal["all"] | None = None,
        req_id: int | None = None,
    ) -> AsyncIterator[ExecutionUpdate]:
        """Subscribe to user execution reports (private channel).

        Snapshots default to ``False`` (sent as explicit ``false`` — the
        params schema excludes only ``None``): startup state is owned by
        the executor's recovery (watermark-anchored seeding plus recovery
        correctives in ``_recover_pending_orders``) and the steady-state
        recon loop. A snapshot replayed on subscribe — or on every SDK
        in-budget reconnect, which re-sends the cached subscription
        verbatim — would race those correctives and re-deliver
        already-accounted executions into the fill pipeline.

        Args:
            snap_orders: Include order snapshot on subscribe.
            snap_trades: Include trade snapshot on subscribe.
            order_status: Include order status updates.
            ratecounter: Enable rate counter.
            users: Subscribe to all users (for sub-accounts).
            req_id: Optional request ID.

        Returns:
            AsyncIterator yielding ExecutionUpdate for each order fill or status change.

        Raises:
            RuntimeError: If API credentials are missing.
            Exception: If subscription fails.
        """
        return self._subscribe_executions_impl(
            snap_orders=snap_orders,
            snap_trades=snap_trades,
            order_status=order_status,
            ratecounter=ratecounter,
            users=users,
            req_id=req_id,
        )

    async def _subscribe_executions_impl(
        self,
        *,
        snap_orders: bool | None,
        snap_trades: bool | None,
        order_status: bool | None,
        ratecounter: bool | None,
        users: Literal["all"] | None,
        req_id: int | None,
    ) -> AsyncIterator[ExecutionUpdate]:
        """Implement private execution reports subscription.

        Args:
            snap_orders: Include order snapshot on subscribe.
            snap_trades: Include trade snapshot on subscribe.
            order_status: Include order status updates.
            ratecounter: Enable rate counter.
            users: Subscribe to all users (for sub-accounts).
            req_id: Optional request ID.

        Yields:
            ExecutionUpdate for each order fill or status change.

        Raises:
            RuntimeError: If API credentials are missing.
            ConnectionError: If the private WebSocket connection is lost
                (the SDK's in-client reconnect budget is exhausted and
                ``exception_occur`` is terminal). The poisoned client is
                closed and its slot compare-and-cleared before the raise
                propagates, so the next ``_ensure_ws_connected`` builds a
                fresh client instead of trusting a dead one.
            Exception: If subscription fails.
        """
        if not self.api_key or not self.api_secret:
            raise RuntimeError("API credentials required for executions subscription")
        try:
            await self._ensure_ws_connected()
            subscribed_client = self._ws_client
            assert subscribed_client is not None, "WebSocket client should be started"
            logger.info("Subscribing to executions (private channel)")
            subscribe_params = KrakenExecutionSubscribeParamsSchema(
                snap_orders=snap_orders,
                snap_trades=snap_trades,
                order_status=order_status,
                ratecounter=ratecounter,
                users=users,
                reqid=req_id,
            ).as_params()
            try:
                async with asyncio.timeout(_SDK_SEND_TIMEOUT_S):
                    await subscribed_client.subscribe(params=subscribe_params, req_id=req_id)
            except TimeoutError:
                if self._ws_client is subscribed_client:
                    await self._close_ws_client()
                raise
            try:
                while not self._ws_exception_occurred(subscribed_client):
                    try:
                        message = await asyncio.wait_for(self._execution_queue.get(), timeout=0.1)
                        yield message
                    except TimeoutError:
                        await asyncio.sleep(0.01)
                    except Exception as e:
                        logger.error(f"Error receiving WebSocket execution message: {e}")
                        break
                if self._ws_exception_occurred(subscribed_client):
                    raise ConnectionError("Kraken spot private WS connection lost")
            finally:
                if self._ws_client is subscribed_client and self._ws_exception_occurred(
                    subscribed_client
                ):
                    await self._close_ws_client()
        except Exception as e:
            logger.error(f"WebSocket executions subscription error: {e}")
            raise

    def subscribe_instruments(self, **kwargs: Any) -> AsyncIterator[dict[str, Any]]:
        """Subscribe to instrument/pair updates.

        Args:
            **kwargs: Options including req_id and raw (bool).

        Returns:
            AsyncIterator yielding instrument dictionaries.
        """
        req_id = kwargs.get("req_id")
        raw = kwargs.get("raw", False)
        return self._subscribe_instruments_impl(req_id=req_id, raw=raw)

    async def _subscribe_instruments_impl(
        self, *, req_id: int | None = None, raw: bool = False
    ) -> AsyncIterator[dict[str, Any]]:
        try:
            await self._ensure_ws_connected()
            assert self._ws_client is not None, _WS_CLIENT_CONNECTED_MSG
            logger.info("Subscribing to instruments (public channel, raw={})", raw)
            async with self._ws_client as ws:
                params = KrakenInstrumentSubscribeParamsSchema(snapshot=True).as_params()
                await ws.subscribe(params=params, req_id=req_id)
                if raw:
                    queue: asyncio.Queue[Any] = self._raw_instrument_queue
                else:
                    queue = self._instrument_queue
                while not hasattr(ws, "exception_occur") or not ws.exception_occur:
                    try:
                        message = await asyncio.wait_for(queue.get(), timeout=0.1)
                        if raw:
                            yield message
                        else:
                            from dataclasses import asdict

                            yield asdict(message)
                    except TimeoutError:
                        await asyncio.sleep(0.01)
                    except Exception as e:
                        logger.error(f"Error receiving WebSocket instrument message: {e}")
                        break
        except Exception as e:
            logger.error(f"WebSocket instrument subscription error: {e}")
            raise

    async def subscribe_instrument_envelopes(
        self,
        *,
        req_id: int | None = None,
        include_tokenized_assets: bool = False,
    ) -> AsyncGenerator[KrakenInstrumentFrame]:
        """Yield intact Kraken WS v2 ``instrument`` frames preserving snapshot boundaries.

        Args:
            req_id: Optional Kraken request identifier for subscription ack correlation.
            include_tokenized_assets: Whether to request tokenized assets on the stream.

        Yields:
            Decoded :class:`KrakenInstrumentFrame` envelopes with explicit frame type,
            assets, pairs, reconnect epoch, and prior overflow count.
        """
        params = KrakenInstrumentSubscribeParamsSchema(
            snapshot=True,
            include_tokenized_assets=include_tokenized_assets,
        ).as_params()
        epoch = time.monotonic_ns()
        overflows = 0
        while True:
            inbox = KrakenInstrumentInbox(epoch, overflows)
            async with aclosing(self._instrument_envelope_session(inbox, params, req_id)) as frames:
                async for frame in frames:
                    yield frame
            epoch += 1
            overflows = inbox.overflow_count
            await asyncio.sleep(1)

    async def _instrument_envelope_session(
        self, inbox: KrakenInstrumentInbox, params: dict[str, object], req_id: int | None
    ) -> AsyncGenerator[KrakenInstrumentFrame]:
        """Use a separate public socket and discard its backlog on any stream break."""
        ws = SpotWSClient(callback=inbox.receive)
        try:
            with egress_identity(
                exchange=self.exchange_name,
                traffic_class="public",
                owner="kraken_spot_listing_observer",
                operation="instrument_subscription",
            ):
                await start_kraken_ws(
                    ws.start, exchange=self.exchange_name, timeout_s=_WS_CONNECT_TIMEOUT_S
                )
            attach_connector_wake_hooks(ws, inbox.wake)
            async with asyncio.timeout(_SDK_SEND_TIMEOUT_S):
                await ws.subscribe(params=params, req_id=req_id)
            async with aclosing(inbox.frames(lambda: self._ws_exception_occurred(ws))) as frames:
                snapshot = await asyncio.wait_for(anext(frames, None), _WS_CONNECT_TIMEOUT_S)
                if snapshot is not None:
                    yield snapshot
                    async for frame in frames:
                        yield frame
            if self._ws_exception_occurred(ws):
                raise ConnectionError("Kraken instrument observation connection lost")
        finally:
            try:
                async with asyncio.timeout(self._WS_CLOSE_TIMEOUT_SECONDS):
                    await ws.close()
            except Exception:
                await force_close_ws_client(ws)

    async def fetch_scoped_catalog(
        self,
        *,
        pairs: Sequence[str],
        assets: Sequence[str],
    ) -> ScopedKrakenCatalogSnapshot:
        """Query only specified Spot pairs and assets via existing routed REST egress.

        Args:
            pairs: Candidate Kraken Spot pair identifiers to verify.
            assets: Candidate Kraken Spot asset codes to verify.

        Returns:
            Decoded :class:`ScopedKrakenCatalogSnapshot` without polling full tickers.
        """
        observed_at = datetime.now(UTC)
        clean_pairs = tuple(dict.fromkeys(p.strip() for p in pairs if p.strip()))
        clean_assets = tuple(dict.fromkeys(a.strip() for a in assets if a.strip()))
        pairs_result: dict[str, object] = {}
        assets_result: dict[str, object] = {}
        target = ccxt_proxy_target(self._ccxt_client)
        if clean_pairs:
            pair_param = ",".join(clean_pairs)
            pair_response = await self._dispatch_routed_rest(
                operation="scoped_spot_asset_pairs",
                kind="public_read",
                target=target,
                sync_call=lambda: self._ccxt_client.publicGetAssetPairs({"pair": pair_param}),
            )
            pairs_result = scoped_catalog_result(pair_response)
        if clean_assets:
            asset_param = ",".join(clean_assets)
            asset_response = await self._dispatch_routed_rest(
                operation="scoped_spot_assets",
                kind="public_read",
                target=target,
                sync_call=lambda: self._ccxt_client.publicGetAssets({"asset": asset_param}),
            )
            assets_result = scoped_catalog_result(asset_response)
        return parse_scoped_rest_catalog(
            assets_result=assets_result,
            pairs_result=pairs_result,
            observed_at=observed_at,
            queried_pairs=clean_pairs,
            queried_assets=clean_assets,
        )

    async def _on_message(self, message: dict[str, Any] | list[Any]) -> None:
        """Route incoming WebSocket messages to appropriate handlers.

        Dispatches based on message structure:
        - Order request responses (req_id present)
        - Subscription acknowledgements (method=subscribe)
        - Channel data messages (channel + data present)

        Args:
            message: Raw WebSocket message (dict or list).
        """
        if isinstance(message, dict) and message.get("channel") == "executions":
            await self._handle_executions_data(message)
            return
        try:
            if not isinstance(message, dict):
                return
            if message.get("method") == "subscribe":
                if not self._handle_trade_retry_ack(message) and isinstance(
                    message.get("result"), dict
                ):
                    self._handle_subscription_ack(message)
                return
            if "channel" in message and "data" in message:
                await self._handle_channel_data(message)
        except Exception as e:
            logger.error(f"Error processing WebSocket message: {e}")

    def _handle_trade_retry_ack(self, message: dict[str, Any]) -> bool:
        """Consume replies to single-symbol trade retries, including stale replies.

        A duplicate has a top-level symbol and no channel or result. A ticker
        subscription can name the very same symbol, so never guess the channel.

        Args:
            message: Kraken subscribe control frame.

        Returns:
            Whether the ID belongs to an issued trade retry.
        """
        request_id = message.get("req_id")
        if (
            type(request_id) is not int
            or not _TRADE_RETRY_ID_BASE < request_id <= self._last_trade_retry_id
            or request_id in self._caller_subscription_ids
        ):
            return False
        result = message.get("result", message)
        if not isinstance(result, dict):
            return True
        if result.get("channel", "trade") != "trade":
            return result.get("channel") != "executions"
        symbol = result.get("symbol")
        if not isinstance(symbol, str):
            return True
        retry = self._trade_retries.get(symbol)
        if retry is None or retry.request_id != request_id or retry.socket is not self._ws_client:
            return True
        if (
            self._health_tracker.pending_attempt("trade", symbol) is not retry.entry
            or retry.requested_at != retry.entry.requested_at
        ):
            return True
        if "result" in message and (
            result.get("channel") != "trade"
            or message.get("symbol", symbol) != symbol
            or message.get("channel", "trade") != "trade"
        ):
            return True
        if message.get("success") is False and message.get("error") == _ALREADY_SUBSCRIBED_ERROR:
            self._trade_retries.pop(symbol)
            self._health_tracker.mark_confirmed(
                "trade", symbol, continuous_since=retry.previous_start
            )
        elif "result" in message:
            self._handle_trade_subscription_ack(message, result)
        return True

    def _handle_subscription_ack(self, message: dict[str, Any]) -> None:
        """Process subscription acknowledgement messages by channel type.

        Args:
            message: WebSocket subscription ack message.
        """
        result_dict = cast(dict[str, Any], message["result"])
        channel_name = result_dict.get("channel")
        ack_handlers: dict[str, Callable[..., None]] = {
            "ticker": lambda: self._handle_ticker_subscription_ack(message, result_dict),
            "trade": lambda: self._handle_trade_subscription_ack(message, result_dict),
            "executions": lambda: self._handle_execution_subscription_ack(message),
            "ohlc": lambda: self._handle_ohlc_subscription_ack(message),
        }
        handler = ack_handlers.get(channel_name or "")
        if handler:
            handler()

    def _handle_ticker_subscription_ack(
        self, message: dict[str, Any], result_dict: dict[str, Any]
    ) -> None:
        """Track ticker subscription acknowledgement result.

        Args:
            message: Full subscription ack message.
            result_dict: The result sub-dict from the ack.
        """
        try:
            ticker_ack = KrakenTickerSubscriptionAckSchema.model_validate(message)
            symbol = result_dict.get("symbol")
            if not isinstance(symbol, str):
                logger.debug("Received ticker control message without symbol: {}", message)
                return
            if symbol == "*":
                if _subscription_ack_confirms(ticker_ack.success, ticker_ack.error):
                    logger.debug(
                        "Ignoring confirming wildcard ticker ack; universe health is owned "
                        "by _seed_ticker_health and the literal '*' is never tracked: {}",
                        message,
                    )
                else:
                    logger.warning(
                        "Wildcard ticker subscribe failed (error={}); universe health is owned "
                        "by _seed_ticker_health, the literal '*' is not tracked",
                        ticker_ack.error or _UNKNOWN_SUBSCRIPTION_ERROR,
                    )
                return
            if _subscription_ack_confirms(ticker_ack.success, ticker_ack.error):
                self._health_tracker.mark_confirmed("ticker", symbol)
                return
            error = ticker_ack.error or _UNKNOWN_SUBSCRIPTION_ERROR
            self._health_tracker.mark_failed("ticker", symbol, error)
            logger.warning(
                "Ticker subscription failed symbol={} error={}",
                symbol,
                ticker_ack.error,
            )
        except ValidationError:
            logger.debug(
                "Received non-standard ticker control message: {}",
                message,
            )

    def _handle_trade_subscription_ack(
        self, message: dict[str, Any], result_dict: dict[str, Any]
    ) -> None:
        """Log trade subscription acknowledgement result.

        Args:
            message: Full subscription ack message.
            result_dict: The result sub-dict from the ack.
        """
        try:
            trade_ack = KrakenTradeSubscriptionAckSchema.model_validate(message)
            symbol = result_dict.get("symbol")
            if not isinstance(symbol, str):
                logger.debug("Received trade control message without symbol: {}", message)
                return
            retry = self._trade_retries.get(symbol)
            if retry is not None and message.get("req_id") != retry.request_id:
                return
            self._discard_trade_retry(symbol)
            if _subscription_ack_confirms(trade_ack.success, trade_ack.error):
                self._health_tracker.mark_confirmed(
                    "trade", symbol, venue_time=_read_venue_time(trade_ack.time_out)
                )
                return
            error = trade_ack.error or _UNKNOWN_SUBSCRIPTION_ERROR
            self._health_tracker.mark_failed("trade", symbol, error)
            logger.warning(
                "Trade subscription failed symbol={} error={}",
                symbol,
                trade_ack.error,
            )
        except ValidationError:
            logger.debug(
                "Received non-standard trade control message: {}",
                message,
            )

    def _handle_execution_subscription_ack(self, message: dict[str, Any]) -> None:
        """Log execution subscription acknowledgement result.

        Args:
            message: Full subscription ack message.
        """
        try:
            execution_ack = KrakenExecutionSubscriptionAckSchema.model_validate(message)
            if not execution_ack.success:
                logger.warning(
                    "Executions subscription failed (orders={} trades={}) error={}",
                    execution_ack.result.snap_orders,
                    execution_ack.result.snap_trades,
                    execution_ack.error,
                )
            if execution_ack.warnings:
                for warning in execution_ack.warnings:
                    logger.warning("Execution subscription warning: {}", warning)
        except ValidationError:
            logger.debug(
                "Received non-standard executions control message: {}",
                message,
            )

    def _handle_ohlc_subscription_ack(self, message: dict[str, Any]) -> None:
        """Log OHLC subscription acknowledgement result.

        Args:
            message: Full subscription ack message.
        """
        try:
            ohlc_ack = KrakenOhlcSubscriptionAckSchema.model_validate(message)
            interval = ohlc_ack.result.interval
            if interval is None:
                logger.debug("Received OHLC control message without interval: {}", message)
                return
            channel_key = f"ohlc:{interval_to_label(interval)}"
            if _subscription_ack_confirms(ohlc_ack.success, ohlc_ack.error):
                self._health_tracker.mark_confirmed(channel_key, ohlc_ack.result.symbol)
            else:
                error = ohlc_ack.error or _UNKNOWN_SUBSCRIPTION_ERROR
                self._health_tracker.mark_failed(channel_key, ohlc_ack.result.symbol, error)
                logger.warning(
                    "OHLC subscription failed symbol={} interval={} error={}",
                    ohlc_ack.result.symbol,
                    ohlc_ack.result.interval,
                    ohlc_ack.error,
                )
            if ohlc_ack.result.warnings:
                for warning in ohlc_ack.result.warnings:
                    self._log_ohlc_subscription_warning(warning)
        except ValidationError:
            logger.debug(
                "Received non-standard OHLC control message: {}",
                message,
            )

    def _log_ohlc_subscription_warning(self, warning: str) -> None:
        """Log an OHLC subscription warning with deduplication of known notices.

        Kraken emits a fixed informational notice
        ``timestamp is deprecated, use interval_begin`` on every OHLC
        subscribe. We already use ``interval_begin`` exclusively, so the
        notice is not operator-actionable. Per the clean-signal-log rule
        we log the first occurrence at INFO with an explanation, then
        downgrade subsequent occurrences to DEBUG so the warning stream
        stays meaningful. Unknown warnings remain at WARNING.

        Args:
            warning: Warning string from ``result.warnings`` in the
                OHLC subscription ACK.
        """
        if warning == _OHLC_DEPRECATED_TIMESTAMP_NOTICE:
            if warning not in _OHLC_NOTICES_LOGGED:
                logger.info(
                    "Kraken OHLC ack carries informational notice "
                    "'timestamp is deprecated, use interval_begin' — we "
                    "already use interval_begin; subsequent occurrences "
                    "suppressed to DEBUG"
                )
                _OHLC_NOTICES_LOGGED.add(warning)
            else:
                logger.debug("OHLC subscription notice: {}", warning)
            return
        logger.warning(f"OHLC subscription warning: {warning}")

    async def _handle_channel_data(self, message_dict: dict[str, Any]) -> None:
        """Dispatch channel data messages to channel-specific handlers.

        Args:
            message_dict: WebSocket message with channel and data fields.
        """
        channel = message_dict["channel"]
        data = message_dict["data"]
        if channel == "executions":
            await self._handle_executions_data(message_dict)
            return
        msg_type = message_dict.get("type")
        if channel in {"ticker", "trade"} and msg_type == "snapshot":
            logger.debug(
                "Skipping {} snapshot frame because it is a replay artifact",
                channel,
            )
            return
        data_handlers: dict[str, Callable[[Any], None]] = {
            "ohlc": self._handle_ohlc_data,
            "trade": self._handle_trade_data,
        }
        if channel == "ticker":
            if self._quote_funding_capture_enabled and "time" in message_dict:
                self._handle_ticker_data(data, message_dict["time"], venue_time_present=True)
            else:
                self._handle_ticker_data(data, message_dict.get("time"))
            return
        handler = data_handlers.get(channel)
        if handler:
            handler(data)
        elif channel == "instrument":
            await self._handle_instrument_data(message_dict)

    def _handle_ohlc_data(self, data: Any) -> None:
        """Parse and enqueue OHLC candle data.

        Each frame is parsed before updating subscription health so an
        unreadable OHLC payload cannot keep a broken candle stream marked
        fresh.

        Args:
            data: Raw OHLC data from WebSocket.
        """
        if not isinstance(data, list):
            return
        try:
            for item in data:
                if not isinstance(item, dict):
                    continue
                candle_list = parse_kraken_candle_list([item])
                if not candle_list:
                    continue
                self._mark_ohlc_frame_health(item)
                for candle_data in candle_list:
                    self._enqueue_candle_data(candle_data)
        except ValueError as e:
            logger.warning(f"Failed to parse candle data: {e}")

    def _mark_ohlc_frame_health(self, item: dict[str, Any]) -> None:
        """Mark one parsed OHLC frame as seen when it carries symbol and interval.

        Args:
            item: Raw frame item from the WebSocket payload.

        Returns:
            None.
        """
        wire_symbol = item.get("symbol")
        raw_interval = item.get("interval")
        if not isinstance(wire_symbol, str) or not wire_symbol or not isinstance(raw_interval, int):
            return
        try:
            channel_key = f"ohlc:{interval_to_label(raw_interval)}"
            self._health_tracker.mark_data_seen(channel_key, wire_symbol)
        except ValueError:
            logger.debug("Skipping OHLC health mark for interval {}", raw_interval)

    def _enqueue_candle_data(self, candle_data: CandleUpdate) -> None:
        """Enqueue one parsed candle to the matching queues.

        Args:
            candle_data: Parsed candle update.

        Returns:
            None.
        """
        queue = self._candle_queues.get(candle_data.interval)
        if queue is not None:
            _enqueue_or_drop_oldest(queue, candle_data, "candle")
            return
        for fallback_queue in self._candle_queues.values():
            _enqueue_or_drop_oldest(fallback_queue, candle_data, "candle")

    def _handle_ticker_data(
        self, data: Any, venue_time: object = None, *, venue_time_present: bool = False
    ) -> None:
        """Parse and enqueue ticker data.

        When ``_raw_ticker_capture`` is set (by
        :meth:`collect_raw_ticker_symbols`), every wire symbol in the
        batch is recorded into the capture dict and both the parse
        pipeline and subscription-health ``mark_data_seen`` updates are
        SKIPPED. Skipping parse during capture avoids two side
        effects that are inappropriate when the client is being driven
        by the symbol updater (the only intended caller of
        ``collect_raw_ticker_symbols``):

        * The mapper is intentionally stale during the discovery
          window — ``_update_database`` has not yet committed the
          freshly discovered aliases — so ``parse_kraken_ticker_list``
          would warn ``Unknown Kraken WebSocket v2 symbol`` for every
          new pair Kraken added since the last refresh, even though
          those pairs are about to be registered in the same updater
          run. Skipping parse keeps those harmless first-sight
          warnings out of the logs.
        * No publisher consumes ``_tick_queue`` during a
          symbol-updater process, so enqueueing parsed frames is
          wasted work that competes with the discovery throughput.

        Outside discovery (the production publisher path), capture is
        ``None`` and the parse pipeline runs as before.

        Args:
            data: Raw ticker data from WebSocket.
            venue_time: Envelope time for the batch, when Kraken sent one.
            venue_time_present: Whether the envelope sent the time field during capture.
        """
        received_at = datetime.now(UTC) if self._quote_funding_capture_enabled else None
        if not isinstance(data, list):
            return
        capture = self._raw_ticker_capture
        if capture is not None:
            self._capture_raw_ticker_frames(data, capture)
            return
        stamp = kraken_venue_time(venue_time)
        invalid_envelope_time = stamp is None and (venue_time_present or venue_time is not None)
        for frame in data:
            if not isinstance(frame, dict):
                continue
            ticker_list = parse_kraken_ticker_list([frame])
            if not ticker_list:
                continue
            wire_symbol = frame.get("symbol")
            if isinstance(wire_symbol, str) and wire_symbol:
                self._health_tracker.mark_data_seen("ticker", wire_symbol)
            for ticker_data in ticker_list:
                if received_at is not None:
                    self._capture_ticker_quote(
                        ticker_data, frame, received_at, invalid_envelope_time
                    )
                if ticker_data.venue_timestamp is None:
                    ticker_data.venue_timestamp = stamp
                _enqueue_or_drop_oldest(self._tick_queue, ticker_data, "tick")

    @staticmethod
    def _capture_ticker_quote(
        ticker: TickerUpdate,
        frame: Mapping[str, object],
        received_at: datetime,
        invalid_envelope_time: bool,
    ) -> None:
        """Keep the batch receipt time and distinguish a reported zero size from absence."""
        if ticker.symbol not in ("BTC-USD", "ETH-USD"):
            return
        ticker.quote_received_at = received_at
        ticker.quote_invalid_venue_time = ticker.venue_timestamp is None and (
            "timestamp" in frame or invalid_envelope_time
        )
        ticker.quote_bid_size = observed_quote_size(
            ticker.bid_qty if frame.get("bid_qty") is not None else None
        )
        ticker.quote_ask_size = observed_quote_size(
            ticker.ask_qty if frame.get("ask_qty") is not None else None
        )

    def enable_quote_funding_capture(self) -> None:
        """Record quote receipt for the selected spot pairs on the existing ticker stream."""
        self._quote_funding_capture_enabled = True

    @staticmethod
    def _capture_raw_ticker_frames(data: list[Any], capture: dict[str, dict[str, Any]]) -> None:
        """Capture first-seen raw ticker frames by wire symbol.

        Args:
            data: Raw ticker frames from WebSocket.
            capture: Mutable capture dictionary keyed by wire symbol.

        Returns:
            None.
        """
        for frame in data:
            if not isinstance(frame, dict):
                continue
            wire_symbol = frame.get("symbol")
            if isinstance(wire_symbol, str) and wire_symbol not in capture:
                capture[wire_symbol] = frame

    def _handle_trade_data(self, data: Any) -> None:
        """Parse and enqueue trade data.

        Each row is parsed on its own, and only a decoded row counts as
        evidence that its symbol's stream is live. A row that fails to parse is
        a lost trade, so after the frame its symbol's stream stops counting as
        live until its next frame, and the trade builder forgets its history:
        no flat bar and no real bar is published for a minute that may lack the
        lost trade. A failed row whose symbol is blank, missing or not a
        tracked trade stream, a row that is not an object at all, or a payload
        that is not a list of rows, could belong to any stream, so it ends them
        all.

        Args:
            data: Raw trade data from WebSocket.
        """
        lost: list[str] = [] if isinstance(data, list) else self._trade_stream_symbols()
        for item in data if isinstance(data, list) else []:
            if not isinstance(item, dict):
                lost.extend(self._trade_stream_symbols())
                continue
            raw_symbol = item.get("symbol")
            wire_symbol = raw_symbol if isinstance(raw_symbol, str) and raw_symbol.strip() else None
            trades = parse_kraken_trade_list([item])
            if not trades:
                tracked = self._trade_stream_symbols()
                lost.extend([wire_symbol] if wire_symbol in tracked else tracked)
                continue
            if wire_symbol is not None:
                self._discard_trade_retry(wire_symbol)
                self._health_tracker.mark_data_seen("trade", wire_symbol)
            for trade_data in trades:
                _enqueue_or_drop_oldest(self._trade_queue, trade_data, "trade")
                if self._trade_built_candles_enabled:
                    self._fold_observed_trade_candle(trade_data, wire_symbol)
        if lost:
            self.await_trade_replay(list(dict.fromkeys(lost)))

    def _trade_stream_symbols(self) -> list[str]:
        """Return every trade stream the tracker knows, for a lost row without a symbol.

        Returns:
            Wire-format symbols of all tracked trade streams.
        """
        return [symbol for channel, symbol in self._health_tracker.snapshot() if channel == "trade"]

    async def _handle_executions_data(self, message: dict[str, Any]) -> None:
        """Persist full private message selectors before parsing and await execution backpressure.

        Args:
            message: Actual SDK envelope retaining original bytes when the codec observed them.
        """
        if is_execution_control_message(message):
            return
        observed_at = datetime.now(UTC)
        records = message.get("data")
        if not isinstance(records, list) or not records:
            context = ExecutionObservationContext(
                kind="unknown",
                channel="kraken.ws.executions",
                observed_at=observed_at,
                target_json_pointer="/data" if "data" in message else None,
            )
            await self._capture_private_execution_observation(
                build_private_execution_observation(message, context)
            )
            return
        captured: list[tuple[object, PrivateExecutionObservation, str | None]] = []
        for index, raw in enumerate(records):
            identity = raw.get("exec_id") if isinstance(raw, dict) else None
            context = ExecutionObservationContext(
                kind="execution",
                channel="kraken.ws.executions",
                observed_at=observed_at,
                target_json_pointer=f"/data/{index}",
                source_identity=(
                    identity if isinstance(identity, str) and identity.strip() else None
                ),
            )
            observation = build_private_execution_observation(message, context)
            public_id = await self._capture_private_execution_observation(observation)
            captured.append((raw, observation, public_id))
        for raw, observation, public_id in captured:
            await self._queue_observed_spot_execution(raw, observation, public_id)

    async def _queue_observed_spot_execution(
        self, raw: object, observation: PrivateExecutionObservation, public_id: str | None
    ) -> None:
        """Keep malformed evidence durable and never discard an older private execution update."""
        if not isinstance(raw, dict):
            return
        try:
            update = parse_kraken_execution(raw)
        except (ValueError, TypeError, KeyError) as error:
            logger.debug("Retained an unparseable Spot execution: {}", type(error).__name__)
            return
        update.source_observation = observation
        update.observation_public_id = public_id
        await self._execution_queue.put(update)

    async def _handle_instrument_data(self, message_dict: dict[str, Any]) -> None:
        """Parse and enqueue instrument pair data.

        Args:
            message_dict: Full WebSocket message with instrument data.
        """
        try:
            data = message_dict.get("data")
            if data is None:
                return
            if not isinstance(data, dict):
                logger.warning(f"Unexpected instrument data format: {type(data)}")
                return
            pairs_data: list[dict[str, Any]] = data.get("pairs", [])
            for pair_dict in pairs_data:
                await self._process_instrument_pair(pair_dict)
        except Exception as e:
            logger.warning(f"Failed to process instrument data: {e}")

    async def _process_instrument_pair(self, pair_dict: dict[str, Any]) -> None:
        """Validate and enqueue a single instrument pair.

        Args:
            pair_dict: Raw instrument pair dictionary from WebSocket.
        """
        try:
            validated = await asyncio.to_thread(
                KrakenInstrumentPairSchema.model_validate, pair_dict
            )
            _enqueue_or_drop_oldest(
                self._raw_instrument_queue,
                validated.model_dump(by_alias=True),
                "raw_instrument",
            )
        except ValidationError as e:
            logger.warning(f"Invalid instrument data, skipping: {e}")
            return
        try:
            instrument_pair = await asyncio.to_thread(parse_kraken_instrument, pair_dict)
            _enqueue_or_drop_oldest(self._instrument_queue, instrument_pair, "instrument")
        except ValueError as e:
            logger.debug(f"Skipping instrument parse (raw available): {e}")

    async def _get_or_create_ws_client(self) -> Any:
        if not self.api_key or not self.api_secret:
            raise RuntimeError("API credentials required for WebSocket trading")
        await self._ensure_ws_connected()
        return self._ws_client

    async def _ensure_ws_connected(self) -> None:
        """Connect the SpotWSClient if not already connected.

        Serialized on ``_ws_connect_lock``: the publisher's recovery path and
        supervised consumer restarts call this concurrently, and unserialized
        callers can build DUPLICATE clients whose teardown writes clobber each
        other's ``_ws_client`` slot (the duplicate-client churn observed on
        Futures in the 2026-06-09 blackout fault test). Under the lock,
        concurrent callers coalesce onto a single client and the slot
        re-check runs inside the lock.

        A slot holding a client whose ``exception_occur`` flag is terminal is
        closed (bounded, compare-and-clear) and rebuilt instead of being
        trusted: the SDK never recovers such a client, and the residual
        window where no generator finalizer ran (e.g. a consumer death path
        that bypassed cleanup) would otherwise poison every later caller —
        the existence guard treated the dead client as connected and even
        re-asserted ``_ws_connected``.
        """
        async with self._ws_connect_lock:
            poisoned = self._ws_client
            if poisoned is not None and self._ws_exception_occurred(poisoned):
                logger.warning("Kraken WebSocket client slot holds a dead client - rebuilding")
                await self._close_ws_client()
            if not self._ws_client:
                await self._start_new_ws_client()
            self._ws_connected = True

    async def _start_new_ws_client(self) -> None:
        """Build, install, and start a fresh SpotWSClient in the slot.

        Must be called with ``_ws_connect_lock`` held and an empty
        ``_ws_client`` slot. The new client is installed in the slot BEFORE
        ``start()`` so the teardown paths can compare against it, then any
        cached subscriptions are replayed. If the slot stops pointing at the
        new client after the replay (a concurrent path replaced it), this
        connect no longer owns the connection and must fail rather than
        report success for a client nobody holds.

        On ANY failure (including cancellation) the client is torn down
        before the exception propagates: through the compare-and-clear
        :meth:`_close_ws_client` while the slot is still owned, or through
        :meth:`_close_disowned_ws_client` when a newer client already took
        the slot (closing via the slot would tear down the wrong client).

        Returns:
            None.

        Raises:
            RuntimeError: If the ``_ws_client`` slot was replaced during
                connect (``_CONNECT_OWNERSHIP_LOST_MSG``).
            BaseException: Whatever ``start()`` or the subscription replay
                raised, re-raised after teardown.
        """
        self._reset_trade_candle_epoch_for_feed_break()
        client = SpotWSClient(
            key=self.api_key or "",
            secret=self.api_secret or "",
            callback=self._on_message,
        )
        self._ws_client = client
        logger.info("Kraken WebSocket client initialized")
        try:
            await start_kraken_ws(
                client.start, exchange=self.exchange_name, timeout_s=_WS_CONNECT_TIMEOUT_S
            )
            attach_connector_wake_hooks(client, self._wake_public_ws_queues)
            logger.info("Kraken WebSocket client started")
            if self._subscription_cache:
                await self._replay_subscriptions()
            if self._ws_client is not client:
                raise RuntimeError(_CONNECT_OWNERSHIP_LOST_MSG)
        except BaseException:
            if self._ws_client is client:
                await self._close_ws_client()
            else:
                await self._close_disowned_ws_client(client)
            raise

    async def _close_disowned_ws_client(self, client: SpotWSClient) -> None:
        """Close a client that lost the ``_ws_client`` slot mid-connect.

        The slot already points at a NEWER client, so the regular
        :meth:`_close_ws_client` path (which closes through the slot) would
        tear down the wrong connection. The disowned client is closed
        directly with the same bounded timeout; when that close times out or
        raises, :func:`force_close_ws_client` finishes the teardown
        explicitly so no background run task or aiohttp session leaks (#143).

        Args:
            client: The replaced WebSocket client to tear down.

        Returns:
            None.
        """
        try:
            async with asyncio.timeout(self._WS_CLOSE_TIMEOUT_SECONDS):
                await client.close()
        except Exception as exc:
            logger.warning(f"Disowned WebSocket close failed - forcing cleanup: {exc!r}")
            await force_close_ws_client(client)
        self._wake_public_ws_queues()

    async def _replay_subscriptions(self) -> None:
        """Replay cached public market-data subscriptions after reconnect.

        Per-symbol subscriptions re-arm their tracker entries as pending
        (preserving the retry budget) before the subscribe is re-issued. The
        wildcard ticker request carries the literal ``"*"`` sentinel, which
        must never enter the tracker (``_retry_subscribe`` rejects it). Rather
        than skip it, the wildcard ticker universe is re-seeded as confirmed
        via :meth:`_seed_ticker_health` so the stale clock is re-armed for the
        whole wildcard universe after a reconnect.

        Returns:
            None.

        Raises:
            RuntimeError: If the WebSocket client is not connected at entry,
                or the ``_ws_client`` slot stops pointing at the entry client
                between chunk sends (a concurrent path replaced it — keeping
                on marching would aim the replay at the wrong connection).
        """
        client = self._ws_client
        if client is None:
            raise RuntimeError(_WS_CLIENT_CONNECTED_MSG)
        requests = list(self._subscription_cache.values())
        for index, req in enumerate(requests):
            if self._ws_client is not client:
                raise RuntimeError(_REPLAY_CLIENT_REPLACED_MSG)
            await self._replay_one_subscription(client, req)
            if index < len(requests) - 1:
                await asyncio.sleep(_RESUBSCRIBE_CHUNK_DELAY_S)

    async def _replay_one_subscription(
        self, client: SpotWSClient, req: SubscriptionRequest
    ) -> None:
        """Re-arm health tracking and re-issue one cached subscription.

        Per-symbol entries are marked pending (preserving the retry budget)
        before the subscribe is re-issued. The wildcard ticker sentinel
        ``"*"`` must never enter the tracker (``_retry_subscribe`` rejects
        it); its universe is re-seeded as confirmed via
        :meth:`_seed_ticker_health` instead, so the stale clock is re-armed
        for the whole wildcard universe.

        Args:
            client: The WebSocket client the replay is aimed at.
            req: Cached subscription request to replay.

        Returns:
            None.
        """
        params = {
            "channel": req.channel,
            "symbol": list(req.symbols),
            **cast(dict[str, JsonValue], json.loads(req.parameters_json)),
        }
        health_channel: str = req.channel
        if req.channel == "ohlc":
            raw_interval = params.get("interval", 1)
            if isinstance(raw_interval, int):
                health_channel = f"ohlc:{interval_to_label(raw_interval)}"
        for symbol in req.symbols:
            if health_channel == "ticker" and symbol == "*":
                self._seed_ticker_health(["*"])
                continue
            if health_channel == "trade":
                self._discard_trade_retry(symbol)
            self._health_tracker.mark_pending(
                health_channel,
                symbol,
                preserve_retry_count=True,
            )
        await client.subscribe(params=params)

    def set_fast_trade_dark_recovery(self, native_symbols: frozenset[str]) -> None:
        """Recover the trade streams of these symbols early when they go dark.

        Symbols without a known WebSocket name are skipped.

        Args:
            native_symbols: Native Spot symbols whose trade streams trade
                often enough that a silence of the stale threshold means dark.
        """
        wire: set[str] = set()
        for symbol in native_symbols:
            try:
                wire.add(native_to_kraken_websocket(symbol))
            except ValueError:
                continue
        self._health_tracker.set_fast_dark_recovery("trade", frozenset(wire))

    def _start_trade_retry(self, socket: SpotWSClient, symbol: str) -> int | None:
        """Bind a unique ID to the pending attempt before sending the request.

        Only the first probe can prove continuity. After a lost ACK, even a
        duplicate might refer to a new subscription established by that probe.

        Args:
            socket: Current Spot WebSocket client.
            symbol: Wire-format symbol of the sole requested trade stream.

        Returns:
            The request ID, or None for a call without a pending entry.
        """
        entry = self._health_tracker.pending_attempt("trade", symbol)
        retry = self._trade_retries.get(symbol)
        if entry is None:
            self._discard_trade_retry(symbol)
            return None
        if (
            retry is None
            or retry.request_id is not None
            or retry.entry is not entry
            or retry.socket is not socket
        ):
            self._discard_trade_retry(symbol)
            retry = _TradeRetry(socket, entry, None)
        self._last_trade_retry_id += 1
        while self._last_trade_retry_id in self._caller_subscription_ids:
            self._last_trade_retry_id += 1
        self._trade_retries[symbol] = replace(
            retry, request_id=self._last_trade_retry_id, requested_at=entry.requested_at
        )
        return self._last_trade_retry_id

    async def _retry_subscribe(self, channel: str, symbol: str) -> None:
        """Retry a single Spot subscription without updating replay cache.

        Args:
            channel: Tracker channel key to retry.
            symbol: Kraken Spot wire-format symbol to retry.

        Returns:
            None.

        Raises:
            RuntimeError: If the WebSocket client is not connected.
            ValueError: If the channel key is unsupported.
        """
        if self._ws_client is None:
            raise RuntimeError(_WS_CLIENT_CONNECTED_MSG)
        if channel == "ticker":
            if symbol == "*":
                raise ValueError("Cannot retry wildcard ticker subscription as a single symbol")
            params = KrakenTickerSubscribeParamsSchema(symbol=[symbol]).as_params()
        elif channel == "trade":
            params = KrakenTradeSubscribeParamsSchema(symbol=[symbol]).as_params()
            request_id = self._start_trade_retry(self._ws_client, symbol)
            await self._ws_client.subscribe(params=params, req_id=request_id)
            return
        elif channel.startswith("ohlc:"):
            interval = label_to_interval(channel.removeprefix("ohlc:"))
            params = KrakenOhlcSubscribeParamsSchema(symbol=[symbol], interval=interval).as_params()
        else:
            raise ValueError(f"Unsupported subscription health channel: {channel}")
        await self._ws_client.subscribe(params=params)

    def _get_trade_client(self) -> Trade:
        if not self.api_key or not self.api_secret:
            raise KrakenOrderCredentialsError(
                "API credentials required for native Kraken Trade API"
            )
        if self._trade_client is None:
            self._trade_client = Trade(key=self.api_key, secret=self.api_secret)
            logger.debug("Initialized native Kraken Trade REST API client")
        return self._trade_client

    def _get_user_client(self) -> User:
        """Return the lazily-initialized native Kraken User REST client.

        Mirrors :meth:`_get_trade_client`: the ``kraken.spot.User``
        endpoints (open/closed orders) are needed for client-id
        verification of CCXT-unmapped native-only symbols.

        Returns:
            The cached ``User`` client instance.

        Raises:
            RuntimeError: If API credentials are missing.
        """
        if not self.api_key or not self.api_secret:
            raise RuntimeError("API credentials required for native Kraken User API")
        if self._user_client is None:
            self._user_client = User(key=self.api_key, secret=self.api_secret)
            logger.debug("Initialized native Kraken User REST API client")
        return self._user_client

    def _seconds_until_turn(self, turn: _PrivateTurn) -> float:
        """Return how long a request still waits for its pause and for Kraken's call counter."""
        room = self._call_counter.seconds_until_room(turn.points, turn.ceiling)
        return max(room, turn.pause_left())

    async def _wait_as_order(self, waiting: Awaitable[object]) -> None:
        """Wait for counter room as an order so the loss guard and reconciliation stand back."""
        self._order_turn_waiters += 1
        try:
            await waiting
        finally:
            self._order_turn_waiters -= 1

    async def _wait_for_room(self, waiting: Awaitable[object]) -> None:
        """Wait for counter room or a CCXT pause without blocking the loss guard."""
        self._room_rest_waiters += 1
        try:
            await waiting
        finally:
            self._room_rest_waiters -= 1

    async def _queue_as_private_caller(self, waiting: Awaitable[object]) -> None:
        """Wait for the nonce lock while background readers see an occupied connection."""
        self._private_rest_waiters += 1
        try:
            await waiting
        finally:
            self._private_rest_waiters -= 1

    async def _sleep_until_turn(self, turn: _PrivateTurn, delay: float, *, observer: bool) -> None:
        """Sleep for counter room or a CCXT pause at the caller's priority."""
        if observer:
            await _turn_sleep(min(delay, 0.25))
        elif turn.is_order:
            await self._wait_as_order(_turn_sleep(delay))
        else:
            await self._wait_for_room(_turn_sleep(delay))

    async def _acquire_turn_lock(self, *, observer: bool) -> float:
        """Acquire the private REST lock, counting non-reconciliation lock waiters."""
        queue_started = monotonic()
        if observer:
            await self._private_rest_lock.acquire()
        else:
            await self._queue_as_private_caller(self._private_rest_lock.acquire())
        return monotonic() - queue_started

    async def _enter_private_rest(self, turn: _PrivateTurn) -> float:
        """Take the nonce lock at a moment when the request may go out.

        The pause of a CCXT client and the wait for room in Kraken's call
        counter pass without the lock. So a request that has to wait never
        holds up an order, which waits for neither. Both are checked again
        under the lock, because another request may have gone out meanwhile.
        Reconciliation under :data:`_OBSERVER_GUARD` yields to every waiting
        reader and sleeps at most 0.25 seconds per step so orders interrupt it
        promptly.

        Args:
            turn: What the request has to wait for.

        Returns:
            Seconds spent queueing for the lock itself.

        Raises:
            PrivateRestBusyError: If a non-queueing read encounters a busy lock.
        """
        skips = _BUDGETED_LEDGER_READ.get() and not _QUEUED_LEDGER_READ.get()
        observer = _OBSERVER_GUARD.get() is not None
        retry_guard = (
            _LEDGER_RETRY_CAN_SEND.get() if turn.operation == "privatePostLedgers" else None
        )
        queued_seconds = 0.0
        while True:
            _check_observer_order()
            if retry_guard is not None:
                _check_ledger_retry_window(retry_guard)
            if observer and self._observer_should_yield():
                await _turn_sleep(0.25)
                continue
            if skips and not observer and self._order_rest_busy():
                raise PrivateRestBusyError("Kraken private REST lock is busy")
            if delay := self._seconds_until_turn(turn):
                await self._sleep_until_turn(turn, delay, observer=observer)
                continue
            queued_seconds += await self._acquire_turn_lock(observer=observer)
            if not self._seconds_until_turn(turn):
                if retry_guard is not None:
                    try:
                        _check_ledger_retry_window(retry_guard)
                    except BaseException:
                        self._private_rest_lock.release()
                        raise
                else:
                    self._call_counter.add(turn.points)
                    if turn.loss is not None:
                        turn.loss.remaining = max(0, turn.loss.remaining - 1)
                return queued_seconds
            self._private_rest_lock.release()

    async def _run_private_rest[ResultT](
        self, invoke: Callable[[], Awaitable[ResultT]], *, turn: _PrivateTurn
    ) -> ResultT:
        """Run one private invocation under the per-instance nonce lock.

        Retry callers acquire their REST slot before entering this helper,
        so neither slot waits nor backoff sleeps occur while the lock is
        held. Shielding leaves the dispatched invocation running when its
        caller is cancelled; only its done callback releases the lock,
        after the blocking worker has actually finished. The context guard
        rejects nested entry because asyncio locks are not reentrant. It
        targets async/coroutine invocations; synchronous worker-thread
        callables cannot await a nested private invocation. Background ledger
        reads opt into try-acquire-or-skip. On the event loop, the contention
        check and an uncontended ``Lock.acquire`` fast path do not yield, so
        check-and-take is atomic. The self-maintained waiter count also catches
        released-but-not-yet-resumed locks without using private lock attrs.
        Account reads behind an order decision queue like the order itself.

        CCXT's 30-second and python-kraken-sdk's 10-second HTTP bounds are
        per socket operation (connect and each read), not total wall-clock.
        Worst-case trading delay is about 30 seconds per queued private call
        ahead. A caller-side wall-clock timeout is deliberately not added:
        queued and in-flight timeouts would be indistinguishable and could
        manufacture order-unknown states for orders that were never sent.
        :meth:`get_order_after_cancel` is the one exception. It only reads, so
        nothing depends on whether its request went out.

        Args:
            invoke: Factory for the coroutine or future performing one call.
            turn: Operation name of the call and what it waits for.

        Returns:
            Result returned by the private invocation.

        Raises:
            RuntimeError: If the current invocation attempts nested entry.
            PrivateRestBusyError: If a background read would have to queue.
        """
        if _IN_PRIVATE_REST.get():
            raise RuntimeError("nested Kraken private REST call would deadlock the nonce lock")
        holder = self._private_rest_holder
        wait_seconds = await self._enter_private_rest(turn)
        self._private_rest_holder = turn.operation
        self._private_rest_started = asyncio.get_running_loop().time()
        try:
            if wait_seconds >= _PRIVATE_REST_LOCK_WAIT_WARN_S:
                logger.warning(
                    f"Kraken private REST nonce lock waited {wait_seconds:.3f}s "
                    f"for {turn.operation}; holder at wait start: {holder or 'unknown'}"
                )
            token = _IN_PRIVATE_REST.set(True)
            try:
                invocation = asyncio.ensure_future(invoke())
            finally:
                _IN_PRIVATE_REST.reset(token)
            invocation.add_done_callback(self._release_private_rest_lock)
        except BaseException:
            self._private_rest_holder = None
            self._private_rest_lock.release()
            raise
        return await asyncio.shield(invocation)

    def _release_private_rest_lock[ResultT](self, invocation: asyncio.Future[ResultT]) -> None:
        """Clear the holder and release after dispatch, consuming orphan outcomes.

        A refusal because of too many requests also fills the call counter.

        Args:
            invocation: Completed private invocation holding the lock.

        Returns:
            None.
        """
        with contextlib.suppress(asyncio.CancelledError):
            if is_call_limit_refusal(invocation.exception()):
                self._call_counter.fill()
        self._private_rest_holder = None
        self._private_rest_lock.release()

    async def _invoke_with_retry_slot(
        self,
        func: Callable[..., Any],
        *args: Any,
        egress_kind: KrakenRestOperationKind | None = None,
        egress_operation: str | None = None,
        egress_target: RestProxyTarget | None = None,
        **kwargs: Any,
    ) -> Any:
        """Given a REST callable, when one retry attempt runs, then return its result.

        The REST slot is acquired before any private nonce lock, ensuring a
        slot waiter never blocks other private requests by holding that lock.
        Successful trading calls reset the shared failure count; budgeted ledger
        reads preserve it. A skipped read has already consumed a local REST-slot
        token, which is the local limiter and not Kraken's API counter.

        Args:
            func: Function to call (sync or async).
            *args: Positional arguments for func.
            egress_kind: Optional REST routing classification for sync Kraken calls.
            egress_operation: Stable operation name for the egress identity.
            egress_target: External client/session proxy target.
            **kwargs: Keyword arguments for func.

        Returns:
            Result of the function call.

        Raises:
            Exception: Propagates acquisition or invocation failures unchanged.
        """
        await self._acquire_rest_slot()
        result = await self._invoke_func(
            func,
            *args,
            egress_kind=egress_kind,
            egress_operation=egress_operation,
            egress_target=egress_target,
            **kwargs,
        )
        if not _BUDGETED_LEDGER_READ.get():
            self._circuit_failures = 0
        return result

    async def _with_retry(
        self,
        func: Callable[..., Any],
        *args: Any,
        retry_network_errors: bool = True,
        egress_kind: KrakenRestOperationKind | None = None,
        egress_operation: str | None = None,
        egress_target: RestProxyTarget | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute function with retry and circuit breaker logic.

        Non-idempotent venue mutations (order creation) MUST pass
        ``retry_network_errors=False``: a network-class failure such as
        ``ccxt.RequestTimeout`` is AMBIGUOUS — the request may have
        reached Kraken and executed even though no response came back.
        Kraken deduplicates ``cl_ord_id`` only among OPEN orders and all
        strategy orders are MARKET (filled instantly, never open), so a
        blind re-send after a send-then-timeout can double-place a real
        position. With the flag off, trading network failures still feed the
        circuit breaker but raise immediately. Budgeted ledger reads instead
        preserve the trading circuit's failure count on both failure and success.
        Rate-limit retries remain enabled for other calls because a 429 is a
        definitive venue-side rejection and re-sending cannot duplicate.

        Args:
            func: Function to call (sync or async).
            *args: Positional arguments for func.
            retry_rate_limit_errors: Whether a rejected request may spend another
                API-counter reservation. Disabled for budgeted ledger reads.
            retry_network_errors: When False, raise network-class errors
                immediately instead of retrying. Trading calls account for the
                failure; budgeted ledger reads leave shared circuit state intact.
            egress_kind: Optional REST routing classification for sync
                Kraken calls.
            egress_operation: Stable operation name for the egress identity.
            egress_target: External client/session proxy target.
            **kwargs: Keyword arguments for func.

        Returns:
            Result of the function call.

        Raises:
            RuntimeError: If circuit breaker is open.
            Exception: If all retries exhausted or unexpected error.
        """
        retry_rate_limit_errors = kwargs.pop("retry_rate_limit_errors", True)
        if time.time() < self._circuit_open_until:
            raise CircuitBreakerOpenError("Circuit breaker open")
        max_retries = 3
        base_delay = 1.0
        attempt = 0
        while True:
            try:
                return await self._invoke_with_retry_slot(
                    func,
                    *args,
                    egress_kind=egress_kind,
                    egress_operation=egress_operation,
                    egress_target=egress_target,
                    **kwargs,
                )
            except ccxt.RateLimitExceeded:
                if not retry_rate_limit_errors:
                    raise
                attempt = await self._handle_rate_limit(attempt, max_retries, base_delay)
            except PrivateRestBusyError:
                raise
            except (ccxt.NetworkError, ccxt.ExchangeNotAvailable) as e:
                if not retry_network_errors:
                    if not _BUDGETED_LEDGER_READ.get():
                        self._record_unretried_network_failure(e)
                    raise
                attempt = await self._handle_network_error(e, attempt, max_retries, base_delay)
            except Exception as e:
                self._log_retry_failure(e)
                raise

    @staticmethod
    def _log_retry_failure(error: Exception) -> None:
        """Keep private order and trade proof details out of diagnostics."""
        if _EXACT_TRADE_GROUP_READ.get():
            logger.warning("Kraken trade group lookup failed ({})", type(error).__name__)
        else:
            logger.error(f"Unexpected error: {error}")

    async def _invoke_func(
        self,
        func: Callable[..., Any],
        *args: Any,
        egress_kind: KrakenRestOperationKind | None = None,
        egress_operation: str | None = None,
        egress_target: RestProxyTarget | None = None,
        **kwargs: Any,
    ) -> Any:
        """Invoke a function, awaiting if it is a coroutine.

        Synchronous callables (CCXT REST helpers, native Kraken Trade
        REST SDK) are dispatched via the client-owned bounded REST pool
        (``_dispatch_blocking``) so a slow Kraken REST round-trip (2–5s
        under network jitter has been observed) neither blocks the
        executor event loop nor competes for the loop's shared default
        executor (audit P1-5). Async callables stay on the event loop;
        private and unclassified calls of either kind use the nonce lock.

        Args:
            func: Function to call.
            *args: Positional arguments.
            egress_kind: Optional REST routing classification for sync
                Kraken calls.
            egress_operation: Stable operation name for the egress identity.
            egress_target: External client/session proxy target.
            **kwargs: Keyword arguments.

        Returns:
            Result of the function call.
        """
        if inspect.iscoroutinefunction(func):
            if egress_kind == "public_read":
                return await func(*args, **kwargs)
            return await self._run_private_rest(
                lambda: func(*args, **kwargs),
                turn=self._private_turn(
                    egress_operation or cast(str, getattr(func, "__name__", "unknown")),
                    egress_kind,
                    egress_target,
                ),
            )
        if egress_kind is not None:
            if egress_operation is None or egress_target is None:
                raise RuntimeError("Kraken REST egress routing requires operation and target")
            return await self._dispatch_routed_rest(
                operation=egress_operation,
                kind=egress_kind,
                target=egress_target,
                sync_call=lambda: func(*args, **kwargs),
            )
        return await self._run_private_rest(
            lambda: self._dispatch_blocking(func, *args, **kwargs),
            turn=self._private_turn(
                egress_operation or cast(str, getattr(func, "__name__", "unknown"))
            ),
        )

    @staticmethod
    async def _handle_rate_limit(attempt: int, max_retries: int, base_delay: float) -> int:
        """Handle rate limit exceeded by sleeping with exponential backoff.

        Args:
            attempt: Current attempt number.
            max_retries: Maximum number of retries.
            base_delay: Base delay in seconds.

        Returns:
            Incremented attempt number.

        Raises:
            ccxt.RateLimitExceeded: If max retries exhausted.
        """
        logger.warning(f"Rate limit exceeded, retrying in {base_delay * (2**attempt)}s")
        if attempt < max_retries - 1:
            attempt += 1
            await _retry_sleep(base_delay * (2 ** (attempt - 1)))
            return attempt
        raise ccxt.RateLimitExceeded("Rate limit exceeded after max retries")

    def _record_unretried_network_failure(self, error: Exception) -> None:
        """Feed the circuit breaker for a network failure that will not be retried.

        Mirrors the exhaustion path of ``_handle_network_error`` (failure
        increment plus breaker-open check at raise time) so that
        non-retried order submissions still trip the breaker under a
        sustained outage instead of hammering the venue once per command.

        Args:
            error: The network error that occurred.

        Returns:
            None.
        """
        logger.warning(f"Network error (no retry, non-idempotent call): {error}")
        self._circuit_failures += 1
        if self._circuit_failures >= self._max_failures:
            self._circuit_open_until = time.time() + self._circuit_timeout
            logger.error("Circuit breaker opened due to repeated failures")

    async def _handle_network_error(
        self, error: Exception, attempt: int, max_retries: int, base_delay: float
    ) -> int:
        """Handle network errors with retry and circuit breaker.

        Args:
            error: The network error that occurred.
            attempt: Current attempt number.
            max_retries: Maximum number of retries.
            base_delay: Base delay in seconds.

        Returns:
            Incremented attempt number.

        Raises:
            Exception: If max retries exhausted (re-raises original).
        """
        logger.warning(f"Network error: {error}, retrying in {base_delay * (2**attempt)}s")
        self._circuit_failures += 1
        if attempt < max_retries - 1:
            attempt += 1
            await _retry_sleep(base_delay * (2 ** (attempt - 1)))
            return attempt
        if self._circuit_failures >= self._max_failures:
            self._circuit_open_until = time.time() + self._circuit_timeout
            logger.error("Circuit breaker opened due to repeated failures")
        raise

    def _convert_ccxt_order(self, ccxt_order: dict[str, Any]) -> ExchangeOrderSnapshot:
        """Convert a CCXT order dict to an ExchangeOrderSnapshot.

        Uses module-level _CCXT_STATUS_MAP, _CCXT_SIDE_MAP, and _CCXT_TYPE_MAP
        to translate CCXT string values to internal enum types.
        """
        ccxt_symbol = ccxt_order.get("symbol")
        native_symbol = ccxt_to_native(ccxt_symbol) if ccxt_symbol else ""
        info = ccxt_order.get("info")
        raw_amount = _mapping_nonneg_finite_float(ccxt_order, "amount")
        raw_filled = _mapping_nonneg_finite_float(ccxt_order, "filled")
        raw_remaining = _mapping_nonneg_finite_float(ccxt_order, "remaining")
        return ExchangeOrderSnapshot(
            id=ccxt_order["id"],
            reduce_only=ccxt_order.get("reduceOnly") is True
            or (isinstance(info, dict) and info.get("reduce_only") is True),
            client_order_id=ccxt_order.get("clientOrderId"),
            symbol=native_symbol,
            side=_CCXT_SIDE_MAP.get(ccxt_order.get("side", ""), OrderSideEnum.BUY),
            type=_resolve_ccxt_order_type(ccxt_order),
            amount=_reported_float(raw_amount),
            price=_resolve_ccxt_fill_price(ccxt_order),
            average_price=_resolve_ccxt_average_price(ccxt_order),
            status=_CCXT_STATUS_MAP[ccxt_order["status"]],
            filled=_reported_float(raw_filled),
            remaining=_reported_float(raw_remaining),
            timestamp=(
                ccxt_order["timestamp"] / 1000.0 if ccxt_order.get("timestamp") else time.time()
            ),
            fee=float(ccxt_order["fee"]["cost"]) if ccxt_order.get("fee") else None,
            fee_currency=(
                str(ccxt_order["fee"]["currency"])
                if ccxt_order.get("fee") and ccxt_order["fee"].get("currency")
                else None
            ),
            filled_reported=_ccxt_order_fill_reported(
                ccxt_order, raw_amount, raw_filled, raw_remaining
            ),
        )

    def _convert_kraken_user_order(
        self, txid: str, payload: dict[str, Any], expected_symbol: str
    ) -> ExchangeOrderSnapshot:
        """Convert a verified native order entry to a snapshot.

        Field semantics follow :meth:`_convert_ccxt_order`: the raw
        ``descr.ordertype`` is authoritative for the order type (the
        unified ccxt type would collapse stop orders to their base
        type, #156) and an unknown ``status`` raises so the caller
        treats the answer as could-not-verify instead of guessing.
        Price: for trigger-bearing types (stop/take-profit/trailing)
        ``descr.price`` is the TRIGGER, so the executable limit leg
        ``descr.price2`` is used instead; plain orders use
        ``descr.price``; the executed average (``price``) is the
        fallback once something filled, never a fabricated zero. Fee
        currency resolves from ``oflags`` via
        :func:`_native_fee_currency` (ccxt parity).

        Args:
            txid: Venue order id (the key of the orders dict entry).
            payload: Raw order returned by the native User API.
            expected_symbol: Native symbol expected from the reported pair.

        Returns:
            The converted snapshot.

        Raises:
            KeyError: If the order ``status`` is missing or unknown.
            RuntimeError: If the reported pair does not prove the expected instrument.
        """
        descr = _kraken_user_order_descr(payload)
        pair = _mapping_string_value(descr, "pair")
        native_symbol = self._resolve_oneshot_open_order_pair(pair)
        if native_symbol is None or native_symbol != expected_symbol:
            raise RuntimeError(
                f"Kraken order {txid} returned pair {pair!r}, "
                f"which does not verify expected instrument {expected_symbol!r}"
            )
        raw_amount = _mapping_nonneg_finite_float(payload, "vol")
        raw_filled = _mapping_nonneg_finite_float(payload, "vol_exec")
        amount = _reported_float(raw_amount)
        filled = _reported_float(raw_filled)
        order_type = _resolve_kraken_user_order_type(_mapping_string_value(descr, "ordertype"))
        limit_price = _resolve_kraken_user_limit_price(descr, order_type)
        average_price = _mapping_float_value(payload, "price")
        price = _resolve_native_order_price(limit_price, filled, average_price)
        fee = _mapping_optional_float_value(payload, "fee")
        return ExchangeOrderSnapshot(
            id=txid,
            client_order_id=payload.get("cl_ord_id"),
            symbol=native_symbol,
            side=_CCXT_SIDE_MAP.get(_mapping_string_value(descr, "type"), OrderSideEnum.BUY),
            type=order_type,
            amount=amount,
            price=price,
            average_price=_resolve_native_order_price(0.0, filled, average_price),
            status=_CCXT_STATUS_MAP[str(payload["status"])],
            filled=filled,
            remaining=max(0.0, amount - filled),
            timestamp=_resolve_kraken_user_order_timestamp(payload.get("opentm")),
            fee=fee,
            fee_currency=_resolve_kraken_user_fee_currency(
                native_symbol, _mapping_string_value(payload, "oflags"), fee
            ),
            filled_reported=raw_amount is not None and raw_filled is not None,
            reduce_only=payload.get("reduce_only") is True,
        )

    def _convert_kraken_native_order(
        self, kraken_response: dict[str, Any], request: ExchangeOrderRequest
    ) -> ExchangeOrderSnapshot:
        txid = _kraken_native_txid(kraken_response)
        return ExchangeOrderSnapshot(
            id=txid,
            client_order_id=request.client_order_id,
            symbol=request.symbol,
            side=request.side,
            type=request.type,
            amount=float(request.amount),
            price=float(request.price) if request.price else None,
            status=ExchangeOrderStatusEnum.PENDING,
            filled=float("0"),
            remaining=float(request.amount),
            timestamp=time.time(),
            fee=None,
        )
