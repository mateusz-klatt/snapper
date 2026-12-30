"""Tests for Walutomat exchange client."""

import asyncio
import base64
import contextlib
import math
from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from urllib.parse import parse_qs
from urllib.parse import urlsplit

import httpx
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from loguru import logger

import snapper.infrastructure.exchanges.implementations.walutomat as walutomat_mod
from snapper.application.portfolio.spot_anchor_witness import decode_execution_cumulative
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.infrastructure.exchanges.contracts import CandleUpdate
from snapper.infrastructure.exchanges.contracts import CapabilityStatus
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import ExecutionUpdate
from snapper.infrastructure.exchanges.contracts import NativeBalanceEntry
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.contracts import TickerUpdate
from snapper.infrastructure.exchanges.contracts import VenueAccountHistoryItem
from snapper.infrastructure.exchanges.contracts import VenueAccountHistoryTip
from snapper.infrastructure.exchanges.contracts import VenueOrderFillLegs
from snapper.infrastructure.exchanges.errors import AmbiguousOrderCancelError
from snapper.infrastructure.exchanges.errors import AmbiguousOrderSubmitError
from snapper.infrastructure.exchanges.errors import OrderNotionalWireBoundError
from snapper.infrastructure.exchanges.implementations.walutomat import WALUTOMAT_MAX_RELATIVE_SPREAD
from snapper.infrastructure.exchanges.implementations.walutomat import WalutomatExchangeClient
from snapper.infrastructure.exchanges.implementations.walutomat import _active_execution_status
from snapper.infrastructure.exchanges.implementations.walutomat import _parse_walutomat_decimal
from snapper.infrastructure.exchanges.implementations.walutomat import _parse_walutomat_exec_id
from snapper.infrastructure.exchanges.implementations.walutomat import _parse_walutomat_history_item
from snapper.infrastructure.exchanges.implementations.walutomat import (
    _parse_walutomat_recon_exec_id,
)
from snapper.infrastructure.exchanges.implementations.walutomat import _should_emit_active_execution
from snapper.infrastructure.exchanges.implementations.walutomat import _snapshot_tracked_order
from snapper.infrastructure.exchanges.implementations.walutomat import _TrackedOrder
from snapper.infrastructure.exchanges.implementations.walutomat import _walutomat_exec_id
from snapper.infrastructure.exchanges.implementations.walutomat import _walutomat_operation_detail
from snapper.infrastructure.exchanges.implementations.walutomat import walutomat_quote
from snapper.infrastructure.exchanges.implementations.walutomat import walutomat_quote_refusal
from snapper.infrastructure.exchanges.schemas.walutomat import WalutomatBestOffer
from snapper.infrastructure.exchanges.schemas.walutomat import WalutomatMarketPair
from snapper.infrastructure.exchanges.schemas.walutomat import WalutomatMarketResponse
from snapper.infrastructure.network.egress_context import egress_identity
from snapper.infrastructure.network.egress_context import executor_egress_scope
from snapper.infrastructure.network.egress_exceptions import AllRoutesQuarantinedError
from snapper.infrastructure.network.egress_models import EgressPoolConfig
from snapper.infrastructure.network.egress_models import RouteConfig
from snapper.infrastructure.network.egress_pool import EgressPool
from snapper.infrastructure.network.egress_pool import configure_egress_pool
from snapper.infrastructure.network.egress_pool import reset_egress_pool


class StubResponse:
    """Stub HTTP response for Walutomat exchange tests."""

    def __init__(self, payload: Any, status_code: int = 200) -> None:
        """Initialize the instance."""
        self._payload = payload
        self.status_code = status_code

    def json(self) -> Any:
        """Return JSON payload."""
        return self._payload

    def raise_for_status(self) -> None:
        """Raise exception for HTTP error status codes."""
        if self.status_code >= 400:
            raise httpx.HTTPError(f"HTTP error: {self.status_code}")


class StubAsyncClient:
    """Stub async HTTP client for Walutomat exchange tests."""

    def __init__(
        self,
        get_responses: list[StubResponse | Exception] | None = None,
        post_responses: list[StubResponse | Exception] | None = None,
    ) -> None:
        """Initialize the instance."""
        self.get_responses = list(get_responses or [])
        self.post_responses = list(post_responses or [])
        self.get_calls: list[tuple[str, dict[str, Any]]] = []
        self.post_calls: list[tuple[str, dict[str, Any]]] = []
        self.closed = False

    async def get(self, url: str, **kwargs: Any) -> StubResponse:
        """Handle GET request and return stub response."""
        self.get_calls.append((url, kwargs))
        if not self.get_responses:
            raise AssertionError(f"Unexpected GET call: {url}")
        response = self.get_responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response

    async def post(self, url: str, **kwargs: Any) -> StubResponse:
        """Handle POST request and return stub response."""
        self.post_calls.append((url, kwargs))
        if not self.post_responses:
            raise AssertionError(f"Unexpected POST call: {url}")
        response = self.post_responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response

    async def aclose(self) -> None:
        """Close the client."""
        self.closed = True


def _generate_private_key_pem() -> str:
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem_bytes = private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    return pem_bytes.decode()


@pytest.fixture(autouse=True)
def stub_symbol_aliases(monkeypatch: pytest.MonkeyPatch) -> None:
    """Provide stubbed symbol mapping functions for Walutomat tests."""

    def to_ws(symbol: str) -> str:
        normalized = symbol.replace("/", "-")
        base, quote = normalized.split("-")
        return f"{base}_{quote}"

    def to_rest(symbol: str) -> str:
        normalized = symbol.replace("/", "-")
        base, quote = normalized.split("-")
        return f"{base}{quote}"

    def ws_to_native(symbol: str) -> str:
        base, quote = symbol.split("_")
        return f"{base}-{quote}"

    def rest_to_native(symbol: str) -> str:
        base = symbol[:3]
        quote = symbol[3:]
        return f"{base}-{quote}"

    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.native_to_walutomat_ws", to_ws
    )
    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.native_to_walutomat_rest",
        to_rest,
    )
    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.walutomat_ws_to_native",
        ws_to_native,
    )
    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.walutomat_rest_to_native",
        rest_to_native,
    )


@pytest.mark.asyncio
async def test_connect_success(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify successful connection fetches market data.

    Given: A stub HTTP client returning market data,
    When: connect() is called,
    Then: Supported pairs are populated and client is closed on disconnect.
    """
    response_payload: list[dict[str, Any]] = [
        {
            "pair": "EUR_PLN",
            "bestOffers": {"bid_now": 4.3107, "ask_now": 4.3157, "forex_now": 4.3166},
        }
    ]
    stub_client = StubAsyncClient(get_responses=[StubResponse(response_payload)])

    def client_factory(*_args: Any, **_kwargs: Any) -> StubAsyncClient:
        return stub_client

    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.httpx.AsyncClient",
        client_factory,
    )
    client = WalutomatExchangeClient()
    await client.connect()
    assert client.get_supported_pairs() == ["EUR-PLN"]
    await client.disconnect()
    assert stub_client.closed is True


@pytest.mark.asyncio
async def test_connect_failure_closes_client(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify connection failure closes HTTP client.

    Given: A stub HTTP client returning 500 error,
    When: connect() is called,
    Then: ConnectionError is raised and client is cleaned up.
    """
    failing_response = StubResponse([], status_code=500)
    stub_client = StubAsyncClient(get_responses=[failing_response])

    def client_factory(*_args: Any, **_kwargs: Any) -> StubAsyncClient:
        return stub_client

    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.httpx.AsyncClient",
        client_factory,
    )
    client = WalutomatExchangeClient()
    with pytest.raises(ConnectionError, match="Failed to connect"):
        await client.connect()
    assert stub_client.closed is True
    assert client._http_client is None


def test_sign_request_requires_private_key() -> None:
    """Verify sign_request requires private key.

    Given: A client without private key,
    When: _sign_request() is called,
    Then: RuntimeError is raised.
    """
    client = WalutomatExchangeClient()
    with pytest.raises(RuntimeError, match="Trading API requires authentication"):
        client._sign_request("2026-01-01T00:00:00Z", "/endpoint")


def test_sign_request_returns_signature() -> None:
    """Verify sign_request returns valid signature.

    Given: A client with API key and private key,
    When: _sign_request() is called,
    Then: Non-empty signature string is returned.
    """
    client = WalutomatExchangeClient(
        api_key="key",
        private_key_data=_generate_private_key_pem(),
    )
    signature = client._sign_request("2026-01-01T00:00:00Z", "/endpoint")
    assert isinstance(signature, str)
    assert signature != ""


def test_get_auth_headers_requires_api_key() -> None:
    """Verify get_auth_headers requires API key.

    Given: A client without API key,
    When: _get_auth_headers() is called,
    Then: RuntimeError is raised.
    """
    client = WalutomatExchangeClient()
    with pytest.raises(RuntimeError, match="provide api_key"):
        client._get_auth_headers("/endpoint")


def test_get_auth_headers_without_private_key() -> None:
    """Verify get_auth_headers with only API key.

    Given: A client with API key but no private key,
    When: _get_auth_headers() is called,
    Then: Only X-API-Key header is returned.
    """
    client = WalutomatExchangeClient(api_key="test-key")
    headers = client._get_auth_headers("/endpoint")
    assert headers == {"X-API-Key": "test-key"}


def test_get_auth_headers_with_signature(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify get_auth_headers includes signature.

    Given: A client with API key and private key,
    When: _get_auth_headers() is called with body,
    Then: Headers include key, timestamp, and signature.
    """
    client = WalutomatExchangeClient(
        api_key="key",
        private_key_data=_generate_private_key_pem(),
    )

    class FakeDateTime:
        @staticmethod
        def now(tz: Any) -> Any:
            class FakeMoment:
                def strftime(self, fmt: str) -> str:
                    return "2026-01-01T00:00:00Z"

            return FakeMoment()

    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.datetime", FakeDateTime
    )
    headers = client._get_auth_headers("/endpoint", "body=test")
    assert headers["X-API-Key"] == "key"
    assert headers["X-API-Timestamp"] == "2026-01-01T00:00:00Z"
    assert "X-API-Signature" in headers


@pytest.mark.asyncio
async def test_fetch_market_data_requires_connection() -> None:
    """Verify fetch_market_data requires connection.

    Given: An unconnected client,
    When: _fetch_market_data() is called,
    Then: RuntimeError is raised.
    """
    client = WalutomatExchangeClient()
    with pytest.raises(RuntimeError, match="Not connected"):
        await client._fetch_market_data()


@pytest.mark.asyncio
async def test_get_ticker_success() -> None:
    """Verify get_ticker marks on the top-of-book mid, not on forex_now.

    Given: A connected client holding the production quote shape measured on
        2026-07-25 15:58 (bid 4.3107 / ask 4.3157 / forex_now 4.3166, which
        sat ABOVE the ask),
    When: get_ticker() is called for a symbol,
    Then: TickerSnapshot.last is the mid 4.3132, differs from forex_now, and
        sits strictly inside the tradable spread.
    """
    payload: list[dict[str, Any]] = [
        {
            "pair": "EUR_PLN",
            "bestOffers": {"bid_now": 4.3107, "ask_now": 4.3157, "forex_now": 4.3166},
        }
    ]
    client = WalutomatExchangeClient()
    stub_client = StubAsyncClient(get_responses=[StubResponse(payload)])
    client._http_client = cast(httpx.AsyncClient, stub_client)
    ticker = await client.get_ticker("EUR-PLN")
    assert ticker.symbol == "EUR-PLN"
    assert math.isclose(ticker.bid, 4.3107, rel_tol=1e-9)
    assert math.isclose(ticker.ask, 4.3157, rel_tol=1e-9)
    assert math.isclose(ticker.last, 4.3132, rel_tol=1e-9)
    assert not math.isclose(ticker.last, 4.3166, rel_tol=1e-9)
    assert ticker.bid < ticker.last < ticker.ask


@pytest.mark.asyncio
async def test_get_ticker_missing_symbol() -> None:
    """Verify get_ticker raises for missing symbol.

    Given: A connected client without requested symbol data,
    When: get_ticker() is called for missing symbol,
    Then: ValueError is raised.
    """
    payload: list[dict[str, Any]] = [
        {
            "pair": "USD_PLN",
            "bestOffers": {"bid_now": 3.9512, "ask_now": 3.9556, "forex_now": 3.9571},
        }
    ]
    client = WalutomatExchangeClient()
    stub_client = StubAsyncClient(get_responses=[StubResponse(payload)])
    client._http_client = cast(httpx.AsyncClient, stub_client)
    with pytest.raises(ValueError, match="Available"):
        await client.get_ticker("EUR-PLN")


def test_get_supported_pairs_requires_data() -> None:
    """Verify get_supported_pairs requires data.

    Given: A client without market data,
    When: get_supported_pairs() is called,
    Then: RuntimeError is raised.
    """
    client = WalutomatExchangeClient()
    with pytest.raises(RuntimeError, match="No data available"):
        client.get_supported_pairs()


def test_get_supported_pairs_returns_symbols() -> None:
    """Verify get_supported_pairs returns native symbols.

    Given: A client with cached market data,
    When: get_supported_pairs() is called,
    Then: List of native symbols is returned.
    """
    client = WalutomatExchangeClient()
    client._last_data = {
        "EUR_PLN": WalutomatMarketPair.model_validate(
            {
                "pair": "EUR_PLN",
                "bestOffers": {"bid_now": 4.3107, "ask_now": 4.3157, "forex_now": 4.3166},
            }
        ),
        "USD_PLN": WalutomatMarketPair.model_validate(
            {
                "pair": "USD_PLN",
                "bestOffers": {"bid_now": 3.9512, "ask_now": 3.9556, "forex_now": 3.9571},
            }
        ),
    }
    pairs = client.get_supported_pairs()
    assert pairs == ["EUR-PLN", "USD-PLN"]


@pytest.mark.asyncio
async def test_subscribe_instruments_yields_pairs(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify subscribe_instruments yields instrument metadata.

    Given: A running client with market data,
    When: subscribe_instruments() is iterated,
    Then: Instrument dictionaries with native_symbol are yielded.
    """
    client = WalutomatExchangeClient()
    client._running = True
    client._http_client = AsyncMock()

    def fake_market_response() -> dict[str, WalutomatMarketPair]:
        response: dict[str, WalutomatMarketPair] = WalutomatMarketResponse.from_api_response(
            [
                {
                    "pair": "EUR_PLN",
                    "bestOffers": {"bid_now": 4.3107, "ask_now": 4.3157, "forex_now": 4.3166},
                },
                {
                    "pair": "BAD",
                    "bestOffers": {"bid_now": 1.9012, "ask_now": 1.9044, "forex_now": 1.9061},
                },
            ]
        ).to_dict()
        return response

    monkeypatch.setattr(
        client, "_fetch_market_data", AsyncMock(return_value=fake_market_response())
    )
    items: list[dict[str, Any]] = []
    async for inst in client.subscribe_instruments():
        items.append(inst)
    assert items
    assert items[0]["native_symbol"] == "EUR-PLN"


def test_polling_loop_backoff_error_does_not_stop_running() -> None:
    """Verify HTTP error backoff does not stop the client.

    Given: A client with max_consecutive_errors=1,
    When: An HTTP error reaches the threshold,
    Then: Running remains True and backoff state is set.
    """
    client = WalutomatExchangeClient(polling_interval=0.0)
    client._running = True
    client._max_consecutive_errors = 1
    client._handle_http_error(httpx.HTTPError("fail"))
    assert client._running is True
    assert client._backoff_until > 0.0


@pytest.mark.asyncio
async def test_get_order_not_found(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify get_order raises for missing order.

    Given: A connected client with empty API result,
    When: get_order() is called,
    Then: ValueError is raised.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse({"success": True, "result": []})
    stub_client = StubAsyncClient(get_responses=[get_resp])
    client._http_client = cast(httpx.AsyncClient, stub_client)
    monkeypatch.setattr(client, "_get_auth_headers", lambda *_args, **_kwargs: {"X-API-Key": "k"})
    with pytest.raises(ValueError):
        await client.get_order("abc")


@pytest.mark.asyncio
async def test_get_orders_filters_and_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify get_orders applies filters and limit.

    Given: A connected client with multiple orders,
    When: get_orders() is called with symbol filter and limit,
    Then: Filtered and limited orders are returned.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse(
        {
            "success": True,
            "result": [
                {
                    "orderId": "1",
                    "submitId": "c1",
                    "currencyPair": "EURPLN",
                    "buySell": "BUY",
                    "limitPrice": 4.2,
                    "volume": 1.0,
                    "status": "ACTIVE",
                    "boughtAmount": 0.5,
                },
                {
                    "orderId": "2",
                    "submitId": "c2",
                    "currencyPair": "USDPLN",
                    "buySell": "SELL",
                    "limitPrice": 4.0,
                    "volume": 2.0,
                    "status": "CLOSED",
                    "completion": 100,
                    "soldAmount": 2.0,
                    "boughtAmount": 2.0,
                },
            ],
        }
    )
    http_client = StubAsyncClient(get_responses=[get_resp])
    client._http_client = cast(httpx.AsyncClient, http_client)
    orders = await client.get_orders(symbol="EUR-PLN", limit=1)
    assert len(orders) == 1
    assert orders[0].symbol == "EUR-PLN"


def _active_order_row(
    order_id: str,
    submit_ts: str | None,
    *,
    pair: str = "USDPLN",
    status: str = "ACTIVE",
) -> JsonObject:
    """Build a synthetic order with an independently controlled page timestamp."""
    return {
        "orderId": order_id,
        "submitId": f"submit-{order_id}",
        "submitTs": submit_ts,
        "currencyPair": pair,
        "buySell": "BUY",
        "limitPrice": "4.2",
        "volume": "1.0",
        "status": status,
        "boughtAmount": "0",
    }


def _stub_active_orders(
    monkeypatch: pytest.MonkeyPatch, responses: list[StubResponse | Exception], page_size: int = 3
) -> tuple[WalutomatExchangeClient, StubAsyncClient]:
    """Use small synthetic pages on a connected client without network transport."""
    monkeypatch.setattr(walutomat_mod, "_ACTIVE_ORDER_PAGE_SIZE", page_size)
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    stub = StubAsyncClient(get_responses=responses)
    client._http_client = cast(httpx.AsyncClient, stub)
    monkeypatch.setattr(client, "_acquire_rest_slot", AsyncMock())
    return client, stub


@pytest.mark.asyncio
async def test_get_orders_carries_oldest_group_and_limits_after_filtering(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Find a matching order hidden behind a timestamp tie on the first page.

    Given: The oldest timestamp group spans a boundary after unrelated rows,
    When: Only one matching active order is requested,
    Then: The deferred group is re-read and the exact encoded query is signed
        after admission to the REST rate limit on each page.
    """
    cursor = "2026-07-30T12:03:00.123456+01:00"
    oldest = "2026-07-30T11:02:00Z"
    deferred = _active_order_row("deferred", oldest)
    first = [
        _active_order_row("newest", "2026-07-30T11:05:00Z"),
        _active_order_row("wrong-status", "2026-07-30T11:04:00Z", pair="EURPLN", status="CLOSED"),
        _active_order_row("cursor", cursor),
        deferred,
    ]
    second = [deferred, _active_order_row("hidden", oldest, pair="EURPLN")]
    client, stub = _stub_active_orders(
        monkeypatch,
        [StubResponse({"success": True, "result": page}) for page in (first, second)],
        page_size=4,
    )
    actions: list[str] = []

    async def acquire() -> None:
        actions.append("acquire")

    def sign(endpoint: str, body: str) -> dict[str, str]:
        assert body == ""
        actions.append(endpoint)
        return {"signed": endpoint}

    monkeypatch.setattr(client, "_acquire_rest_slot", acquire)
    monkeypatch.setattr(client, "_get_auth_headers", sign)

    orders = await client.get_orders(symbol="EUR-PLN", status=ExchangeOrderStatusEnum.OPEN, limit=1)

    assert [order.id for order in orders] == ["hidden"]
    path = "/api/v2.0.0/market_fx/orders/active"
    first_path = f"{path}?itemLimit=4"
    second_path = f"{first_path}&olderThan=2026-07-30T12%3A03%3A00.123456%2B01%3A00"
    assert actions == ["acquire", first_path, "acquire", second_path]
    for (url, request), endpoint in zip(stub.get_calls, (first_path, second_path), strict=True):
        parsed = urlsplit(url)
        assert f"{parsed.path}?{parsed.query}" == endpoint
        assert request["headers"] == {"signed": endpoint}


@pytest.mark.asyncio
async def test_find_order_by_client_id_finds_order_on_later_active_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Resolve a submitId through the complete active-order scan.

    Given: The active order is older than the beginning of the active list,
    When: The client checks its submitId,
    Then: The active snapshot is returned without consulting account history.
    """
    tail = _active_order_row("tail", "2026-07-30T11:01:00Z")
    first = [
        _active_order_row("new", "2026-07-30T11:03:00Z"),
        _active_order_row("boundary", "2026-07-30T11:02:00Z"),
        tail,
    ]
    second = [tail, _active_order_row("wanted", "2026-07-30T11:00:00Z", pair="EURPLN")]
    client, stub = _stub_active_orders(
        monkeypatch, [StubResponse({"success": True, "result": page}) for page in (first, second)]
    )
    history = AsyncMock()
    monkeypatch.setattr(client, "read_account_history_tip", history)

    order = await client.find_order_by_client_id("submit-wanted", "EUR-PLN")

    assert order is not None
    assert order.id == "wanted"
    assert len(stub.get_calls) == 2
    history.assert_not_awaited()


@pytest.mark.asyncio
async def test_get_orders_accepts_empty_tail_after_active_orders_disappear(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Use a complete empty tail without returning a now-inactive deferred order.

    Given: The oldest order is on a full page and leaves the active set before
        it can be re-read,
    When: The next page is empty,
    Then: The scan returns only the confirmed prefix.
    """
    page = [
        _active_order_row("confirmed", "2026-07-30T11:02:00Z"),
        _active_order_row("disappeared", "2026-07-30T11:01:00Z"),
    ]
    client, stub = _stub_active_orders(
        monkeypatch,
        [StubResponse({"success": True, "result": rows}) for rows in (page, [])],
        page_size=2,
    )

    orders = await client.get_orders(limit=0)

    assert [order.id for order in orders] == ["confirmed"]
    assert len(stub.get_calls) == 2


@pytest.mark.parametrize(
    ("timestamps", "error", "reason"),
    [
        (("2026-07-30T11:02:00Z",) * 2, RuntimeError, "filled a page with one submitTs"),
        ((None, "2026-07-30T11:01:00Z"), ValueError, "missing submitTs"),
        (("invalid", "2026-07-30T11:01:00Z"), ValueError, "invalid submitTs"),
        (("2026-07-30T11:02:00", "2026-07-30T11:01:00Z"), ValueError, "has no timezone"),
        (("2026-07-30T11:01:00Z", "2026-07-30T11:02:00Z"), ValueError, "not sorted"),
    ],
)
@pytest.mark.asyncio
async def test_get_orders_refuses_unusable_full_page_cursor(
    monkeypatch: pytest.MonkeyPatch,
    timestamps: tuple[str | None, str | None],
    error: type[Exception],
    reason: str,
) -> None:
    """Reject a full page whose order cannot establish a safe next cursor.

    Given: A full page without a proven descending boundary,
    When: The active-order list is requested,
    Then: The read fails without reporting a partial list.
    """
    page = [_active_order_row(str(i), timestamp) for i, timestamp in enumerate(timestamps)]
    client, stub = _stub_active_orders(
        monkeypatch, [StubResponse({"success": True, "result": page})], page_size=2
    )

    with pytest.raises(error, match=reason):
        await client.get_orders()

    assert len(stub.get_calls) == 1


@pytest.mark.parametrize(
    ("later_reply", "error", "reason"),
    [
        (
            httpx.ConnectTimeout("later request failed"),
            httpx.ConnectTimeout,
            "later request failed",
        ),
        (
            [_active_order_row("newer", "2026-07-30T11:04:00Z")],
            ValueError,
            "did not advance beyond the exclusive cursor",
        ),
        (
            [_active_order_row("first", "2026-07-30T11:00:00Z")],
            ValueError,
            "duplicate orderId",
        ),
        (
            [_active_order_row("deferred", "2026-07-30T11:00:00Z")],
            ValueError,
            "changed identity across pages",
        ),
        (
            [_active_order_row("deferred", "2026-07-30T11:01:00Z", pair="EURPLN")],
            ValueError,
            "changed identity across pages",
        ),
    ],
)
@pytest.mark.asyncio
async def test_get_orders_does_not_return_partial_results_after_later_failure(
    monkeypatch: pytest.MonkeyPatch,
    later_reply: list[JsonObject] | Exception,
    error: type[Exception],
    reason: str,
) -> None:
    """Keep later transport or cursor inconsistency visible to the caller.

    Given: One confirmed prefix and a contradictory or unavailable next page,
    When: The active-order list is requested without a limit,
    Then: The partial prefix is not returned as the active set.
    """
    first = [
        _active_order_row("first", "2026-07-30T11:03:00Z"),
        _active_order_row("deferred", "2026-07-30T11:01:00Z"),
    ]
    second = (
        later_reply
        if isinstance(later_reply, Exception)
        else StubResponse({"success": True, "result": later_reply})
    )
    client, stub = _stub_active_orders(
        monkeypatch, [StubResponse({"success": True, "result": first}), second], page_size=2
    )

    with pytest.raises(error, match=reason):
        await client.get_orders()

    assert len(stub.get_calls) == 2


@pytest.mark.asyncio
async def test_get_orders_refuses_to_exceed_page_budget(monkeypatch: pytest.MonkeyPatch) -> None:
    """Bound the number of active-order requests.

    Given: The only permitted page is full and has a usable boundary,
    When: The complete list is requested,
    Then: The walk refuses to return only the confirmed prefix.
    """
    page = [
        _active_order_row("first", "2026-07-30T11:02:00Z"),
        _active_order_row("second", "2026-07-30T11:01:00Z"),
    ]
    client, stub = _stub_active_orders(
        monkeypatch, [StubResponse({"success": True, "result": page})], page_size=2
    )
    monkeypatch.setattr(walutomat_mod, "_ACTIVE_ORDER_MAX_PAGES", 1)

    with pytest.raises(RuntimeError, match="exceeded its page limit"):
        await client.get_orders(limit=0)

    assert len(stub.get_calls) == 1


@pytest.mark.parametrize(
    ("payload", "error", "reason"),
    [
        ([], RuntimeError, "did not report success"),
        ({"success": True, "result": {}}, ValueError, "not a list of orders"),
        ({"success": True, "result": [None]}, ValueError, "not a list of orders"),
        ({"success": True, "result": [{"orderId": ""}]}, ValueError, "no usable orderId"),
        (
            {"success": True, "result": [{"orderId": "same"}, {"orderId": "same"}]},
            ValueError,
            "duplicate orderId",
        ),
        ({"success": True, "result": [{}, {}, {}, {}]}, ValueError, "exceeded the requested size"),
    ],
)
@pytest.mark.asyncio
async def test_get_orders_rejects_malformed_pages(
    monkeypatch: pytest.MonkeyPatch, payload: object, error: type[Exception], reason: str
) -> None:
    """Refuse malformed active-order data before exposing it as a valid list.

    Given: A response with an invalid envelope, page, or order identity,
    When: Active orders are requested,
    Then: The response is rejected.
    """
    client, _ = _stub_active_orders(monkeypatch, [StubResponse(payload)])

    with pytest.raises(error, match=reason):
        await client.get_orders()


@pytest.mark.asyncio
async def test_get_balance_filters(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify get_balance filters by currency.

    Given: A connected client with multiple currencies,
    When: get_balance() is called with currency filter,
    Then: Only matching currency is returned.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse(
        {
            "success": True,
            "result": [
                {
                    "currency": "EUR",
                    "balanceAvailable": "1",
                    "balanceReserved": "0",
                    "balanceTotal": "1",
                },
                {
                    "currency": "USD",
                    "balanceAvailable": "2",
                    "balanceReserved": "0.5",
                    "balanceTotal": "2.5",
                },
            ],
        }
    )
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    balances = await client.get_balance(currency="USD")
    assert list(balances) == ["USD"]


def test_read_native_balances_capabilities() -> None:
    """Verify Walutomat declares its native account-reading capabilities.

    Given: The WalutomatExchangeClient class,
    When: Its capability attributes are inspected,
    Then: Balances are SUPPORTED while both independent position declarations
        are NOT_APPLICABLE for FX spot. This catches a separation mutation that
        starts probing Walutomat for a nonexistent position book.
    """
    assert WalutomatExchangeClient.balance_capability is CapabilityStatus.SUPPORTED
    assert (
        WalutomatExchangeClient.position_observation_capability is CapabilityStatus.NOT_APPLICABLE
    )
    assert WalutomatExchangeClient.position_capability is CapabilityStatus.NOT_APPLICABLE


@pytest.mark.asyncio
async def test_read_native_balances_reads_multi_currency() -> None:
    """Verify read_native_balances faithfully reads every currency row.

    Given: A connected, authenticated client returning two currencies,
    When: read_native_balances() is called,
    Then: Each row maps to a NativeBalanceEntry with the exact venue
        available/reserved/total amounts and no fabricated values.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse(
        {
            "success": True,
            "result": [
                {
                    "currency": "EUR",
                    "balanceAvailable": "60",
                    "balanceReserved": "40",
                    "balanceTotal": "100",
                },
                {
                    "currency": "USD",
                    "balanceAvailable": "2",
                    "balanceReserved": "0.5",
                    "balanceTotal": "2.5",
                },
            ],
        }
    )
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    entries = await client.read_native_balances()
    assert [entry.currency for entry in entries] == ["EUR", "USD"]
    assert isinstance(entries[0], NativeBalanceEntry)
    assert entries[0].total == 100.0
    assert entries[0].free == 60.0
    assert entries[0].used == 40.0
    assert entries[1].total == 2.5
    assert entries[1].free == 2.0
    assert entries[1].used == 0.5
    assert entries[0].total_decimal == "100"
    assert entries[0].free_decimal == "60"
    assert entries[0].used_decimal == "40"
    assert entries[1].total_decimal == "2.5"
    assert entries[1].numeric_provenance == "venue_raw"


@pytest.mark.asyncio
async def test_read_native_balances_empty_returns_empty_list() -> None:
    """Verify read_native_balances returns an empty list for no balances.

    Given: A connected, authenticated client with an empty result list,
    When: read_native_balances() is called,
    Then: An empty list is returned rather than raising.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse({"success": True, "result": []})
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    entries = await client.read_native_balances()
    assert entries == []


@pytest.mark.asyncio
async def test_read_native_balances_non_success_envelope_raises() -> None:
    """Verify read_native_balances raises on a non-success envelope.

    Given: A connected, authenticated client whose response reports failure,
    When: read_native_balances() is called,
    Then: A RuntimeError is raised instead of returning partial data.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse({"success": False, "result": []})
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    with pytest.raises(RuntimeError):
        await client.read_native_balances()


@pytest.mark.asyncio
async def test_read_native_balances_non_finite_amount_raises() -> None:
    """Verify read_native_balances rejects a non-finite amount.

    Given: A connected, authenticated client whose row has an infinite total,
    When: read_native_balances() is called,
    Then: A ValueError is raised rather than coercing to a finite value.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse(
        {
            "success": True,
            "result": [
                {
                    "currency": "EUR",
                    "balanceAvailable": "1",
                    "balanceReserved": "0",
                    "balanceTotal": float("inf"),
                }
            ],
        }
    )
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    with pytest.raises(ValueError):
        await client.read_native_balances()


@pytest.mark.asyncio
async def test_read_native_balances_missing_amount_raises() -> None:
    """Verify read_native_balances rejects a row missing an amount.

    Given: A connected, authenticated client whose row omits balanceReserved,
    When: read_native_balances() is called,
    Then: A ValueError is raised rather than defaulting the amount to zero.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse(
        {
            "success": True,
            "result": [
                {
                    "currency": "EUR",
                    "balanceAvailable": "1",
                    "balanceTotal": "1",
                }
            ],
        }
    )
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    with pytest.raises(ValueError):
        await client.read_native_balances()


@pytest.mark.asyncio
async def test_read_native_balances_missing_currency_raises() -> None:
    """Verify read_native_balances rejects a row missing its currency.

    Given: A connected, authenticated client whose row omits currency,
    When: read_native_balances() is called,
    Then: A ValueError is raised rather than emitting an unlabeled balance.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse(
        {
            "success": True,
            "result": [
                {
                    "balanceAvailable": "1",
                    "balanceReserved": "0",
                    "balanceTotal": "1",
                }
            ],
        }
    )
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    with pytest.raises(ValueError):
        await client.read_native_balances()


@pytest.mark.asyncio
async def test_read_native_balances_requires_credentials() -> None:
    """Verify read_native_balances requires API credentials.

    Given: A connected client with no API key configured,
    When: read_native_balances() is called,
    Then: A RuntimeError is raised before any request is issued.
    """
    client = WalutomatExchangeClient()
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient())
    with pytest.raises(RuntimeError):
        await client.read_native_balances()


@pytest.mark.asyncio
async def test_read_native_balances_truthy_non_true_success_raises() -> None:
    """Verify a truthy-but-non-True success envelope still raises.

    Given: A connected, authenticated client whose success flag is the
        truthy string "false",
    When: read_native_balances() is called,
    Then: A RuntimeError is raised because the check is strict ``is not True``.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse({"success": "false", "result": []})
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    with pytest.raises(RuntimeError):
        await client.read_native_balances()


@pytest.mark.asyncio
async def test_read_native_balances_missing_success_raises() -> None:
    """Verify a missing success key raises.

    Given: A connected, authenticated client whose envelope omits success,
    When: read_native_balances() is called,
    Then: A RuntimeError is raised because absent success is not True.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse({"result": []})
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    with pytest.raises(RuntimeError):
        await client.read_native_balances()


@pytest.mark.asyncio
async def test_read_native_balances_result_not_a_list_raises() -> None:
    """Verify a non-list result raises.

    Given: A connected, authenticated client whose result is a dict,
    When: read_native_balances() is called,
    Then: A ValueError is raised because result must be a list.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse({"success": True, "result": {"currency": "EUR"}})
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    with pytest.raises(ValueError):
        await client.read_native_balances()


@pytest.mark.asyncio
async def test_read_native_balances_missing_result_raises() -> None:
    """Verify a missing result key raises.

    Given: A connected, authenticated client whose envelope omits result,
    When: read_native_balances() is called,
    Then: A ValueError is raised because absent result is not a list.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse({"success": True})
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    with pytest.raises(ValueError):
        await client.read_native_balances()


@pytest.mark.asyncio
async def test_read_native_balances_non_dict_row_raises() -> None:
    """Verify a non-dict row raises.

    Given: A connected, authenticated client whose result list holds a string,
    When: read_native_balances() is called,
    Then: A ValueError is raised because each row must be a dict.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse({"success": True, "result": ["not-a-dict"]})
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    with pytest.raises(ValueError):
        await client.read_native_balances()


@pytest.mark.asyncio
async def test_read_native_balances_null_currency_raises() -> None:
    """Verify a null currency raises.

    Given: A connected, authenticated client whose row currency is None,
    When: read_native_balances() is called,
    Then: A ValueError is raised because currency must be a non-empty string.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse(
        {
            "success": True,
            "result": [
                {
                    "currency": None,
                    "balanceAvailable": "1",
                    "balanceReserved": "0",
                    "balanceTotal": "1",
                }
            ],
        }
    )
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    with pytest.raises(ValueError):
        await client.read_native_balances()


@pytest.mark.asyncio
async def test_read_native_balances_empty_currency_raises() -> None:
    """Verify an empty-string currency raises.

    Given: A connected, authenticated client whose row currency is "",
    When: read_native_balances() is called,
    Then: A ValueError is raised because currency must be a non-empty string.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse(
        {
            "success": True,
            "result": [
                {
                    "currency": "",
                    "balanceAvailable": "1",
                    "balanceReserved": "0",
                    "balanceTotal": "1",
                }
            ],
        }
    )
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    with pytest.raises(ValueError):
        await client.read_native_balances()


@pytest.mark.asyncio
async def test_read_native_balances_non_string_currency_raises() -> None:
    """Verify a non-string currency raises.

    Given: A connected, authenticated client whose row currency is an int,
    When: read_native_balances() is called,
    Then: A ValueError is raised because currency must be a string.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse(
        {
            "success": True,
            "result": [
                {
                    "currency": 123,
                    "balanceAvailable": "1",
                    "balanceReserved": "0",
                    "balanceTotal": "1",
                }
            ],
        }
    )
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    with pytest.raises(ValueError):
        await client.read_native_balances()


@pytest.mark.asyncio
async def test_get_ohlcv_returns_empty_list() -> None:
    """Verify get_ohlcv returns empty list.

    Given: A Walutomat client (OHLCV not supported),
    When: get_ohlcv() is called,
    Then: Empty list is returned.
    """
    client = WalutomatExchangeClient()
    result = await client.get_ohlcv("EUR-PLN")
    assert result == []


@pytest.mark.asyncio
async def test_subscribe_instruments_requires_running() -> None:
    """Verify subscribe_instruments requires running state.

    Given: A non-running client,
    When: subscribe_instruments() is iterated,
    Then: RuntimeError is raised.
    """
    client = WalutomatExchangeClient()
    generator = client.subscribe_instruments()
    with pytest.raises(RuntimeError, match="Not connected"):
        await generator.__anext__()


@pytest.mark.asyncio
async def test_subscribe_instruments_yields_metadata(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify subscribe_instruments yields symbol metadata.

    Given: A running client with market data,
    When: subscribe_instruments() is iterated,
    Then: Dictionaries with symbol and native_symbol are yielded.
    """
    client = WalutomatExchangeClient()
    client._running = True

    async def fake_fetch() -> dict[str, Any]:
        return {
            "EUR_PLN": {"bestOffers": {}},
            "USD_PLN": {"bestOffers": {}},
        }

    monkeypatch.setattr(client, "_fetch_market_data", fake_fetch)
    results: list[dict[str, Any]] = []
    async for item in client.subscribe_instruments():
        results.append(item)
    assert {entry["symbol"] for entry in results} == {"EUR_PLN", "USD_PLN"}
    assert {entry["native_symbol"] for entry in results} == {"EUR-PLN", "USD-PLN"}


@pytest.mark.asyncio
async def test_subscribe_ticks_requires_running() -> None:
    """Verify subscribe_ticks requires running state.

    Given: A non-running client,
    When: subscribe_ticks() is iterated,
    Then: RuntimeError is raised.
    """
    client = WalutomatExchangeClient()
    generator = client.subscribe_ticks(["EUR-PLN"])
    with pytest.raises(RuntimeError, match="Not connected"):
        await generator.__anext__()


@pytest.mark.asyncio
async def test_subscribe_ticks_yields_queue_data() -> None:
    """Verify subscribe_ticks yields from queue.

    Given: A running client with ticker in queue,
    When: subscribe_ticks() is iterated,
    Then: TickerUpdate from queue is yielded.
    """
    client = WalutomatExchangeClient()
    client._running = True
    client._polling_task = cast(Any, SimpleNamespace(done=lambda: False))
    ticker = TickerUpdate(
        symbol="EUR-PLN",
        bid=4.3107,
        bid_qty=0.0,
        ask=4.3157,
        ask_qty=0.0,
        last=4.3132,
        volume=0.0,
        vwap=0.0,
        low=0.0,
        high=0.0,
        change=0.0,
        change_pct=0.0,
    )
    await client._tick_queue.put(ticker)
    generator = client.subscribe_ticks(["EUR-PLN"])
    first = await generator.__anext__()
    assert first.symbol == "EUR-PLN"
    client._running = False
    with pytest.raises(StopAsyncIteration):
        await generator.__anext__()


@pytest.mark.asyncio
async def test_polling_loop_enqueues_tick_updates(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify polling loop enqueues tick updates buffered at the mid.

    Given: A running client with the production quote shape,
    When: Polling loop fetches data,
    Then: TickerUpdate is enqueued and the tick buffer — the single input to
        every candle price — holds the mid 4.3132, never forex_now 4.3166.
    """
    client = WalutomatExchangeClient(polling_interval=0.0)
    client._running = True

    async def fake_fetch() -> dict[str, WalutomatMarketPair]:
        client._running = False
        return {
            "EUR_PLN": WalutomatMarketPair.model_validate(
                {
                    "pair": "EUR_PLN",
                    "bestOffers": {"bid_now": 4.3107, "ask_now": 4.3157, "forex_now": 4.3166},
                }
            )
        }

    monkeypatch.setattr(client, "_fetch_market_data", fake_fetch)
    task = asyncio.create_task(client._polling_loop(["EUR-PLN"]))
    ticker = await asyncio.wait_for(client._tick_queue.get(), timeout=0.1)
    assert ticker.symbol == "EUR-PLN"
    assert math.isclose(ticker.bid, 4.3107, rel_tol=1e-9)
    assert math.isclose(ticker.last, 4.3132, rel_tol=1e-9)
    assert math.isclose(client._tick_buffers["EUR-PLN"][0][1], 4.3132, rel_tol=1e-9)
    assert not math.isclose(client._tick_buffers["EUR-PLN"][0][1], 4.3166, rel_tol=1e-9)
    await asyncio.wait_for(task, timeout=0.1)


@pytest.mark.asyncio
async def test_candle_builder_loop_emits_candles(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify candle builder emits EVERY closed minute held in the buffer.

    Given: A running client whose buffer holds ticks from two closed minutes,
    When: The builder wakes after both of those minutes have closed,
    Then: Both minutes produce a CandleUpdate and the buffer is left empty.
        The predecessor published only the last minute and truncated the
        earlier one away unpublished, which is the measured defect.
    """
    client = WalutomatExchangeClient()
    client._running = True
    client._tick_buffers["EUR-PLN"] = [(10.0, 4.10), (20.0, 4.30), (75.0, 4.50)]
    real_sleep = asyncio.sleep
    sleeps = 0

    async def fake_sleep(_delay: float) -> None:
        nonlocal sleeps
        sleeps += 1
        if sleeps >= 2:
            client._running = False
        await real_sleep(0)

    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.time.time",
        lambda: 120.0,
    )
    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.asyncio.sleep",
        fake_sleep,
    )
    captured: list[CandleUpdate] = []

    class _StubQueue:
        async def put(self, item: CandleUpdate) -> None:
            captured.append(item)

    client._candle_queue = cast(asyncio.Queue[CandleUpdate], _StubQueue())
    await client._candle_builder_loop()
    assert len(captured) == 2, f"expected both closed minutes, got {len(captured)}"
    first, second = captured
    assert first.symbol == "EUR-PLN"
    assert first.interval_begin == datetime.fromtimestamp(0, UTC)
    assert math.isclose(first.open, 4.10, rel_tol=1e-9)
    assert math.isclose(first.close, 4.30, rel_tol=1e-9)
    assert first.trades == 0
    assert second.interval_begin == datetime.fromtimestamp(60, UTC)
    assert math.isclose(second.open, 4.50, rel_tol=1e-9)
    assert math.isclose(second.close, 4.50, rel_tol=1e-9)
    assert client._tick_buffers["EUR-PLN"] == []


@pytest.mark.asyncio
async def test_candle_builder_loop_handles_empty_minute(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify candle builder leaves a still-open minute alone.

    Given: A running client whose only ticks belong to the currently open
        minute,
    When: The builder wakes before that minute has closed,
    Then: Buffer remains unchanged and no candle emitted.
    """
    client = WalutomatExchangeClient()
    client._running = True
    client._tick_buffers["EUR-PLN"] = [(120.0, 4.00)]
    real_sleep = asyncio.sleep
    sleeps = 0

    async def fake_sleep(_delay: float) -> None:
        nonlocal sleeps
        sleeps += 1
        if sleeps >= 2:
            client._running = False
        await real_sleep(0)

    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.time.time",
        lambda: 150.0,
    )
    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.asyncio.sleep",
        fake_sleep,
    )
    await client._candle_builder_loop()
    assert client._candle_queue.empty()
    assert client._tick_buffers["EUR-PLN"] == [(120.0, 4.00)]


@pytest.mark.asyncio
async def test_candle_builder_loop_exits_when_not_running() -> None:
    """Verify candle builder exits when not running.

    Given: A client with running=False,
    When: _candle_builder_loop() is called,
    Then: Loop exits immediately.
    """
    client = WalutomatExchangeClient()
    client._running = False
    await client._candle_builder_loop()


@pytest.mark.asyncio
async def test_candle_builder_loop_recovers_a_stepped_over_minute(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify an overrunning pass still publishes the minute it stepped over.

    Given: A buffer holding one tick inside [60, 120) and one inside
        [120, 180), and a pass that only reaches its 120 boundary once wall
        time has already run on to 185,
    When: The builder processes that wake-up,
    Then: Both elapsed minutes produce a candle, in ascending order, and a
        symbol with an empty buffer produces none. This is the measured
        defect: the old loop derived a single boundary from the clock after
        waking, published [120, 180) alone, and truncated the tick at 65 away
        without ever publishing it.
    """
    client = WalutomatExchangeClient()
    client._running = True
    client._tick_buffers["EUR-PLN"] = [(65.0, 4.0), (130.0, 4.5)]
    client._tick_buffers["USD-PLN"] = []
    times = iter([100.0, 100.0, 185.0])
    real_sleep = asyncio.sleep
    sleeps = 0

    def fake_time() -> float:
        return next(times, 185.0)

    async def fake_sleep(_delay: float) -> None:
        nonlocal sleeps
        sleeps += 1
        if sleeps >= 2:
            client._running = False
        await real_sleep(0)

    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.time.time",
        fake_time,
    )
    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.asyncio.sleep",
        fake_sleep,
    )
    captured: list[CandleUpdate] = []

    class _StubQueue:
        async def put(self, item: CandleUpdate) -> None:
            captured.append(item)

    client._candle_queue = cast(asyncio.Queue[CandleUpdate], _StubQueue())
    await client._candle_builder_loop()
    assert [candle.interval_begin for candle in captured] == [
        datetime.fromtimestamp(60, UTC),
        datetime.fromtimestamp(120, UTC),
    ]
    assert {candle.symbol for candle in captured} == {"EUR-PLN"}
    assert [candle.open for candle in captured] == [pytest.approx(4.0), pytest.approx(4.5)]
    assert client._tick_buffers["EUR-PLN"] == []
    assert client._tick_buffers["USD-PLN"] == []


@pytest.mark.asyncio
async def test_candle_builder_loop_emits_a_minute_closed_before_it_started(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify a starting builder publishes a minute that closed before it began.

    Given: A buffer that already holds a tick from a CLOSED minute, which is
        exactly the state polling leaves behind when the builder task restarts,
    When: The builder starts during the following minute,
    Then: That closed minute is published. Seeding the cursor from the clock
        instead would leave it behind the cursor forever and the next
        truncation would discard it unpublished.
    """
    client = WalutomatExchangeClient()
    client._running = True
    client._tick_buffers["EUR-PLN"] = [(30.0, 4.2)]
    real_sleep = asyncio.sleep
    sleeps = 0

    async def fake_sleep(_delay: float) -> None:
        nonlocal sleeps
        sleeps += 1
        if sleeps >= 2:
            client._running = False
        await real_sleep(0)

    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.time.time",
        lambda: 95.0,
    )
    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.asyncio.sleep",
        fake_sleep,
    )
    captured: list[CandleUpdate] = []

    class _StubQueue:
        async def put(self, item: CandleUpdate) -> None:
            captured.append(item)

    client._candle_queue = cast(asyncio.Queue[CandleUpdate], _StubQueue())
    await client._candle_builder_loop()
    assert len(captured) == 1, f"expected the already-closed minute, got {len(captured)}"
    assert captured[0].interval_begin == datetime.fromtimestamp(0, UTC)
    assert math.isclose(captured[0].close, 4.2, rel_tol=1e-9)
    assert client._tick_buffers["EUR-PLN"] == []


@pytest.mark.asyncio
async def test_candle_builder_loop_reconstructs_a_long_stall_without_a_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify an hour-long builder stall is reconstructed boundary by boundary.

    Given: A buffer holding a tick from the first minute of an hour-long
        builder stall and one from its last minute, with wall time already
        past the end of the stall,
    When: The builder wakes,
    Then: Both minutes are published from a single burst - the catch-up is
        bounded by the data, never by a chosen horizon - and the burst yields
        to the event loop once instead of running all 61 boundaries
        synchronously. The recorded sleep delays are the evidence: without the
        mid-burst yield the second delay would be the next boundary's wait.
    """
    client = WalutomatExchangeClient()
    client._running = True
    client._tick_buffers["EUR-PLN"] = [(0.5, 4.0), (3605.0, 4.9)]
    real_sleep = asyncio.sleep
    delays: list[float] = []

    async def fake_sleep(delay: float) -> None:
        delays.append(delay)
        if delay > 0.0:
            client._running = False
        await real_sleep(0)

    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.time.time",
        lambda: 3700.0,
    )
    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.asyncio.sleep",
        fake_sleep,
    )
    captured: list[CandleUpdate] = []

    class _StubQueue:
        async def put(self, item: CandleUpdate) -> None:
            captured.append(item)

    client._candle_queue = cast(asyncio.Queue[CandleUpdate], _StubQueue())
    await client._candle_builder_loop()
    assert [candle.interval_begin for candle in captured] == [
        datetime.fromtimestamp(0, UTC),
        datetime.fromtimestamp(3600, UTC),
    ]
    assert delays == [0.0, 0.0, 20.0], f"expected one mid-burst yield, got {delays}"
    assert client._tick_buffers["EUR-PLN"] == []


@pytest.mark.asyncio
async def test_candle_builder_loop_logs_a_backward_clock_step_once(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify a backward wall-clock step stalls the builder and logs once.

    Given: A builder that has already published the [120, 180) minute and
        advanced its cursor to 240, after which the wall clock steps back to
        10,
    When: The builder wakes twice in that state,
    Then: Nothing further is published - re-deriving the cursor from the
        stepped-back clock would repeat an already-published interval_begin
        downstream - and exactly one WARNING explains the silence.
    """
    client = WalutomatExchangeClient()
    client._running = True
    client._tick_buffers["EUR-PLN"] = [(125.0, 4.0)]
    times = iter([190.0, 190.0, 190.0])
    real_sleep = asyncio.sleep
    sleeps = 0

    def fake_time() -> float:
        return next(times, 10.0)

    async def fake_sleep(_delay: float) -> None:
        nonlocal sleeps
        sleeps += 1
        if sleeps >= 4:
            client._running = False
        await real_sleep(0)

    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.time.time",
        fake_time,
    )
    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.asyncio.sleep",
        fake_sleep,
    )
    captured: list[CandleUpdate] = []

    class _StubQueue:
        async def put(self, item: CandleUpdate) -> None:
            captured.append(item)

    client._candle_queue = cast(asyncio.Queue[CandleUpdate], _StubQueue())
    sink_id = logger.add(caplog.handler, format="{message}", level="DEBUG")
    try:
        with caplog.at_level("DEBUG"):
            await client._candle_builder_loop()
    finally:
        logger.remove(sink_id)
    stepped_back = [r for r in caplog.records if "stepped back" in r.message]
    assert len(stepped_back) == 1, f"expected one warning, got {[r.message for r in stepped_back]}"
    assert stepped_back[0].levelname == "WARNING"
    assert [candle.interval_begin for candle in captured] == [datetime.fromtimestamp(120, UTC)]
    assert client._tick_buffers["EUR-PLN"] == []


@pytest.mark.asyncio
async def test_candle_builder_loop_keeps_publishing_past_a_future_dated_tick(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify a tick stamped ahead of the wall clock cannot stall the feed.

    Given: A buffer poisoned with a tick stamped far in the future, then three
        minutes of honest polling,
    When: The builder runs across those minutes,
    Then: Every minute is published. Without the clamp on the buffer-derived
        cursor the builder parks in the future, never processes a boundary, so
        nothing ever truncates the offending tick and the whole venue's candle
        feed goes dark - worse than the defect this loop replaced, and behind a
        liveness watchdog that keys on the unaffected tick channel.
    """
    client = WalutomatExchangeClient()
    client._running = True
    client._tick_buffers["EUR-PLN"] = [(9000.0, 4.0)]
    clock = {"now": 1000.0}
    real_sleep = asyncio.sleep
    wakes = 0

    def fake_time() -> float:
        return clock["now"]

    async def fake_sleep(_delay: float) -> None:
        nonlocal wakes
        wakes += 1
        if wakes > 3:
            client._running = False
        else:
            clock["now"] = 1021.0 + 60.0 * (wakes - 1)
            client._tick_buffers["EUR-PLN"].append((clock["now"] - 30.0, 4.5))
        await real_sleep(0)

    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.time.time",
        fake_time,
    )
    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.asyncio.sleep",
        fake_sleep,
    )
    captured: list[CandleUpdate] = []

    class _StubQueue:
        async def put(self, item: CandleUpdate) -> None:
            captured.append(item)

    client._candle_queue = cast(asyncio.Queue[CandleUpdate], _StubQueue())
    await client._candle_builder_loop()
    assert [candle.interval_begin for candle in captured] == [
        datetime.fromtimestamp(960, UTC),
        datetime.fromtimestamp(1020, UTC),
        datetime.fromtimestamp(1080, UTC),
    ]
    assert (9000.0, 4.0) in client._tick_buffers["EUR-PLN"]


@pytest.mark.asyncio
async def test_candle_builder_restart_never_republishes_a_published_boundary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify a restarted builder cannot restate a minute the client already sent.

    Given: A builder that published the [120, 180) minute, after which the wall
        clock steps back inside that minute and the poller appends a tick below
        the published boundary - the truncation invariant is broken exactly
        here,
    When: The builder task ends and a new builder starts on the SAME client,
        which is what subscribe_candles does whenever the previous task is
        done, and wall time then runs forward again,
    Then: The earlier interval_begin is NOT republished. The published-boundary
        floor is what delivers that; seeding from the buffers alone would land
        straight back on the sent minute and restate it downstream.
    """
    client = WalutomatExchangeClient()
    client._running = True
    client._tick_buffers["EUR-PLN"] = [(125.0, 4.0)]
    clock = {"now": 190.0}
    real_sleep = asyncio.sleep
    wakes = 0

    def fake_time() -> float:
        return clock["now"]

    async def fake_sleep_first(_delay: float) -> None:
        nonlocal wakes
        wakes += 1
        if wakes >= 2:
            client._running = False
        await real_sleep(0)

    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.time.time",
        fake_time,
    )
    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.asyncio.sleep",
        fake_sleep_first,
    )
    captured: list[CandleUpdate] = []

    class _StubQueue:
        async def put(self, item: CandleUpdate) -> None:
            captured.append(item)

    client._candle_queue = cast(asyncio.Queue[CandleUpdate], _StubQueue())
    await client._candle_builder_loop()
    assert [candle.interval_begin for candle in captured] == [datetime.fromtimestamp(120, UTC)]
    assert client._last_published_boundary == 180
    clock["now"] = 150.0
    client._tick_buffers["EUR-PLN"].append((150.0, 4.9))
    wakes = 0

    async def fake_sleep_second(_delay: float) -> None:
        nonlocal wakes
        wakes += 1
        clock["now"] = 190.0
        if wakes >= 2:
            client._running = False
        await real_sleep(0)

    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.asyncio.sleep",
        fake_sleep_second,
    )
    client._running = True
    await client._candle_builder_loop()
    assert [candle.interval_begin for candle in captured] == [datetime.fromtimestamp(120, UTC)]
    assert client._last_published_boundary == 180
    assert client._tick_buffers["EUR-PLN"] == [(150.0, 4.9)]


def test_fast_forward_clamps_a_future_dated_tick_but_never_rewinds() -> None:
    """Verify the boundary fast-forward is clamped above and floored below.

    Given: A buffer holding only a tick stamped far ahead of the wall clock,
    When: The fast-forward is asked to place the cursor,
    Then: The buffered stamp can push the cursor no further than the currently
        open minute, and a cursor already beyond that minute - the state a
        backward clock step leaves behind - is never pulled back, since
        rewinding it would republish minutes that were already emitted.
    """
    client = WalutomatExchangeClient()
    client._tick_buffers["EUR-PLN"] = [(9000.0, 4.0)]
    assert client._fast_forward_candle_boundary(960, 1200) == 1260
    assert client._fast_forward_candle_boundary(1320, 1200) == 1320
    client._tick_buffers["EUR-PLN"] = []
    assert client._fast_forward_candle_boundary(960, 1200) == 1260
    assert client._fast_forward_candle_boundary(1320, 1200) == 1320


@pytest.mark.asyncio
async def test_candle_builder_loop_uses_the_true_oldest_buffered_tick(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify the oldest-tick scan does not trust buffer append order.

    Given: A buffer whose first entry is NOT its oldest entry, which is what a
        backward wall-clock step leaves behind - append order equals timestamp
        order only while the clock runs forward, and this module exists partly
        because it does not,
    When: The builder catches up,
    Then: The [900, 960) minute is published from the two out-of-order ticks
        instead of being skipped by the fast-forward and truncated away.
    """
    client = WalutomatExchangeClient()
    client._running = True
    client._tick_buffers["EUR-PLN"] = [(1005.0, 4.1), (946.0, 9.0), (952.0, 9.1)]
    assert client._oldest_buffered_tick() == pytest.approx(946.0)
    assert client._fast_forward_candle_boundary(960, 1200) == 960
    real_sleep = asyncio.sleep
    sleeps = 0

    async def fake_sleep(_delay: float) -> None:
        nonlocal sleeps
        sleeps += 1
        if sleeps >= 2:
            client._running = False
        await real_sleep(0)

    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.time.time",
        lambda: 1200.0,
    )
    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.asyncio.sleep",
        fake_sleep,
    )
    captured: list[CandleUpdate] = []

    class _StubQueue:
        async def put(self, item: CandleUpdate) -> None:
            captured.append(item)

    client._candle_queue = cast(asyncio.Queue[CandleUpdate], _StubQueue())
    await client._candle_builder_loop()
    assert [candle.interval_begin for candle in captured] == [
        datetime.fromtimestamp(900, UTC),
        datetime.fromtimestamp(960, UTC),
    ]
    assert math.isclose(captured[0].open, 9.0, rel_tol=1e-9)
    assert math.isclose(captured[0].close, 9.1, rel_tol=1e-9)
    assert client._tick_buffers["EUR-PLN"] == []


@pytest.mark.asyncio
async def test_subscribe_ticks_wildcard_starts_polling_queue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify wildcard subscription starts polling.

    Given: A running client with supported pairs,
    When: subscribe_ticks(['*']) is called,
    Then: Polling loop starts for all pairs.
    """
    client = WalutomatExchangeClient()
    client._running = True
    monkeypatch.setattr(client, "get_supported_pairs", lambda: ["EUR-PLN"])
    polling_started = asyncio.Event()

    async def fake_polling(symbols: list[str]) -> None:
        assert symbols == ["EUR-PLN"]
        polling_started.set()
        while client._running:
            await asyncio.sleep(0)

    monkeypatch.setattr(client, "_polling_loop", fake_polling)
    ticker = TickerUpdate(
        symbol="EUR-PLN",
        bid=4.3107,
        bid_qty=0.0,
        ask=4.3157,
        ask_qty=0.0,
        last=4.3132,
        volume=0.0,
        vwap=0.0,
        low=0.0,
        high=0.0,
        change=0.0,
        change_pct=0.0,
    )
    generator = client.subscribe_ticks(["*"])

    async def _consume_next() -> TickerUpdate:
        return await generator.__anext__()

    next_tick: asyncio.Task[TickerUpdate] = asyncio.create_task(_consume_next())
    await asyncio.wait_for(polling_started.wait(), timeout=0.2)
    await client._tick_queue.put(ticker)
    first = await asyncio.wait_for(next_tick, timeout=0.1)
    assert first.symbol == "EUR-PLN"
    client._running = False
    await asyncio.sleep(0)
    with pytest.raises(StopAsyncIteration):
        await generator.__anext__()
    if client._polling_task is not None:
        await asyncio.wait_for(client._polling_task, timeout=0.1)


@pytest.mark.asyncio
async def test_subscribe_candles_not_connected() -> None:
    """Verify subscribe_candles requires connection.

    Given: An unconnected client,
    When: subscribe_candles() is iterated,
    Then: RuntimeError is raised.
    """
    client = WalutomatExchangeClient()
    generator = client.subscribe_candles(["EUR-PLN"])
    with pytest.raises(RuntimeError, match="Not connected"):
        await generator.__anext__()


@pytest.mark.asyncio
async def test_subscribe_candles_unsupported_timeframe(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify subscribe_candles rejects unsupported timeframes.

    Given: A connected client,
    When: subscribe_candles() is called with 5m timeframe,
    Then: NotImplementedError is raised.
    """
    response_payload = [
        {
            "pair": "EUR_PLN",
            "bestOffers": {"bid_now": 4.3107, "ask_now": 4.3157, "forex_now": 4.3166},
        }
    ]
    stub_client = StubAsyncClient(get_responses=[StubResponse(response_payload)])

    def client_factory(*_args: Any, **_kwargs: Any) -> StubAsyncClient:
        return stub_client

    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.httpx.AsyncClient",
        client_factory,
    )
    client = WalutomatExchangeClient()
    await client.connect()
    try:
        generator = client.subscribe_candles(["EUR-PLN"], timeframe="5m")
        with pytest.raises(NotImplementedError, match="only supports 1m"):
            await generator.__anext__()
    finally:
        await client.disconnect()


@pytest.mark.asyncio
async def test_subscribe_trades_not_supported() -> None:
    """Verify subscribe_trades is not supported.

    Given: A Walutomat client,
    When: subscribe_trades() is iterated,
    Then: NotImplementedError is raised.
    """
    client = WalutomatExchangeClient()
    with pytest.raises(NotImplementedError):
        async for _item in client.subscribe_trades(["EUR-PLN"]):
            """Consumed by iteration to trigger exception."""


def _make_order_snapshot(
    order_id: str = "ord-1",
    client_order_id: str | None = "sub-1",
    symbol: str = "EUR-PLN",
    side: OrderSideEnum = OrderSideEnum.BUY,
    order_type: ExchangeOrderTypeEnum = ExchangeOrderTypeEnum.LIMIT,
    amount: float = 100.0,
    price: float = 4.50,
    status: ExchangeOrderStatusEnum = ExchangeOrderStatusEnum.OPEN,
    filled: float = 0.0,
) -> ExchangeOrderSnapshot:
    """Build an ExchangeOrderSnapshot for execution polling tests."""
    return ExchangeOrderSnapshot(
        id=order_id,
        client_order_id=client_order_id,
        symbol=symbol,
        side=side,
        type=order_type,
        amount=amount,
        price=price,
        status=status,
        filled=filled,
        remaining=amount - filled,
        timestamp=1700000000.0,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("symbol,order_id", [("EUR-PLN", "ord-hit"), (None, "ord-usd")])
async def test_find_order_by_client_id_returns_confirmed_match_before_later_page_failure(
    monkeypatch: pytest.MonkeyPatch, symbol: str | None, order_id: str
) -> None:
    """A confirmed prefix can prove a match before the next page is available.

    Given: The first page confirms two orders with the requested submitId
        on different pairs, and the next page would time out,
    When: The client scans for the submitId with or without a symbol,
    Then: It returns the first applicable match and skips the next request.
    """
    other_pair = _active_order_row("ord-usd", "2026-07-30T11:03:00Z")
    other_pair["submitId"] = "submit-ord-hit"
    page = [
        other_pair,
        _active_order_row("ord-hit", "2026-07-30T11:02:00Z", pair="EURPLN"),
        _active_order_row("tail", "2026-07-30T11:01:00Z"),
    ]
    client, stub = _stub_active_orders(
        monkeypatch, [StubResponse({"success": True, "result": page}), httpx.ConnectTimeout("down")]
    )
    history = AsyncMock()
    monkeypatch.setattr(client, "read_account_history_tip", history)

    found = await client.find_order_by_client_id("submit-ord-hit", symbol)

    assert found is not None
    assert found.id == order_id
    assert len(stub.get_calls) == 1
    history.assert_not_awaited()


@pytest.mark.asyncio
async def test_find_order_by_client_id_rejects_malformed_row_before_match(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An invalid order snapshot before the match keeps the lookup unresolved.

    Given: The first row lacks a required field and precedes a matching row,
    When: The client scans for the matching submitId,
    Then: The malformed row aborts the lookup before the match is returned.
    """
    malformed = _active_order_row("broken", "2026-07-30T11:03:00Z")
    del malformed["buySell"]
    page = [malformed, _active_order_row("wanted", "2026-07-30T11:02:00Z", pair="EURPLN")]
    client, _ = _stub_active_orders(monkeypatch, [StubResponse({"success": True, "result": page})])
    history = AsyncMock()
    monkeypatch.setattr(client, "read_account_history_tip", history)

    with pytest.raises(KeyError, match="buySell"):
        await client.find_order_by_client_id("submit-wanted", "EUR-PLN")

    history.assert_not_awaited()


@pytest.mark.asyncio
async def test_find_order_by_client_id_miss_is_not_authoritative(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Active Walutomat submitId miss keeps UNKNOWN rather than returning None.

    Given: The active-order scan succeeds but contains no matching
        submitId,
    When: find_order_by_client_id is called,
    Then: NotImplementedError is raised because active-order absence
        cannot prove the order was not fast-filled or otherwise
        terminal.
    """
    page = [_active_order_row("other", "2026-07-30T11:03:00Z", pair="EURPLN")]
    client, _ = _stub_active_orders(monkeypatch, [StubResponse({"success": True, "result": page})])
    client.read_account_history_tip = AsyncMock(return_value=None)

    with pytest.raises(NotImplementedError, match="cannot authoritatively verify absence"):
        await client.find_order_by_client_id("cid-missing", "EUR-PLN")


@pytest.fixture
def client_without_active_orders(monkeypatch: pytest.MonkeyPatch) -> WalutomatExchangeClient:
    """Use a connected client whose entire active-order list is empty."""
    client, _ = _stub_active_orders(monkeypatch, [StubResponse({"success": True, "result": []})])
    return client


@pytest.mark.asyncio
async def test_find_order_by_client_id_resolves_positive_history_fill(
    client_without_active_orders: WalutomatExchangeClient,
) -> None:
    """History proves an order exists and has traded, but not completeness.

    Given: No active order and two opposite-signed MARKET_FX history legs
        carrying the requested submit id,
    When: The adapter verifies the ambiguous submit by client id,
    Then: It returns an OPEN snapshot carrying the observed fill-so-far.
    """
    client = client_without_active_orders
    client.read_account_history_tip = AsyncMock(
        return_value=VenueAccountHistoryTip(
            item_id=11,
            reached_genesis=True,
            items=(
                VenueAccountHistoryItem(
                    item_id=11,
                    operation_type="MARKET_FX",
                    operation_amount=Decimal("10"),
                    balance_after=Decimal("100"),
                    currency="EUR",
                    transaction_id="tx-1",
                    ordered_by="API/key",
                    order_id="ord-filled",
                    submit_id="cid-filled",
                ),
                VenueAccountHistoryItem(
                    item_id=10,
                    operation_type="MARKET_FX",
                    operation_amount=Decimal("-43"),
                    balance_after=Decimal("1000"),
                    currency="PLN",
                    transaction_id="tx-1",
                    ordered_by="API/key",
                    order_id="ord-filled",
                    submit_id="cid-filled",
                ),
            ),
        )
    )

    found = await client.find_order_by_client_id("cid-filled", "EUR-PLN")

    assert found is not None
    assert found.id == "ord-filled"
    assert found.status is ExchangeOrderStatusEnum.OPEN
    assert found.side is OrderSideEnum.BUY
    assert found.filled == 10.0
    assert found.remaining != 0.0
    assert found.counter_filled == 43.0


@pytest.mark.asyncio
async def test_find_order_by_client_id_excludes_foreign_submit_id_legs(
    client_without_active_orders: WalutomatExchangeClient,
) -> None:
    """Every aggregated history leg must carry the requested submit id.

    Given: One leg carries the requested submit id while the opposite
        leg sharing its order id carries a foreign submit id,
    When: The adapter verifies the ambiguous submit,
    Then: It refuses to combine the unrelated legs and stays UNKNOWN.
    """
    client = client_without_active_orders
    client.read_account_history_tip = AsyncMock(
        return_value=VenueAccountHistoryTip(
            item_id=14,
            reached_genesis=True,
            items=(
                VenueAccountHistoryItem(
                    item_id=14,
                    operation_type="MARKET_FX",
                    operation_amount=Decimal("10"),
                    balance_after=Decimal("100"),
                    currency="EUR",
                    transaction_id="tx-requested",
                    ordered_by="API/key",
                    order_id="ord-shared",
                    submit_id="cid-requested",
                ),
                VenueAccountHistoryItem(
                    item_id=13,
                    operation_type="MARKET_FX",
                    operation_amount=Decimal("-43"),
                    balance_after=Decimal("1000"),
                    currency="PLN",
                    transaction_id="tx-foreign",
                    ordered_by="API/key",
                    order_id="ord-shared",
                    submit_id="cid-foreign",
                ),
            ),
        )
    )

    with pytest.raises(NotImplementedError, match="cannot authoritatively verify absence"):
        await client.find_order_by_client_id("cid-requested", "EUR-PLN")


@pytest.mark.asyncio
async def test_find_order_by_client_id_multiple_order_ids_stay_unknown(
    client_without_active_orders: WalutomatExchangeClient,
) -> None:
    """Multiple venue orders for one submit id are ambiguous and must park.

    Given: Two complete fill-leg pairs share the requested submit id
        but carry distinct venue order ids,
    When: The adapter verifies the ambiguous submit,
    Then: It refuses arbitrary selection and stays UNKNOWN.
    """
    client = client_without_active_orders
    client.read_account_history_tip = AsyncMock(
        return_value=VenueAccountHistoryTip(
            item_id=18,
            reached_genesis=True,
            items=tuple(
                VenueAccountHistoryItem(
                    item_id=item_id,
                    operation_type="MARKET_FX",
                    operation_amount=amount,
                    balance_after=Decimal("100"),
                    currency=currency,
                    transaction_id=f"tx-{order_id}",
                    ordered_by="API/key",
                    order_id=order_id,
                    submit_id="cid-duplicate",
                )
                for item_id, amount, currency, order_id in (
                    (18, Decimal("10"), "EUR", "ord-a"),
                    (17, Decimal("-43"), "PLN", "ord-a"),
                    (16, Decimal("20"), "EUR", "ord-b"),
                    (15, Decimal("-86"), "PLN", "ord-b"),
                )
            ),
        )
    )

    with pytest.raises(NotImplementedError, match="cannot authoritatively verify absence"):
        await client.find_order_by_client_id("cid-duplicate", "EUR-PLN")


@pytest.mark.asyncio
async def test_find_order_by_client_id_zero_fill_history_stays_unknown(
    client_without_active_orders: WalutomatExchangeClient,
) -> None:
    """A submit-id history row without fill legs cannot prove placement outcome.

    Given: No active order and only a zero-amount cancellation history row,
    When: The adapter verifies the ambiguous submit by client id,
    Then: It raises could-not-verify so the executor continues parking UNKNOWN.
    """
    client = client_without_active_orders
    client.read_account_history_tip = AsyncMock(
        return_value=VenueAccountHistoryTip(
            item_id=12,
            reached_genesis=True,
            items=(
                VenueAccountHistoryItem(
                    item_id=12,
                    operation_type="CANCEL",
                    operation_amount=Decimal("0"),
                    balance_after=Decimal("100"),
                    currency="EUR",
                    transaction_id=None,
                    ordered_by="API/key",
                    order_id="ord-cancelled",
                    submit_id="cid-cancelled",
                ),
            ),
        )
    )

    with pytest.raises(NotImplementedError, match="cannot authoritatively verify absence"):
        await client.find_order_by_client_id("cid-cancelled", "EUR-PLN")


@pytest.mark.asyncio
async def test_find_order_by_client_id_same_signed_legs_prove_no_fill(
    client_without_active_orders: WalutomatExchangeClient,
) -> None:
    """Same-signed MARKET_FX legs are not an exchange and cannot prove a fill.

    Given: History carries the submit id on two MARKET_FX legs of one order
        whose amounts share a sign, so no currency was given up,
    When: The adapter verifies the ambiguous submit by client id,
    Then: The candidate is rejected and could-not-verify is raised, because
        inferring a fill from legs that never crossed would convert a safe
        UNKNOWN into a fabricated terminal state.
    """
    client = client_without_active_orders
    client.read_account_history_tip = AsyncMock(
        return_value=VenueAccountHistoryTip(
            item_id=21,
            reached_genesis=True,
            items=(
                VenueAccountHistoryItem(
                    item_id=21,
                    operation_type="MARKET_FX",
                    operation_amount=Decimal("10"),
                    balance_after=Decimal("100"),
                    currency="EUR",
                    transaction_id="tx-9",
                    ordered_by="API/key",
                    order_id="ord-same-sign",
                    submit_id="cid-same-sign",
                ),
                VenueAccountHistoryItem(
                    item_id=20,
                    operation_type="MARKET_FX",
                    operation_amount=Decimal("43"),
                    balance_after=Decimal("1000"),
                    currency="PLN",
                    transaction_id="tx-9",
                    ordered_by="API/key",
                    order_id="ord-same-sign",
                    submit_id="cid-same-sign",
                ),
            ),
        )
    )

    with pytest.raises(NotImplementedError, match="cannot authoritatively verify absence"):
        await client.find_order_by_client_id("cid-same-sign", "EUR-PLN")


@pytest.mark.asyncio
async def test_find_order_by_client_id_without_symbol_never_reads_history(
    client_without_active_orders: WalutomatExchangeClient,
) -> None:
    """An unsymbolled verification cannot name the legs, so it must not guess.

    Given: The active-order scan misses and no symbol was supplied,
    When: The adapter verifies the ambiguous submit by client id,
    Then: History is never consulted and could-not-verify is raised, because
        the base and quote currencies that decide which legs constitute a
        fill are only derivable from the symbol.
    """
    client = client_without_active_orders
    history_tip = AsyncMock()
    client.read_account_history_tip = history_tip

    with pytest.raises(NotImplementedError, match="cannot authoritatively verify absence"):
        await client.find_order_by_client_id("cid-no-symbol", None)

    history_tip.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("submit_id", ["submit-missing", "submit-deferred"])
async def test_find_order_by_client_id_query_failure_propagates_without_confirmed_match(
    monkeypatch: pytest.MonkeyPatch, submit_id: str
) -> None:
    """Failed pagination leaves absent IDs and unconfirmed boundary matches unresolved.

    Given: The first page confirms no match and the next page times out,
    When: find_order_by_client_id is called,
    Then: The error propagates whether the submitId is missing or deferred.
    """
    page = [
        _active_order_row("new", "2026-07-30T11:03:00Z", pair="EURPLN"),
        _active_order_row("boundary", "2026-07-30T11:02:00Z", pair="EURPLN"),
        _active_order_row("deferred", "2026-07-30T11:01:00Z", pair="EURPLN"),
    ]
    client, stub = _stub_active_orders(
        monkeypatch, [StubResponse({"success": True, "result": page}), httpx.ConnectTimeout("down")]
    )
    history = AsyncMock()
    monkeypatch.setattr(client, "read_account_history_tip", history)

    with pytest.raises(httpx.ConnectTimeout):
        await client.find_order_by_client_id(submit_id, "EUR-PLN")

    assert len(stub.get_calls) == 2
    history.assert_not_awaited()


def _build_polling_client(
    execution_poll_interval: float = 0.0,
) -> WalutomatExchangeClient:
    """Build a WalutomatExchangeClient wired for execution polling tests."""
    client = WalutomatExchangeClient(execution_poll_interval=execution_poll_interval)
    client._http_client = cast(Any, object())
    client._api_key = "test-key"
    client._private_key = cast(Any, object())
    client._running = True
    client._execution_idle_interval = 0.0
    return client


def test_snapshot_tracked_order_copies_snapshot_fields() -> None:
    """Tracked-order helper copies the execution polling fields from a snapshot.

    Given: An exchange order snapshot with execution polling fields populated,
    When: `_snapshot_tracked_order` converts it to internal tracked-order state,
    Then: The tracked snapshot preserves the polling fields needed by diff detection.
    """
    order = _make_order_snapshot(
        order_id="ord-2",
        client_order_id="sub-2",
        symbol="USD-PLN",
        side=OrderSideEnum.SELL,
        amount=40.0,
        filled=12.5,
        price=4.12,
    )

    tracked = _snapshot_tracked_order(order)

    assert tracked.order_id == "ord-2"
    assert tracked.cl_ord_id == "sub-2"
    assert tracked.symbol == "USD-PLN"
    assert tracked.side == OrderSideEnum.SELL
    assert tracked.amount == pytest.approx(40.0)
    assert tracked.filled == pytest.approx(12.5)
    assert tracked.price == pytest.approx(4.12)


def test_active_execution_helpers_detect_fill_progress() -> None:
    """Active-execution helpers emit only for actual fill progress.

    Given: A current order snapshot and an earlier tracked snapshot,
    When: The execution helper predicates compare fill state and completion status,
    Then: They emit only for real progress and classify terminal-vs-partial updates correctly.
    """
    order = _make_order_snapshot(filled=25.0)
    previous = _TrackedOrder(
        order_id="ord-1",
        cl_ord_id="sub-1",
        symbol="EUR-PLN",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        amount=100.0,
        filled=10.0,
        price=4.50,
    )

    assert _should_emit_active_execution(order, previous) is True
    assert _should_emit_active_execution(_make_order_snapshot(filled=0.0), None) is False
    assert _active_execution_status(_make_order_snapshot(filled=100.0)) == (
        ExchangeOrderStatusEnum.FILLED
    )
    assert _active_execution_status(order) == ExchangeOrderStatusEnum.PARTIALLY_FILLED


@pytest.mark.asyncio
async def test_subscribe_executions_httpx_error_logs_warning_not_exception(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Transient httpx.HTTPError during execution poll logs WARNING, not ERROR+TB.

    Given: A polling Walutomat client whose ``get_orders`` raises
        ``httpx.ConnectTimeout`` on every call,
    When: ``subscribe_executions`` runs the poll loop for one cycle,
    Then: The transient HTTP error is logged as WARNING with
        'transient HTTP error' and 'will retry', and no ERROR record is
        emitted. Per the clean-signal-log rule, ERROR + traceback is
        reserved for non-HTTP exceptions (real bugs) so the noise floor
        stays low and the real signal stays visible.
    """
    client = _build_polling_client()
    poll_count = 0

    async def _failing_get_orders(
        symbol: str | None = None,
        status: ExchangeOrderStatusEnum | None = None,
        limit: int | None = None,
    ) -> list[ExchangeOrderSnapshot]:
        nonlocal poll_count
        poll_count += 1
        if poll_count > 1:
            client._running = False
        raise httpx.ConnectTimeout("connect timeout to walutomat")

    client.get_orders = _failing_get_orders
    sink_id = logger.add(caplog.handler, format="{message}", level="DEBUG")
    try:
        with caplog.at_level("DEBUG"):
            async for _ in client.subscribe_executions():
                pass
    finally:
        logger.remove(sink_id)
    warning_records = [r for r in caplog.records if r.levelname == "WARNING"]
    error_records = [r for r in caplog.records if r.levelname == "ERROR"]
    assert any(
        "transient HTTP error" in r.message and "will retry" in r.message for r in warning_records
    ), f"expected transient-WARNING, got {[r.message for r in warning_records]}"
    assert (
        not error_records
    ), f"httpx errors must not log ERROR+TB, got {[r.message for r in error_records]}"


@pytest.mark.asyncio
async def test_subscribe_executions_first_poll_seeds_without_yield() -> None:
    """Verify first poll populates tracking but yields nothing.

    Given: A connected client with one active order,
    When: subscribe_executions polls once and stops,
    Then: No ExecutionUpdate is yielded (first poll seeds only).
    """
    client = _build_polling_client()
    order = _make_order_snapshot(filled=50.0)
    poll_count = 0

    async def _mock_get_orders(
        symbol: str | None = None,
        status: ExchangeOrderStatusEnum | None = None,
        limit: int | None = None,
    ) -> list[ExchangeOrderSnapshot]:
        nonlocal poll_count
        poll_count += 1
        if poll_count > 1:
            client._running = False
        return [order]

    client.get_orders = _mock_get_orders

    results: list[ExecutionUpdate] = []
    async for update in client.subscribe_executions():
        results.append(update)

    assert results == []


@pytest.mark.asyncio
async def test_subscribe_executions_yields_fill_on_filled_increase() -> None:
    """Verify fill update is yielded when filled quantity increases.

    Given: A tracked order with filled=0,
    When: Second poll shows filled=30,
    Then: ExecutionUpdate with cum_qty=30 and PARTIALLY_FILLED status is yielded.
    """
    client = _build_polling_client()
    poll_count = 0

    async def _mock_get_orders(
        symbol: str | None = None,
        status: ExchangeOrderStatusEnum | None = None,
        limit: int | None = None,
    ) -> list[ExchangeOrderSnapshot]:
        nonlocal poll_count
        poll_count += 1
        if poll_count == 1:
            return [_make_order_snapshot(filled=0.0)]
        if poll_count == 2:
            return [_make_order_snapshot(filled=30.0)]
        client._running = False
        return [_make_order_snapshot(filled=30.0)]

    client.get_orders = _mock_get_orders

    results: list[ExecutionUpdate] = []
    async for update in client.subscribe_executions():
        results.append(update)

    assert len(results) == 1
    assert results[0].order_id == "ord-1"
    assert results[0].cum_qty == 30.0
    assert results[0].order_status == ExchangeOrderStatusEnum.OPEN
    assert results[0].exec_type == "trade"
    assert results[0].cl_ord_id == "sub-1"


@pytest.mark.asyncio
async def test_subscribe_executions_yields_filled_when_complete() -> None:
    """Verify CLOSED status when order is fully filled.

    Given: A tracked order with filled=50,
    When: Second poll shows filled=100 (== amount),
    Then: ExecutionUpdate with CLOSED status (FILLED normalized) is yielded.
    """
    client = _build_polling_client()
    poll_count = 0

    async def _mock_get_orders(
        symbol: str | None = None,
        status: ExchangeOrderStatusEnum | None = None,
        limit: int | None = None,
    ) -> list[ExchangeOrderSnapshot]:
        nonlocal poll_count
        poll_count += 1
        if poll_count == 1:
            return [_make_order_snapshot(filled=50.0)]
        if poll_count == 2:
            return [_make_order_snapshot(filled=100.0)]
        client._running = False
        return [_make_order_snapshot(filled=100.0)]

    client.get_orders = _mock_get_orders

    results: list[ExecutionUpdate] = []
    async for update in client.subscribe_executions():
        results.append(update)

    assert len(results) == 1
    assert results[0].order_status == ExchangeOrderStatusEnum.CLOSED
    assert results[0].cum_qty == 100.0
    assert results[0].exec_type == "trade"


@pytest.mark.asyncio
async def test_subscribe_executions_no_yield_when_no_change() -> None:
    """Verify no update when filled quantity does not change.

    Given: A tracked order with filled=30,
    When: Second poll also shows filled=30,
    Then: No ExecutionUpdate is yielded.
    """
    client = _build_polling_client()
    poll_count = 0

    async def _mock_get_orders(
        symbol: str | None = None,
        status: ExchangeOrderStatusEnum | None = None,
        limit: int | None = None,
    ) -> list[ExchangeOrderSnapshot]:
        nonlocal poll_count
        poll_count += 1
        if poll_count <= 2:
            return [_make_order_snapshot(filled=30.0)]
        client._running = False
        return [_make_order_snapshot(filled=30.0)]

    client.get_orders = _mock_get_orders

    results: list[ExecutionUpdate] = []
    async for update in client.subscribe_executions():
        results.append(update)

    assert results == []


@pytest.mark.asyncio
async def test_subscribe_executions_handles_disappeared_filled_order() -> None:
    """Verify CLOSED event when fully filled order disappears.

    Given: A tracked order with filled==amount whose final-state query
        reports CLOSED,
    When: Order disappears from active orders,
    Then: ExecutionUpdate with CLOSED status and exec_type='trade' is yielded.
    """
    client = _build_polling_client()
    poll_count = 0

    async def _mock_get_orders(
        symbol: str | None = None,
        status: ExchangeOrderStatusEnum | None = None,
        limit: int | None = None,
    ) -> list[ExchangeOrderSnapshot]:
        nonlocal poll_count
        poll_count += 1
        if poll_count == 1:
            return [_make_order_snapshot(filled=100.0, amount=100.0)]
        if poll_count == 2:
            return []
        client._running = False
        return []

    async def _mock_get_order(order_id: str, symbol: str | None = None) -> ExchangeOrderSnapshot:
        return _make_order_snapshot(
            order_id=order_id,
            filled=100.0,
            amount=100.0,
            status=ExchangeOrderStatusEnum.CLOSED,
        )

    client.get_orders = _mock_get_orders
    client.get_order = _mock_get_order

    results: list[ExecutionUpdate] = []
    async for update in client.subscribe_executions():
        results.append(update)

    assert len(results) == 1
    assert results[0].order_status == ExchangeOrderStatusEnum.CLOSED
    assert results[0].exec_type == "trade"
    assert results[0].cum_qty == 100.0


@pytest.mark.asyncio
async def test_subscribe_executions_handles_disappeared_partial_order() -> None:
    """Verify CANCELED event when partially filled order disappears.

    Given: A tracked order with 0 < filled < amount whose final-state
        query reports CANCELED with no new fill,
    When: Order disappears from active orders,
    Then: ExecutionUpdate with CANCELED status is yielded.
    """
    client = _build_polling_client()
    poll_count = 0

    async def _mock_get_orders(
        symbol: str | None = None,
        status: ExchangeOrderStatusEnum | None = None,
        limit: int | None = None,
    ) -> list[ExchangeOrderSnapshot]:
        nonlocal poll_count
        poll_count += 1
        if poll_count == 1:
            return [_make_order_snapshot(filled=30.0)]
        if poll_count == 2:
            return []
        client._running = False
        return []

    async def _mock_get_order(order_id: str, symbol: str | None = None) -> ExchangeOrderSnapshot:
        return _make_order_snapshot(
            order_id=order_id,
            filled=30.0,
            status=ExchangeOrderStatusEnum.CANCELED,
        )

    client.get_orders = _mock_get_orders
    client.get_order = _mock_get_order

    results: list[ExecutionUpdate] = []
    async for update in client.subscribe_executions():
        results.append(update)

    assert len(results) == 1
    assert results[0].order_status == ExchangeOrderStatusEnum.CANCELED
    assert results[0].exec_type == "canceled"
    assert results[0].cum_qty == 30.0


@pytest.mark.asyncio
async def test_subscribe_executions_handles_disappeared_unfilled_order() -> None:
    """Verify CANCELED event when unfilled order disappears.

    Given: A tracked order with filled=0 whose final-state query reports
        CANCELED,
    When: Order disappears from active orders,
    Then: ExecutionUpdate with CANCELED status is yielded.
    """
    client = _build_polling_client()
    poll_count = 0

    async def _mock_get_orders(
        symbol: str | None = None,
        status: ExchangeOrderStatusEnum | None = None,
        limit: int | None = None,
    ) -> list[ExchangeOrderSnapshot]:
        nonlocal poll_count
        poll_count += 1
        if poll_count == 1:
            return [_make_order_snapshot(filled=0.0)]
        if poll_count == 2:
            return []
        client._running = False
        return []

    async def _mock_get_order(order_id: str, symbol: str | None = None) -> ExchangeOrderSnapshot:
        return _make_order_snapshot(
            order_id=order_id,
            filled=0.0,
            status=ExchangeOrderStatusEnum.CANCELED,
        )

    client.get_orders = _mock_get_orders
    client.get_order = _mock_get_order

    results: list[ExecutionUpdate] = []
    async for update in client.subscribe_executions():
        results.append(update)

    assert len(results) == 1
    assert results[0].order_status == ExchangeOrderStatusEnum.CANCELED
    assert results[0].exec_type == "canceled"
    assert results[0].cum_qty == 0.0


@pytest.mark.asyncio
async def test_subscribe_executions_handles_api_error() -> None:
    """Verify polling continues after API error.

    Given: A connected client,
    When: get_orders raises an exception on second poll,
    Then: Error is logged, third poll proceeds normally.
    """
    client = _build_polling_client()
    poll_count = 0

    async def _mock_get_orders(
        symbol: str | None = None,
        status: ExchangeOrderStatusEnum | None = None,
        limit: int | None = None,
    ) -> list[ExchangeOrderSnapshot]:
        nonlocal poll_count
        poll_count += 1
        if poll_count == 1:
            return [_make_order_snapshot(filled=0.0)]
        if poll_count == 2:
            raise ConnectionError("API unavailable")
        if poll_count == 3:
            return [_make_order_snapshot(filled=50.0)]
        client._running = False
        return [_make_order_snapshot(filled=50.0)]

    client.get_orders = _mock_get_orders

    results: list[ExecutionUpdate] = []
    async for update in client.subscribe_executions():
        results.append(update)

    assert len(results) == 1
    assert results[0].cum_qty == 50.0


@pytest.mark.asyncio
async def test_subscribe_executions_respects_poll_interval(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify asyncio.sleep is called with execution_poll_interval.

    Given: A client with execution_poll_interval=7.5 and tracked orders,
    When: One poll cycle completes,
    Then: asyncio.sleep is called with 7.5.
    """
    client = _build_polling_client(execution_poll_interval=7.5)
    poll_count = 0
    sleep_values: list[float] = []

    async def _mock_get_orders(
        symbol: str | None = None,
        status: ExchangeOrderStatusEnum | None = None,
        limit: int | None = None,
    ) -> list[ExchangeOrderSnapshot]:
        nonlocal poll_count
        poll_count += 1
        if poll_count > 1:
            client._running = False
        return [_make_order_snapshot(filled=0.0)]

    original_sleep = asyncio.sleep

    async def _mock_sleep(delay: float) -> None:
        sleep_values.append(delay)
        await original_sleep(0)

    client.get_orders = _mock_get_orders

    monkeypatch.setattr(walutomat_mod.asyncio, "sleep", _mock_sleep)
    async for _update in client.subscribe_executions():
        pass

    assert 7.5 in sleep_values


@pytest.mark.asyncio
async def test_subscribe_executions_uses_correct_field_names() -> None:
    """Verify ExecutionUpdate uses order_id, cl_ord_id, cum_qty field names.

    Given: A tracked order that gets partially filled,
    When: ExecutionUpdate is yielded,
    Then: Fields are order_id (not exchange_order_id), cl_ord_id (not client_order_id),
          cum_qty (not filled_qty).
    """
    client = _build_polling_client()
    poll_count = 0

    async def _mock_get_orders(
        symbol: str | None = None,
        status: ExchangeOrderStatusEnum | None = None,
        limit: int | None = None,
    ) -> list[ExchangeOrderSnapshot]:
        nonlocal poll_count
        poll_count += 1
        if poll_count == 1:
            return [_make_order_snapshot(filled=0.0)]
        if poll_count == 2:
            return [_make_order_snapshot(filled=25.0)]
        client._running = False
        return [_make_order_snapshot(filled=25.0)]

    client.get_orders = _mock_get_orders

    results: list[ExecutionUpdate] = []
    async for update in client.subscribe_executions():
        results.append(update)

    assert len(results) == 1
    update = results[0]
    assert update.order_id == "ord-1"
    assert update.cl_ord_id == "sub-1"
    assert update.cum_qty == 25.0
    assert update.order_qty == 100.0
    assert update.limit_price == 4.50
    assert update.average_price == 4.50


@pytest.mark.asyncio
async def test_subscribe_executions_fails_when_not_connected() -> None:
    """Verify RuntimeError when client is not connected.

    Given: A client without HTTP connection,
    When: subscribe_executions() is iterated,
    Then: RuntimeError with NOT_CONNECTED message is raised.
    """
    client = WalutomatExchangeClient()
    with pytest.raises(RuntimeError, match="Not connected"):
        async for _item in client.subscribe_executions():
            pass


@pytest.mark.asyncio
async def test_subscribe_executions_fails_when_no_credentials() -> None:
    """Verify RuntimeError when credentials are missing.

    Given: A connected client without API key,
    When: subscribe_executions() is iterated,
    Then: RuntimeError with AUTH_REQUIRED message is raised.
    """
    client = WalutomatExchangeClient()
    client._http_client = cast(Any, object())
    with pytest.raises(RuntimeError, match="Trading requires authentication"):
        async for _item in client.subscribe_executions():
            pass


@pytest.mark.asyncio
async def test_subscribe_executions_new_order_no_yield_after_first_poll() -> None:
    """Verify new order appearing after first poll with filled=0 does not yield.

    Given: Empty first poll (seeds tracking),
    When: Second poll shows a new order with filled=0,
    Then: No ExecutionUpdate is yielded (new order, no fill delta).
    """
    client = _build_polling_client()
    poll_count = 0

    async def _mock_get_orders(
        symbol: str | None = None,
        status: ExchangeOrderStatusEnum | None = None,
        limit: int | None = None,
    ) -> list[ExchangeOrderSnapshot]:
        nonlocal poll_count
        poll_count += 1
        if poll_count == 1:
            return []
        if poll_count == 2:
            return [_make_order_snapshot(filled=0.0)]
        client._running = False
        return [_make_order_snapshot(filled=0.0)]

    client.get_orders = _mock_get_orders

    results: list[ExecutionUpdate] = []
    async for update in client.subscribe_executions():
        results.append(update)

    assert results == []


@pytest.mark.asyncio
async def test_subscribe_executions_new_order_with_prefilled_yields() -> None:
    """Verify new order appearing with filled>0 yields ExecutionUpdate.

    Given: Empty first poll (seeds tracking),
    When: Second poll shows a new order with filled=50,
    Then: ExecutionUpdate with cum_qty=50 is yielded.
    """
    client = _build_polling_client()
    poll_count = 0

    async def _mock_get_orders(
        symbol: str | None = None,
        status: ExchangeOrderStatusEnum | None = None,
        limit: int | None = None,
    ) -> list[ExchangeOrderSnapshot]:
        nonlocal poll_count
        poll_count += 1
        if poll_count == 1:
            return []
        if poll_count == 2:
            return [_make_order_snapshot(filled=50.0)]
        client._running = False
        return [_make_order_snapshot(filled=50.0)]

    client.get_orders = _mock_get_orders

    results: list[ExecutionUpdate] = []
    async for update in client.subscribe_executions():
        results.append(update)

    assert len(results) == 1
    assert results[0].cum_qty == 50.0
    assert results[0].exec_type == "trade"
    assert results[0].order_status == ExchangeOrderStatusEnum.OPEN


@pytest.mark.asyncio
async def test_subscribe_executions_first_poll_failure_still_seeds_next() -> None:
    """Verify first poll failure resets first_poll flag.

    Given: First poll raises an exception,
    When: Second poll succeeds with an order,
    Then: Second poll seeds tracking (no yield), third poll detects fills.
    """
    client = _build_polling_client()
    poll_count = 0

    async def _mock_get_orders(
        symbol: str | None = None,
        status: ExchangeOrderStatusEnum | None = None,
        limit: int | None = None,
    ) -> list[ExchangeOrderSnapshot]:
        nonlocal poll_count
        poll_count += 1
        if poll_count == 1:
            raise ConnectionError("API unavailable")
        if poll_count == 2:
            return [_make_order_snapshot(filled=0.0)]
        if poll_count == 3:
            return [_make_order_snapshot(filled=50.0)]
        client._running = False
        return [_make_order_snapshot(filled=50.0)]

    client.get_orders = _mock_get_orders

    results: list[ExecutionUpdate] = []
    async for update in client.subscribe_executions():
        results.append(update)

    assert len(results) == 1
    assert results[0].cum_qty == 50.0


@pytest.mark.asyncio
async def test_subscribe_executions_idles_when_no_tracked_orders() -> None:
    """Verify polling continues when no orders are tracked.

    Given: A client with no active orders,
    When: Two poll cycles complete,
    Then: Polling uses idle wait (event/timeout) instead of active sleep.
    """
    client = _build_polling_client(execution_poll_interval=0.0)
    poll_count = 0

    async def _mock_get_orders(
        symbol: str | None = None,
        status: ExchangeOrderStatusEnum | None = None,
        limit: int | None = None,
    ) -> list[ExchangeOrderSnapshot]:
        nonlocal poll_count
        poll_count += 1
        if poll_count > 2:
            client._running = False
        return []

    client.get_orders = _mock_get_orders

    async for _update in client.subscribe_executions():
        pass

    assert poll_count >= 2


@pytest.mark.asyncio
async def test_subscribe_executions_wake_event_interrupts_idle() -> None:
    """Verify wake event interrupts idle sleep immediately.

    Given: A client idling with no tracked orders,
    When: _execution_wake event is set,
    Then: Polling resumes without waiting for full idle timeout.
    """
    client = _build_polling_client(execution_poll_interval=0.0)
    client._execution_idle_interval = 60.0
    poll_count = 0

    async def _mock_get_orders(
        symbol: str | None = None,
        status: ExchangeOrderStatusEnum | None = None,
        limit: int | None = None,
    ) -> list[ExchangeOrderSnapshot]:
        nonlocal poll_count
        poll_count += 1
        if poll_count == 1:
            return []
        if poll_count == 2:
            return [_make_order_snapshot(filled=50.0)]
        client._running = False
        return [_make_order_snapshot(filled=50.0)]

    client.get_orders = _mock_get_orders

    async def _wake_after_short_delay() -> None:
        await asyncio.sleep(0.01)
        client._execution_wake.set()

    asyncio.get_event_loop().create_task(_wake_after_short_delay())

    results: list[ExecutionUpdate] = []
    async for update in client.subscribe_executions():
        results.append(update)

    assert poll_count >= 2


@pytest.mark.asyncio
async def test_subscribe_executions_active_interval_when_tracked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify polling uses active interval when orders are tracked.

    Given: A client with a tracked order,
    When: Poll cycle completes with orders present,
    Then: asyncio.sleep uses execution_poll_interval (not idle interval).
    """
    client = _build_polling_client(execution_poll_interval=0.0)
    client._execution_idle_interval = 60.0
    poll_count = 0
    sleep_values: list[float] = []

    async def _mock_get_orders(
        symbol: str | None = None,
        status: ExchangeOrderStatusEnum | None = None,
        limit: int | None = None,
    ) -> list[ExchangeOrderSnapshot]:
        nonlocal poll_count
        poll_count += 1
        if poll_count > 2:
            client._running = False
        return [_make_order_snapshot(filled=0.0)]

    original_sleep = asyncio.sleep

    async def _mock_sleep(delay: float) -> None:
        sleep_values.append(delay)
        await original_sleep(0)

    client.get_orders = _mock_get_orders

    monkeypatch.setattr(walutomat_mod.asyncio, "sleep", _mock_sleep)
    async for _update in client.subscribe_executions():
        pass

    assert 0.0 in sleep_values
    assert 60.0 not in sleep_values


@pytest.mark.asyncio
async def test_create_order_sets_wake_event() -> None:
    """Verify create_order sets the wake event to interrupt idle polling.

    Given: A connected authenticated client,
    When: create_order is called,
    Then: _execution_wake event is set.
    """
    client = WalutomatExchangeClient()
    client._api_key = "test-key"
    client._private_key = cast(Any, object())

    assert not client._execution_wake.is_set()

    async def _mock_post(
        url: str,
        content: str = "",
        headers: dict[str, str] | None = None,
    ) -> StubResponse:
        return StubResponse({"success": True, "result": {"orderId": "ord-123"}})

    client._http_client = cast(Any, SimpleNamespace(post=_mock_post))

    monkeypatch_obj = pytest.MonkeyPatch()
    monkeypatch_obj.setattr(client, "_log_order_to_db", AsyncMock(return_value=None))
    monkeypatch_obj.setattr(client, "_get_auth_headers", lambda *a: {})
    try:
        req = ExchangeOrderRequest(
            symbol="EUR-PLN",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=1.0,
            client_order_id="coid-create-order-sets-wake-event",
            price=4.28,
        )
        await client.create_order(req)
        assert client._execution_wake.is_set()
    finally:
        monkeypatch_obj.undo()


@pytest.mark.asyncio
async def test_subscribe_candles_skips_unrequested_symbol() -> None:
    """Verify subscribe_candles filters by requested symbols.

    Given: A running client receiving candles for other symbols,
    When: subscribe_candles() is called for specific symbol,
    Then: Non-matching candles are skipped.
    """
    client = WalutomatExchangeClient()
    client._running = True
    client._polling_task = cast(Any, SimpleNamespace(done=lambda: False))
    client._candle_builder_task = cast(Any, SimpleNamespace(done=lambda: False))
    other_symbol_candle = CandleUpdate(
        symbol="USD-PLN",
        open=1.0,
        high=1.0,
        low=1.0,
        close=1.0,
        volume=0.0,
        vwap=1.0,
        trades=0,
        interval_begin=datetime.now(UTC),
        interval=1,
    )

    class StopAfterSingleGet(asyncio.Queue[CandleUpdate]):
        def __init__(self, item: CandleUpdate) -> None:
            super().__init__()
            self._item = item

        async def get(self) -> CandleUpdate:
            client._running = False
            return self._item

    client._candle_queue = cast(
        asyncio.Queue[CandleUpdate], StopAfterSingleGet(other_symbol_candle)
    )
    generator = client.subscribe_candles(["EUR-PLN"])
    with pytest.raises(StopAsyncIteration):
        await generator.__anext__()


@pytest.mark.asyncio
async def test_create_order_requires_connection() -> None:
    """Verify create_order requires connection.

    Given: An unconnected client with credentials,
    When: create_order() is called,
    Then: RuntimeError is raised.
    """
    client = WalutomatExchangeClient(
        api_key="key",
        private_key_data=_generate_private_key_pem(),
    )
    request = ExchangeOrderRequest(
        symbol="EUR-PLN",
        side=OrderSideEnum.BUY,
        type=ExchangeOrderTypeEnum.LIMIT,
        amount=100.0,
        client_order_id="coid-create-order-requires-connection",
        price=4.2,
    )
    with pytest.raises(RuntimeError, match="Not connected"):
        await client.create_order(request)


@pytest.mark.asyncio
@pytest.mark.parametrize("price", (None, 0.0, -1.0, math.inf, -math.inf, math.nan))
@pytest.mark.parametrize("side", (OrderSideEnum.BUY, OrderSideEnum.SELL))
@pytest.mark.parametrize("connected", (False, True))
async def test_create_order_requires_price_before_auth_or_send(
    monkeypatch: pytest.MonkeyPatch,
    price: float | None,
    side: OrderSideEnum,
    connected: bool,
) -> None:
    """Refuse an invalid limit price before an order can reach Walutomat.

    Given: A connected or disconnected client and a request without a usable limit price,
    When: Either side attempts to create the order with an omitted, nonpositive or nonfinite price,
    Then: A definitive local ValueError occurs before authentication, signing or HTTP.

    Args:
        monkeypatch: Scoped request-signing observer.
        price: An omitted, nonpositive or nonfinite limit price.
        side: Either order side must retain the caller's explicit price requirement.
        connected: Whether an HTTP transport is already available.
    """
    client = WalutomatExchangeClient(
        api_key="key",
        private_key_data=_generate_private_key_pem(),
    )
    stub_client = StubAsyncClient()
    if connected:
        client._http_client = cast(httpx.AsyncClient, stub_client)

    def auth_headers(_endpoint: str, _body: str) -> dict[str, str]:
        """Fail if an invalid order reaches request signing."""
        raise AssertionError("An invalid limit price must be refused before request signing")

    monkeypatch.setattr(client, "_get_auth_headers", auth_headers)
    request = ExchangeOrderRequest(
        symbol="EUR-PLN",
        side=side,
        type=ExchangeOrderTypeEnum.LIMIT,
        amount=1.0,
        client_order_id="coid-create-order-requires-price-before-auth-or-send",
        price=price,
    )
    with pytest.raises(ValueError, match="Walutomat limit orders require a positive finite price"):
        await client.create_order(request)
    assert stub_client.post_calls == []


@pytest.mark.asyncio
async def test_create_order_requires_authentication() -> None:
    """Verify create_order requires full authentication.

    Given: A connected client with only API key,
    When: create_order() is called,
    Then: RuntimeError is raised.
    """
    client = WalutomatExchangeClient(api_key="key")
    stub_client = StubAsyncClient(post_responses=[StubResponse({})])
    client._http_client = cast(httpx.AsyncClient, stub_client)
    request = ExchangeOrderRequest(
        symbol="EUR-PLN",
        side=OrderSideEnum.BUY,
        type=ExchangeOrderTypeEnum.LIMIT,
        amount=100.0,
        client_order_id="coid-create-order-requires-authentication",
        price=4.2,
    )
    with pytest.raises(RuntimeError, match="provide api_key and private_key"):
        await client.create_order(request)


@pytest.mark.asyncio
async def test_create_order_success(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify create_order returns order snapshot on success.

    Given: A connected client with credentials,
    When: create_order() is called with valid request,
    Then: ExchangeOrderSnapshot with PENDING status is returned and
          db_order_id / db_order_public_id are populated from _log_order_to_db.
    """
    client = WalutomatExchangeClient(
        api_key="key",
        private_key_data=_generate_private_key_pem(),
    )
    stub_client = StubAsyncClient(
        post_responses=[StubResponse({"success": True, "result": {"orderId": "abc123"}})]
    )
    client._http_client = cast(httpx.AsyncClient, stub_client)

    def auth_headers(_endpoint: str, _body: str) -> dict[str, str]:
        return {"X-API-Key": "key"}

    monkeypatch.setattr(client, "_get_auth_headers", auth_headers)
    monkeypatch.setattr(client, "_log_order_to_db", AsyncMock(return_value=(42, "pub-42")))
    request = ExchangeOrderRequest(
        symbol="EUR-PLN",
        side=OrderSideEnum.BUY,
        type=ExchangeOrderTypeEnum.LIMIT,
        amount=100.0,
        client_order_id="coid-create-order-success",
        price=4.2,
    )
    order = await client.create_order(request)
    assert order.id == "abc123"
    assert order.status == ExchangeOrderStatusEnum.PENDING
    assert order.db_order_id == 42
    assert order.db_order_public_id == "pub-42"
    assert stub_client.post_calls[0][0].endswith("/market_fx/orders")


@pytest.mark.asyncio
async def test_cancel_order_fetches_latest(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify cancel_order returns parsed order from close endpoint.

    Given: A connected client with credentials,
    When: cancel_order() is called,
    Then: Order is closed via POST /market_fx/orders/close and result is parsed.
    """
    client = WalutomatExchangeClient(
        api_key="key",
        private_key_data=_generate_private_key_pem(),
    )
    close_response = StubResponse(
        {
            "success": True,
            "result": {
                "orderId": "abc123",
                "submitId": "sub-1",
                "currencyPair": "EURPLN",
                "buySell": "BUY",
                "volume": "100.00",
                "limitPrice": "4.2000",
                "status": "CLOSED",
                "completion": 0,
                "soldAmount": "0.00",
                "boughtAmount": "0.00",
                "commissionAmount": "0",
                "commissionCurrency": "EUR",
            },
        }
    )
    stub_client = StubAsyncClient(post_responses=[close_response])
    client._http_client = cast(httpx.AsyncClient, stub_client)

    def auth_headers(_endpoint: str, _body: str) -> dict[str, str]:
        return {"X-API-Key": "key"}

    monkeypatch.setattr(client, "_get_auth_headers", auth_headers)
    result = await client.cancel_order("abc123")
    assert result.id == "abc123"
    assert result.status == ExchangeOrderStatusEnum.CANCELED
    assert stub_client.post_calls[0][0].endswith("/market_fx/orders/close")


@pytest.mark.asyncio
async def test_cancel_order_requires_authentication() -> None:
    """Verify cancel_order requires authentication.

    Given: A connected client without credentials,
    When: cancel_order() is called,
    Then: RuntimeError is raised.
    """
    client = WalutomatExchangeClient()
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient())
    with pytest.raises(RuntimeError, match="provide api_key and private_key"):
        await client.cancel_order("abc123")


@pytest.mark.asyncio
async def test_get_order_returns_matched_order(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify get_order returns parsed order from findOrders endpoint.

    Given: A connected client with matching order in API,
    When: get_order() is called with order ID,
    Then: Parsed ExchangeOrderSnapshot is returned.
    """
    client = WalutomatExchangeClient(
        api_key="key",
        private_key_data=_generate_private_key_pem(),
    )
    get_resp = StubResponse(
        {
            "success": True,
            "result": [
                {
                    "orderId": "target",
                    "submitId": "sub-1",
                    "currencyPair": "EURPLN",
                    "buySell": "BUY",
                    "volume": "100.00",
                    "limitPrice": "4.2000",
                    "status": "ACTIVE",
                    "boughtAmount": "0.00",
                    "commissionAmount": "0",
                },
            ],
        }
    )
    stub_client = StubAsyncClient(get_responses=[get_resp])
    client._http_client = cast(httpx.AsyncClient, stub_client)
    monkeypatch.setattr(client, "_get_auth_headers", lambda *_args, **_kwargs: {"X-API-Key": "key"})
    result = await client.get_order("target")
    assert result.id == "target"
    assert result.symbol == "EUR-PLN"
    assert result.status == ExchangeOrderStatusEnum.OPEN


@pytest.mark.asyncio
async def test_get_order_raises_when_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify get_order raises for empty API result.

    Given: A connected client with no matching orders from API,
    When: get_order() is called,
    Then: ValueError is raised.
    """
    client = WalutomatExchangeClient(
        api_key="key",
        private_key_data=_generate_private_key_pem(),
    )
    get_resp = StubResponse({"success": True, "result": []})
    stub_client = StubAsyncClient(get_responses=[get_resp])
    client._http_client = cast(httpx.AsyncClient, stub_client)
    monkeypatch.setattr(client, "_get_auth_headers", lambda *_args, **_kwargs: {"X-API-Key": "key"})
    with pytest.raises(ValueError, match="not found"):
        await client.get_order("missing")


@pytest.mark.asyncio
async def test_get_order_raises_when_api_returns_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify get_order raises when API returns success=false.

    Given: A connected client with API returning failure,
    When: get_order() is called,
    Then: ValueError is raised.
    """
    client = WalutomatExchangeClient(
        api_key="key",
        private_key_data=_generate_private_key_pem(),
    )
    get_resp = StubResponse({"success": False, "errors": ["not found"]})
    stub_client = StubAsyncClient(get_responses=[get_resp])
    client._http_client = cast(httpx.AsyncClient, stub_client)
    monkeypatch.setattr(client, "_get_auth_headers", lambda *_args, **_kwargs: {"X-API-Key": "key"})
    with pytest.raises(ValueError, match="not found"):
        await client.get_order("missing")


@pytest.mark.asyncio
async def test_get_orders_success(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify get_orders returns order snapshots.

    Given: A connected client with orders,
    When: get_orders() is called,
    Then: List of ExchangeOrderSnapshot is returned.
    """
    client = WalutomatExchangeClient(
        api_key="key",
        private_key_data=_generate_private_key_pem(),
    )
    payload: dict[str, Any] = {
        "success": True,
        "result": [
            {
                "orderId": "abc",
                "submitId": "sub",
                "currencyPair": "EURPLN",
                "buySell": "BUY",
                "volume": "100",
                "limitPrice": "4.20",
                "status": "ACTIVE",
                "boughtAmount": "20",
            }
        ],
    }
    stub_client = StubAsyncClient(get_responses=[StubResponse(payload)])
    client._http_client = cast(httpx.AsyncClient, stub_client)

    def auth_headers(_endpoint: str, _body: str) -> dict[str, str]:
        return {"X-API-Key": "key"}

    monkeypatch.setattr(client, "_get_auth_headers", auth_headers)
    orders = await client.get_orders()
    assert len(orders) == 1
    assert orders[0].id == "abc"
    assert orders[0].symbol == "EUR-PLN"
    assert math.isclose(orders[0].filled, 20.0, rel_tol=1e-9)


def _make_api_order(
    order_id: str = "ord-1",
    submit_id: str = "sub-1",
    currency_pair: str = "EURPLN",
    buy_sell: str = "BUY",
    volume: str = "100.00",
    limit_price: str = "4.2800",
    status: str = "ACTIVE",
    completion: int = 0,
    sold_amount: str = "0.00",
    bought_amount: str = "50.00",
    commission_amount: str = "0.10",
    commission_currency: str = "EUR",
) -> dict[str, Any]:
    """Build a raw Walutomat API order dictionary for parser tests."""
    return {
        "orderId": order_id,
        "submitId": submit_id,
        "currencyPair": currency_pair,
        "buySell": buy_sell,
        "volume": volume,
        "limitPrice": limit_price,
        "status": status,
        "completion": completion,
        "soldAmount": sold_amount,
        "boughtAmount": bought_amount,
        "commissionAmount": commission_amount,
        "commissionCurrency": commission_currency,
    }


def test_parse_order_buy_uses_bought_amount() -> None:
    """Verify parser uses boughtAmount for BUY side fill.

    Given: A BUY order with boughtAmount=50 and soldAmount=200,
    When: _parse_walutomat_order is called,
    Then: filled equals boughtAmount (50), not soldAmount.
    """
    data = _make_api_order(buy_sell="BUY", bought_amount="50.00", sold_amount="200.00")
    result = WalutomatExchangeClient._parse_walutomat_order(data)
    assert math.isclose(result.filled, 50.0, rel_tol=1e-9)
    assert result.amount_decimal == "100.00"
    assert result.price_decimal == "4.2800"
    assert result.filled_decimal == "50.00"
    assert result.fee_decimal == "0.10"


def test_parse_order_sell_uses_sold_amount() -> None:
    """Verify parser uses soldAmount for SELL side fill.

    Given: A SELL order with soldAmount=75 and boughtAmount=300,
    When: _parse_walutomat_order is called,
    Then: filled equals soldAmount (75), not boughtAmount.
    """
    data = _make_api_order(buy_sell="SELL", sold_amount="75.00", bought_amount="300.00")
    result = WalutomatExchangeClient._parse_walutomat_order(data)
    assert math.isclose(result.filled, 75.0, rel_tol=1e-9)


def test_parse_order_commission_into_fee() -> None:
    """Verify parser maps commissionAmount to fee and commissionCurrency to fee_currency.

    Given: An order with commissionAmount=0.10 and commissionCurrency=EUR,
    When: _parse_walutomat_order is called,
    Then: fee=0.10 and fee_currency='EUR'.
    """
    data = _make_api_order(commission_amount="0.10", commission_currency="EUR")
    result = WalutomatExchangeClient._parse_walutomat_order(data)
    assert result.fee is not None
    assert math.isclose(result.fee, 0.10, rel_tol=1e-9)
    assert result.fee_currency == "EUR"


def test_parse_order_active_status() -> None:
    """Verify parser maps ACTIVE status to OPEN.

    Given: An order with status=ACTIVE,
    When: _parse_walutomat_order is called,
    Then: ExchangeOrderStatusEnum.OPEN is returned.
    """
    data = _make_api_order(status="ACTIVE")
    result = WalutomatExchangeClient._parse_walutomat_order(data)
    assert result.status == ExchangeOrderStatusEnum.OPEN


def test_parse_order_closed_complete_status() -> None:
    """Verify parser maps CLOSED with completion=100 to CLOSED.

    Given: An order with status=CLOSED and completion=100,
    When: _parse_walutomat_order is called,
    Then: ExchangeOrderStatusEnum.CLOSED is returned.
    """
    data = _make_api_order(status="CLOSED", completion=100)
    result = WalutomatExchangeClient._parse_walutomat_order(data)
    assert result.status == ExchangeOrderStatusEnum.CLOSED


def test_parse_order_closed_partial_status() -> None:
    """Verify parser maps CLOSED with completion<100 to CANCELED.

    Given: An order with status=CLOSED and completion=50,
    When: _parse_walutomat_order is called,
    Then: ExchangeOrderStatusEnum.CANCELED is returned.
    """
    data = _make_api_order(status="CLOSED", completion=50)
    result = WalutomatExchangeClient._parse_walutomat_order(data)
    assert result.status == ExchangeOrderStatusEnum.CANCELED


@pytest.mark.asyncio
async def test_get_order_uses_find_orders_endpoint(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify get_order calls the findOrders endpoint with orderId query param.

    Given: A connected client with credentials,
    When: get_order('ord-42') is called,
    Then: GET URL contains /market_fx/orders?orderId=ord-42.
    """
    client = WalutomatExchangeClient(api_key="key", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse(
        {
            "success": True,
            "result": [_make_api_order(order_id="ord-42")],
        }
    )
    stub_client = StubAsyncClient(get_responses=[get_resp])
    client._http_client = cast(httpx.AsyncClient, stub_client)
    monkeypatch.setattr(client, "_get_auth_headers", lambda *_args, **_kwargs: {"X-API-Key": "key"})
    await client.get_order("ord-42")
    assert "/market_fx/orders?orderId=ord-42" in stub_client.get_calls[0][0]


@pytest.mark.asyncio
async def test_get_order_signs_endpoint_with_query_string(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify get_order passes endpoint with query string to _get_auth_headers.

    Given: A connected client with credentials,
    When: get_order('ord-99') is called,
    Then: _get_auth_headers receives endpoint containing ?orderId=ord-99.
    """
    client = WalutomatExchangeClient(api_key="key", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse(
        {
            "success": True,
            "result": [_make_api_order(order_id="ord-99")],
        }
    )
    stub_client = StubAsyncClient(get_responses=[get_resp])
    client._http_client = cast(httpx.AsyncClient, stub_client)
    captured_endpoints: list[str] = []

    def capture_auth(endpoint: str, body: str = "") -> dict[str, str]:
        captured_endpoints.append(endpoint)
        return {"X-API-Key": "key"}

    monkeypatch.setattr(client, "_get_auth_headers", capture_auth)
    await client.get_order("ord-99")
    assert any("?orderId=ord-99" in ep for ep in captured_endpoints)


@pytest.mark.asyncio
async def test_get_order_returns_completed_order(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify get_order returns a fully completed order.

    Given: A connected client with CLOSED+completion=100 order in API,
    When: get_order() is called,
    Then: ExchangeOrderSnapshot with CLOSED status is returned.
    """
    client = WalutomatExchangeClient(api_key="key", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse(
        {
            "success": True,
            "result": [
                _make_api_order(
                    order_id="ord-done",
                    status="CLOSED",
                    completion=100,
                    bought_amount="100.00",
                ),
            ],
        }
    )
    stub_client = StubAsyncClient(get_responses=[get_resp])
    client._http_client = cast(httpx.AsyncClient, stub_client)
    monkeypatch.setattr(client, "_get_auth_headers", lambda *_args, **_kwargs: {"X-API-Key": "key"})
    result = await client.get_order("ord-done")
    assert result.status == ExchangeOrderStatusEnum.CLOSED
    assert math.isclose(result.filled, 100.0, rel_tol=1e-9)


@pytest.mark.asyncio
async def test_cancel_order_uses_close_endpoint(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify cancel_order POSTs to /market_fx/orders/close.

    Given: A connected client with credentials,
    When: cancel_order() is called,
    Then: POST URL ends with /market_fx/orders/close.
    """
    client = WalutomatExchangeClient(api_key="key", private_key_data=_generate_private_key_pem())
    close_resp = StubResponse(
        {
            "success": True,
            "result": _make_api_order(status="CLOSED", completion=0),
        }
    )
    stub_client = StubAsyncClient(post_responses=[close_resp])
    client._http_client = cast(httpx.AsyncClient, stub_client)
    monkeypatch.setattr(client, "_get_auth_headers", lambda *_args, **_kwargs: {"X-API-Key": "key"})
    await client.cancel_order("ord-1")
    assert stub_client.post_calls[0][0].endswith("/market_fx/orders/close")


@pytest.mark.asyncio
async def test_cancel_order_sends_order_id_in_body(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify cancel_order sends orderId in form body.

    Given: A connected client with credentials,
    When: cancel_order('ord-77') is called,
    Then: POST body contains 'orderId=ord-77'.
    """
    client = WalutomatExchangeClient(api_key="key", private_key_data=_generate_private_key_pem())
    close_resp = StubResponse(
        {
            "success": True,
            "result": _make_api_order(order_id="ord-77", status="CLOSED", completion=0),
        }
    )
    stub_client = StubAsyncClient(post_responses=[close_resp])
    client._http_client = cast(httpx.AsyncClient, stub_client)
    monkeypatch.setattr(client, "_get_auth_headers", lambda *_args, **_kwargs: {"X-API-Key": "key"})
    await client.cancel_order("ord-77")
    posted_body = stub_client.post_calls[0][1].get("content", "")
    assert "orderId=ord-77" in posted_body


@pytest.mark.asyncio
async def test_cancel_order_returns_canceled_status(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify cancel_order returns CANCELED for CLOSED+completion=0.

    Given: A connected client with credentials,
    When: cancel_order() is called and API returns CLOSED with completion=0,
    Then: Returned snapshot has status CANCELED.
    """
    client = WalutomatExchangeClient(api_key="key", private_key_data=_generate_private_key_pem())
    close_resp = StubResponse(
        {
            "success": True,
            "result": _make_api_order(status="CLOSED", completion=0, bought_amount="0.00"),
        }
    )
    stub_client = StubAsyncClient(post_responses=[close_resp])
    client._http_client = cast(httpx.AsyncClient, stub_client)
    monkeypatch.setattr(client, "_get_auth_headers", lambda *_args, **_kwargs: {"X-API-Key": "key"})
    result = await client.cancel_order("ord-1")
    assert result.status == ExchangeOrderStatusEnum.CANCELED


@pytest.mark.asyncio
async def test_disappeared_order_queries_find_orders() -> None:
    """Verify _resolve_disappeared calls get_order for final state.

    Given: A tracked order that disappeared,
    When: _resolve_disappeared is invoked,
    Then: get_order is called with the order ID.
    """
    client = _build_polling_client()
    called_with: list[str] = []

    async def mock_get_order(order_id: str, symbol: str | None = None) -> ExchangeOrderSnapshot:
        called_with.append(order_id)
        return _make_order_snapshot(
            order_id=order_id,
            filled=100.0,
            amount=100.0,
            status=ExchangeOrderStatusEnum.CLOSED,
        )

    client.get_order = mock_get_order

    tracked = _TrackedOrder(
        order_id="ord-1",
        cl_ord_id="sub-1",
        symbol="EUR-PLN",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        amount=100.0,
        filled=50.0,
        price=4.50,
    )
    events: list[ExecutionUpdate] = []
    async for event in client._resolve_disappeared("ord-1", tracked):
        events.append(event)
    assert "ord-1" in called_with


@pytest.mark.asyncio
async def test_disappeared_order_uses_api_response() -> None:
    """Verify _resolve_disappeared uses API response for event data.

    Given: A tracked order that disappeared with API returning different fill,
    When: _resolve_disappeared is invoked,
    Then: ExecutionUpdate uses fill from API response, not tracked state.
    """
    client = _build_polling_client()

    async def mock_get_order(order_id: str, symbol: str | None = None) -> ExchangeOrderSnapshot:
        return _make_order_snapshot(
            order_id=order_id,
            filled=100.0,
            amount=100.0,
            status=ExchangeOrderStatusEnum.CLOSED,
        )

    client.get_order = mock_get_order

    tracked = _TrackedOrder(
        order_id="ord-1",
        cl_ord_id="sub-1",
        symbol="EUR-PLN",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        amount=100.0,
        filled=50.0,
        price=4.50,
    )
    events: list[ExecutionUpdate] = []
    async for event in client._resolve_disappeared("ord-1", tracked):
        events.append(event)
    assert events[0].cum_qty == 100.0


@pytest.mark.asyncio
async def test_disappeared_order_query_failure_never_guesses() -> None:
    """A failed final-state query yields NOTHING — no fabricated terminal.

    Given: A tracked order that disappeared and get_order raising on
        every attempt,
    When: _resolve_disappeared is invoked repeatedly (past the
        escalation threshold),
    Then: No event is ever fabricated (the old fallback guessed
        filled-vs-canceled), the retry counter grows, and the order
        stays resolvable on a later successful query.
    """
    client = _build_polling_client()

    async def mock_get_order(order_id: str, symbol: str | None = None) -> ExchangeOrderSnapshot:
        raise ConnectionError("API unavailable")

    client.get_order = mock_get_order

    tracked = _TrackedOrder(
        order_id="ord-1",
        cl_ord_id="sub-1",
        symbol="EUR-PLN",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        amount=100.0,
        filled=30.0,
        price=4.50,
    )
    events: list[ExecutionUpdate] = []
    for _ in range(11):
        async for event in client._resolve_disappeared("ord-1", tracked):
            events.append(event)
    assert events == []
    assert client._disappeared_retry_counts["ord-1"] == 11

    async def mock_get_order_ok(order_id: str, symbol: str | None = None) -> ExchangeOrderSnapshot:
        return _make_order_snapshot(
            order_id=order_id, filled=30.0, status=ExchangeOrderStatusEnum.CANCELED
        )

    client.get_order = mock_get_order_ok
    async for event in client._resolve_disappeared("ord-1", tracked):
        events.append(event)
    assert len(events) == 1
    assert events[0].order_status == ExchangeOrderStatusEnum.CANCELED
    assert "ord-1" not in client._disappeared_retry_counts


@pytest.mark.asyncio
async def test_disappeared_partial_fill_cancel_emits_two_events() -> None:
    """Verify partial fill + cancel emits two events when new fill exists.

    Given: A tracked order with filled=30 that disappeared,
    When: API shows CANCELED with filled=60 (new fill delta),
    Then: Two events: trade (PARTIALLY_FILLED) + canceled (CANCELED).
    """
    client = _build_polling_client()

    async def mock_get_order(order_id: str, symbol: str | None = None) -> ExchangeOrderSnapshot:
        return _make_order_snapshot(
            order_id=order_id,
            filled=60.0,
            amount=100.0,
            status=ExchangeOrderStatusEnum.CANCELED,
        )

    client.get_order = mock_get_order

    tracked = _TrackedOrder(
        order_id="ord-1",
        cl_ord_id="sub-1",
        symbol="EUR-PLN",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        amount=100.0,
        filled=30.0,
        price=4.50,
    )
    events: list[ExecutionUpdate] = []
    async for event in client._resolve_disappeared("ord-1", tracked):
        events.append(event)
    assert len(events) == 2
    assert events[0].exec_type == "trade"
    assert events[0].order_status == ExchangeOrderStatusEnum.OPEN
    assert events[0].cum_qty == 60.0
    assert events[1].exec_type == "canceled"
    assert events[1].order_status == ExchangeOrderStatusEnum.CANCELED


@pytest.mark.asyncio
async def test_disappeared_partial_cancel_no_new_fill_emits_one_event() -> None:
    """Verify cancel without new fill emits only one canceled event.

    Given: A tracked order with filled=30 that disappeared,
    When: API shows CANCELED with same filled=30 (no new fill delta),
    Then: One event: canceled (CANCELED).
    """
    client = _build_polling_client()

    async def mock_get_order(order_id: str, symbol: str | None = None) -> ExchangeOrderSnapshot:
        return _make_order_snapshot(
            order_id=order_id,
            filled=30.0,
            amount=100.0,
            status=ExchangeOrderStatusEnum.CANCELED,
        )

    client.get_order = mock_get_order

    tracked = _TrackedOrder(
        order_id="ord-1",
        cl_ord_id="sub-1",
        symbol="EUR-PLN",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        amount=100.0,
        filled=30.0,
        price=4.50,
    )
    events: list[ExecutionUpdate] = []
    async for event in client._resolve_disappeared("ord-1", tracked):
        events.append(event)
    assert len(events) == 1
    assert events[0].exec_type == "canceled"
    assert events[0].order_status == ExchangeOrderStatusEnum.CANCELED


@pytest.mark.asyncio
async def test_disappeared_fully_filled_emits_single_trade() -> None:
    """Verify fully filled disappeared order emits single trade event.

    Given: A tracked order with filled=50 that disappeared,
    When: API shows CLOSED with filled=100 (fully filled),
    Then: One event: trade with FILLED status.
    """
    client = _build_polling_client()

    async def mock_get_order(order_id: str, symbol: str | None = None) -> ExchangeOrderSnapshot:
        return _make_order_snapshot(
            order_id=order_id,
            filled=100.0,
            amount=100.0,
            status=ExchangeOrderStatusEnum.CLOSED,
        )

    client.get_order = mock_get_order

    tracked = _TrackedOrder(
        order_id="ord-1",
        cl_ord_id="sub-1",
        symbol="EUR-PLN",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        amount=100.0,
        filled=50.0,
        price=4.50,
    )
    events: list[ExecutionUpdate] = []
    async for event in client._resolve_disappeared("ord-1", tracked):
        events.append(event)
    assert len(events) == 1
    assert events[0].exec_type == "trade"
    assert events[0].order_status == ExchangeOrderStatusEnum.CLOSED
    assert events[0].cum_qty == 100.0


@pytest.mark.asyncio
async def test_disappeared_order_still_open_skips_terminal() -> None:
    """Verify no terminal event when API reports order still OPEN.

    Given: An order disappeared from active list,
    When: get_order returns the order with OPEN status (transient omission),
    Then: No ExecutionUpdate is yielded (order is not terminal).
    """
    client = _build_polling_client()

    async def mock_get_order(order_id: str, symbol: str | None = None) -> ExchangeOrderSnapshot:
        return _make_order_snapshot(
            order_id=order_id,
            filled=0.0,
            amount=100.0,
            status=ExchangeOrderStatusEnum.OPEN,
        )

    client.get_order = mock_get_order

    tracked = _TrackedOrder(
        order_id="ord-1",
        cl_ord_id="sub-1",
        symbol="EUR-PLN",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        amount=100.0,
        filled=0.0,
        price=4.50,
    )
    events: list[ExecutionUpdate] = []
    async for event in client._resolve_disappeared("ord-1", tracked):
        events.append(event)

    assert events == []


@pytest.mark.asyncio
async def test_disappeared_order_unexpected_status_no_event() -> None:
    """Verify no terminal event for unexpected status from API.

    Given: An order disappeared from active list,
    When: get_order returns a status not in (OPEN, CLOSED, CANCELED),
    Then: No ExecutionUpdate is yielded.
    """
    client = _build_polling_client()

    async def mock_get_order(order_id: str, symbol: str | None = None) -> ExchangeOrderSnapshot:
        return _make_order_snapshot(
            order_id=order_id,
            filled=0.0,
            amount=100.0,
            status=ExchangeOrderStatusEnum.EXPIRED,
        )

    client.get_order = mock_get_order

    tracked = _TrackedOrder(
        order_id="ord-1",
        cl_ord_id="sub-1",
        symbol="EUR-PLN",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        amount=100.0,
        filled=0.0,
        price=4.50,
    )
    events: list[ExecutionUpdate] = []
    async for event in client._resolve_disappeared("ord-1", tracked):
        events.append(event)

    assert events == []


@pytest.mark.asyncio
async def test_transiently_omitted_open_order_stays_tracked() -> None:
    """Verify transient OPEN omission does not create a bogus reappearance fill.

    Given: A tracked partially filled order that disappears from /active,
    When: get_order reports it still OPEN and the order later reappears unchanged,
    Then: No duplicate ExecutionUpdate is yielded for the same cumulative fill.
    """
    client = _build_polling_client()
    poll_count = 0

    async def _mock_get_orders(
        symbol: str | None = None,
        status: ExchangeOrderStatusEnum | None = None,
        limit: int | None = None,
    ) -> list[ExchangeOrderSnapshot]:
        nonlocal poll_count
        poll_count += 1
        if poll_count == 1:
            return [_make_order_snapshot(filled=30.0)]
        if poll_count == 2:
            return []
        if poll_count == 3:
            client._running = False
            return [_make_order_snapshot(filled=30.0)]
        client._running = False
        return []

    async def _mock_get_order(
        order_id: str,
        symbol: str | None = None,
    ) -> ExchangeOrderSnapshot:
        return _make_order_snapshot(
            order_id=order_id,
            filled=30.0,
            status=ExchangeOrderStatusEnum.OPEN,
        )

    client.get_orders = _mock_get_orders
    client.get_order = _mock_get_order

    results: list[ExecutionUpdate] = []
    async for update in client.subscribe_executions():
        results.append(update)

    assert results == []


@pytest.mark.asyncio
async def test_active_fill_event_has_fees() -> None:
    """Verify active fill event includes fee breakdown.

    Given: A tracked order with fee and fee_currency on snapshot,
    When: Fill delta is detected during polling,
    Then: ExecutionUpdate carries the order's CUMULATIVE commission as
        cum_fee/cum_fee_currency (the executor's fee watermark turns it
        into per-emission deltas) and a deterministic wal- exec id.
    """
    client = _build_polling_client()
    poll_count = 0

    async def _mock_get_orders(
        symbol: str | None = None,
        status: ExchangeOrderStatusEnum | None = None,
        limit: int | None = None,
    ) -> list[ExchangeOrderSnapshot]:
        nonlocal poll_count
        poll_count += 1
        if poll_count == 1:
            return [_make_order_snapshot(filled=0.0)]
        snap = _make_order_snapshot(filled=30.0)
        snap.fee = 0.06
        snap.fee_currency = "EUR"
        if poll_count > 2:
            client._running = False
        return [snap]

    client.get_orders = _mock_get_orders

    results: list[ExecutionUpdate] = []
    async for update in client.subscribe_executions():
        results.append(update)

    assert len(results) == 1
    assert results[0].fees is None
    assert results[0].cum_fee is not None
    assert math.isclose(results[0].cum_fee, 0.06, rel_tol=1e-9)
    assert results[0].cum_fee_currency == "EUR"
    assert results[0].exec_id == "wal-ord-1-c3000000000"


@pytest.mark.asyncio
async def test_disappeared_order_fees_populated() -> None:
    """Verify disappearance fill event includes fees from API response.

    Given: A tracked order that disappeared,
    When: API returns order with commission data,
    Then: ExecutionUpdate carries the cumulative commission as cum_fee.
    """
    client = _build_polling_client()

    async def mock_get_order(order_id: str, symbol: str | None = None) -> ExchangeOrderSnapshot:
        snap = _make_order_snapshot(
            order_id=order_id,
            filled=100.0,
            amount=100.0,
            status=ExchangeOrderStatusEnum.CLOSED,
        )
        snap.fee = 0.20
        snap.fee_currency = "EUR"
        return snap

    client.get_order = mock_get_order

    tracked = _TrackedOrder(
        order_id="ord-1",
        cl_ord_id="sub-1",
        symbol="EUR-PLN",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        amount=100.0,
        filled=50.0,
        price=4.50,
    )
    events: list[ExecutionUpdate] = []
    async for event in client._resolve_disappeared("ord-1", tracked):
        events.append(event)
    assert events[0].fees is None
    assert events[0].cum_fee is not None
    assert math.isclose(events[0].cum_fee, 0.20, rel_tol=1e-9)
    assert events[0].cum_fee_currency == "EUR"
    assert events[0].exec_id == "wal-ord-1-c10000000000-t"


@pytest.mark.asyncio
async def test_disappeared_order_fee_usd_equiv_not_set() -> None:
    """Verify disappearance fee breakdown does not set fee_usd_equiv.

    Given: A tracked order that disappeared with commission data,
    When: _resolve_disappeared emits events,
    Then: The cumulative commission rides cum_fee and fee_usd_equiv stays
        unset (nothing fabricates a USD equivalent).
    """
    client = _build_polling_client()

    async def mock_get_order(order_id: str, symbol: str | None = None) -> ExchangeOrderSnapshot:
        snap = _make_order_snapshot(
            order_id=order_id,
            filled=100.0,
            amount=100.0,
            status=ExchangeOrderStatusEnum.CLOSED,
        )
        snap.fee = 0.15
        snap.fee_currency = "PLN"
        return snap

    client.get_order = mock_get_order

    tracked = _TrackedOrder(
        order_id="ord-1",
        cl_ord_id="sub-1",
        symbol="EUR-PLN",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        amount=100.0,
        filled=50.0,
        price=4.50,
    )
    events: list[ExecutionUpdate] = []
    async for event in client._resolve_disappeared("ord-1", tracked):
        events.append(event)
    assert events[0].fees is None
    assert events[0].cum_fee == 0.15
    assert events[0].cum_fee_currency == "PLN"
    assert events[0].fee_usd_equiv is None


@pytest.mark.asyncio
async def test_get_orders_requires_connection() -> None:
    """Verify get_orders requires connection.

    Given: An unconnected client with credentials,
    When: get_orders() is called,
    Then: RuntimeError is raised.
    """
    client = WalutomatExchangeClient(api_key="key", private_key_data=_generate_private_key_pem())
    with pytest.raises(RuntimeError, match="Not connected"):
        await client.get_orders()


@pytest.mark.asyncio
async def test_get_orders_requires_authentication() -> None:
    """Verify get_orders requires authentication.

    Given: A connected client without credentials,
    When: get_orders() is called,
    Then: RuntimeError is raised.
    """
    client = WalutomatExchangeClient()
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient())
    with pytest.raises(RuntimeError, match="provide api_key and private_key"):
        await client.get_orders()


@pytest.mark.asyncio
async def test_get_orders_filters_by_status(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify get_orders filters by status.

    Given: A connected client with FILLED orders,
    When: get_orders() is called with OPEN status filter,
    Then: Empty list is returned.
    """
    client = WalutomatExchangeClient(
        api_key="key",
        private_key_data=_generate_private_key_pem(),
    )
    payload: dict[str, Any] = {
        "success": True,
        "result": [
            {
                "orderId": "1",
                "submitId": "c1",
                "currencyPair": "EURPLN",
                "buySell": "BUY",
                "limitPrice": "4.2",
                "volume": "1",
                "status": "CLOSED",
                "completion": 100,
            }
        ],
    }
    client._http_client = cast(
        httpx.AsyncClient, StubAsyncClient(get_responses=[StubResponse(payload)])
    )

    def auth_headers(_endpoint: str, _body: str) -> dict[str, str]:
        return {"X-API-Key": "key"}

    monkeypatch.setattr(client, "_get_auth_headers", auth_headers)
    orders = await client.get_orders(status=ExchangeOrderStatusEnum.OPEN)
    assert orders == []


@pytest.mark.asyncio
async def test_get_balance_requires_connection() -> None:
    """Verify get_balance requires connection.

    Given: An unconnected client with API key,
    When: get_balance() is called,
    Then: RuntimeError is raised.
    """
    client = WalutomatExchangeClient(api_key="key")
    with pytest.raises(RuntimeError, match="Not connected"):
        await client.get_balance()


@pytest.mark.asyncio
async def test_get_balance_success(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify get_balance returns account balances.

    Given: A connected client with balance data,
    When: get_balance() is called,
    Then: Dictionary of AccountBalance by currency is returned.
    """
    client = WalutomatExchangeClient(api_key="key")
    payload: dict[str, Any] = {
        "success": True,
        "result": [
            {
                "currency": "EUR",
                "balanceAvailable": "100",
                "balanceReserved": "10",
                "balanceTotal": "110",
            },
            {
                "currency": "USD",
                "balanceAvailable": "50",
                "balanceReserved": "5",
                "balanceTotal": "55",
            },
        ],
    }
    stub_client = StubAsyncClient(get_responses=[StubResponse(payload)])
    client._http_client = cast(httpx.AsyncClient, stub_client)

    def auth_headers(_endpoint: str, _body: str) -> dict[str, str]:
        return {"X-API-Key": "key"}

    monkeypatch.setattr(client, "_get_auth_headers", auth_headers)
    balances = await client.get_balance()
    assert math.isclose(balances["EUR"].free, 100.0, rel_tol=1e-9)
    assert math.isclose(balances["USD"].total, 55.0, rel_tol=1e-9)


@pytest.mark.asyncio
async def test_get_balance_filters_currency(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify get_balance filters by currency.

    Given: A connected client with multiple currencies,
    When: get_balance() is called with currency filter,
    Then: Only matching currency balance is returned.
    """
    client = WalutomatExchangeClient(api_key="key")
    payload: dict[str, Any] = {
        "success": True,
        "result": [
            {
                "currency": "EUR",
                "balanceAvailable": "100",
                "balanceReserved": "10",
                "balanceTotal": "110",
            },
            {
                "currency": "USD",
                "balanceAvailable": "50",
                "balanceReserved": "5",
                "balanceTotal": "55",
            },
        ],
    }
    stub_client = StubAsyncClient(get_responses=[StubResponse(payload)])
    client._http_client = cast(httpx.AsyncClient, stub_client)

    def auth_headers(_endpoint: str, _body: str) -> dict[str, str]:
        return {"X-API-Key": "key"}

    monkeypatch.setattr(client, "_get_auth_headers", auth_headers)
    balances = await client.get_balance(currency="EUR")
    assert list(balances) == ["EUR"]
    assert math.isclose(balances["EUR"].used, 10.0, rel_tol=1e-9)


@pytest.mark.asyncio
async def test_get_balance_requires_api_key_when_connected() -> None:
    """Verify get_balance requires API key when connected.

    Given: A connected client without API key,
    When: get_balance() is called,
    Then: RuntimeError is raised.
    """
    client = WalutomatExchangeClient()
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient())
    with pytest.raises(RuntimeError, match="provide api_key"):
        await client.get_balance()


@pytest.mark.asyncio
async def test_connect_cancellation_closes_client(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify a cancelled connect closes the HTTP client unwrapped.

    Given: A connect whose market-data fetch raises CancelledError,
    When: connect() is awaited,
    Then: The CancelledError propagates AS-IS (never wrapped into
    ConnectionError) and the HTTP client is closed — a cancelled
    executor start used to strand it because disconnect() was gated
    on ``_running``.
    """
    stub_client = StubAsyncClient()

    def client_factory(*_args: Any, **_kwargs: Any) -> StubAsyncClient:
        return stub_client

    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.httpx.AsyncClient",
        client_factory,
    )
    client = WalutomatExchangeClient()
    monkeypatch.setattr(
        client, "_fetch_market_data", AsyncMock(side_effect=asyncio.CancelledError())
    )
    with pytest.raises(asyncio.CancelledError):
        await client.connect()
    assert stub_client.closed is True
    assert client._http_client is None


@pytest.mark.asyncio
async def test_disconnect_closes_http_client_when_not_running() -> None:
    """Verify disconnect releases the HTTP client even when not running.

    Given: A non-running client that still holds an HTTP client (the
    state a cancelled connect leaves behind),
    When: disconnect() is called,
    Then: The client is closed and the slot cleared — ``__aenter__``
    failure cleanup depends on this.
    """
    client = WalutomatExchangeClient()
    stub_client = StubAsyncClient()
    client._http_client = cast(httpx.AsyncClient, stub_client)
    await client.disconnect()
    assert stub_client.closed is True
    assert client._http_client is None


@pytest.mark.asyncio
async def test_disconnect_without_running() -> None:
    """Verify disconnect is no-op when not running.

    Given: A client that is not running,
    When: disconnect() is called,
    Then: No error occurs.
    """
    client = WalutomatExchangeClient()
    await client.disconnect()


@pytest.mark.asyncio
async def test_disconnect_running_without_http_client() -> None:
    """Verify disconnect handles missing HTTP client.

    Given: A running client without HTTP client,
    When: disconnect() is called,
    Then: Running flag is cleared without error.
    """
    client = WalutomatExchangeClient()
    client._running = True
    await client.disconnect()


@pytest.mark.asyncio
async def test_subscribe_ticks_not_connected() -> None:
    """Verify subscribe_ticks requires connection.

    Given: An unconnected client,
    When: subscribe_ticks() is iterated,
    Then: RuntimeError is raised.
    """
    client = WalutomatExchangeClient()
    gen = client.subscribe_ticks(["EUR-PLN"])
    with pytest.raises(RuntimeError, match="Not connected"):
        await gen.__anext__()


@pytest.mark.asyncio
async def test_subscribe_ticks_wildcard_starts_polling(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify wildcard subscription reuses existing polling task.

    Given: A running client with active polling task,
    When: subscribe_ticks(['*']) is called,
    Then: Tickers from queue are yielded.
    """
    client = WalutomatExchangeClient()
    client._running = True
    monkeypatch.setattr(client, "get_supported_pairs", lambda: ["EUR-PLN"])

    async def _never() -> None:
        await asyncio.Event().wait()

    pending = asyncio.create_task(_never())
    client._polling_task = pending
    await client._tick_queue.put(
        TickerUpdate(
            symbol="EUR-PLN",
            bid=1.0,
            ask=1.1,
            last=1.05,
            volume=0.0,
            bid_qty=0.0,
            ask_qty=0.0,
            vwap=1.05,
            low=1.0,
            high=1.1,
            change=0.0,
            change_pct=0.0,
        )
    )
    gen = client.subscribe_ticks(["*"])
    ticker = await gen.__anext__()
    assert ticker.symbol == "EUR-PLN"
    pending.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await pending


@pytest.mark.asyncio
async def test_subscribe_candles_wildcard(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify wildcard candle subscription works.

    Given: A running client with candle in queue,
    When: subscribe_candles(['*']) is iterated,
    Then: CandleUpdate is yielded.
    """
    client = WalutomatExchangeClient()
    client._running = True
    monkeypatch.setattr(client, "get_supported_pairs", lambda: ["EUR-PLN"])

    async def _never() -> None:
        await asyncio.Event().wait()

    pending_poll = asyncio.create_task(_never())
    pending_candle = asyncio.create_task(_never())
    client._polling_task = pending_poll
    client._candle_builder_task = pending_candle
    now = datetime.now(UTC)
    await client._candle_queue.put(
        CandleUpdate(
            symbol="EUR-PLN",
            open=1.0,
            high=1.0,
            low=1.0,
            close=1.0,
            volume=0.0,
            vwap=1.0,
            trades=0,
            interval_begin=now,
            interval=1,
        )
    )
    gen = client.subscribe_candles(["*"])
    candle = await gen.__anext__()
    assert candle.symbol == "EUR-PLN"
    pending_poll.cancel()
    pending_candle.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await pending_poll
    with contextlib.suppress(asyncio.CancelledError):
        await pending_candle


@pytest.mark.asyncio
async def test_subscribe_instruments_bad_symbol(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify subscribe_instruments skips malformed symbols.

    Given: A running client with malformed symbol data,
    When: subscribe_instruments() is iterated,
    Then: Iteration stops without yielding.
    """
    client = WalutomatExchangeClient()
    client._running = True
    monkeypatch.setattr(client, "_fetch_market_data", AsyncMock(return_value={"BADFORMAT": None}))
    gen = client.subscribe_instruments()
    with pytest.raises(StopAsyncIteration):
        await gen.__anext__()


@pytest.mark.asyncio
async def test_connect_noop_when_running(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify connect is no-op when already running.

    Given: A running client,
    When: connect() is called,
    Then: No fetch occurs and HTTP client remains None.
    """
    client = WalutomatExchangeClient()
    client._running = True
    client._fetch_market_data = AsyncMock(side_effect=AssertionError("should not fetch"))
    await client.connect()
    assert client._http_client is None


@pytest.mark.asyncio
async def test_disconnect_cancels_tasks_and_closes() -> None:
    """Verify disconnect cancels tasks and closes client.

    Given: A running client with active tasks and HTTP client,
    When: disconnect() is called,
    Then: Tasks are cancelled and HTTP client is closed.
    """
    client = WalutomatExchangeClient()
    client._running = True
    real_sleep = asyncio.sleep
    client._polling_task = asyncio.create_task(real_sleep(10))
    client._candle_builder_task = asyncio.create_task(real_sleep(10))
    closed = {"called": False}

    class DummyHTTP:
        async def aclose(self) -> None:
            closed["called"] = True

    client._http_client = DummyHTTP()
    await client.disconnect()
    assert closed["called"]
    assert client._polling_task is None
    assert client._candle_builder_task is None
    assert client._http_client is None


@pytest.mark.asyncio
async def test_disconnect_drops_unpublished_tick_buffers() -> None:
    """Verify disconnect clears the tick buffers the builder left behind.

    Given: A running client holding ticks the candle builder never published,
    When: disconnect() is called,
    Then: The buffers are empty, so a later reconnect cannot seed its boundary
        cursor from ticks that predate the outage nor truncate them away at
        the first new boundary.
    """
    client = WalutomatExchangeClient()
    client._running = True
    client._tick_buffers["EUR-PLN"] = [(10.0, 4.10)]
    await client.disconnect()
    assert client._tick_buffers == {}


@pytest.mark.asyncio
async def test_polling_loop_skips_missing_symbol(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify polling loop handles missing requested symbols.

    Given: A running client requesting EUR-PLN and USD-PLN,
    When: Market data only has EUR-PLN,
    Then: Only EUR-PLN ticker is enqueued.
    """
    client = WalutomatExchangeClient()
    client._running = True
    pair = WalutomatMarketPair.model_validate(
        {
            "pair": "EUR_PLN",
            "bestOffers": {"bid_now": 4.3107, "ask_now": 4.3157, "forex_now": 4.3166},
        }
    )
    fetch_calls: list[dict[str, WalutomatMarketPair]] = []

    async def fake_fetch() -> dict[str, WalutomatMarketPair]:
        fetch_calls.append({"EUR_PLN": pair})
        client._running = False
        return {"EUR_PLN": pair}

    client._fetch_market_data = AsyncMock(side_effect=fake_fetch)
    real_sleep = asyncio.sleep

    async def fast_sleep(_seconds: float) -> None:
        await real_sleep(0)

    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.asyncio.sleep", fast_sleep
    )
    await client._polling_loop(["EUR-PLN", "USD-PLN"])
    ticker = await client._tick_queue.get()
    assert ticker.symbol == "EUR-PLN"
    assert "EUR-PLN" in client._tick_buffers


def test_handle_http_error_threshold_sets_backoff_without_stopping() -> None:
    """Verify threshold HTTP errors enter backoff without stopping.

    Given: A client with max_consecutive_errors=1,
    When: HTTP error occurs,
    Then: Backoff is scheduled and running remains True.
    """
    client = WalutomatExchangeClient()
    client._running = True
    client._max_consecutive_errors = 1
    client._handle_http_error(httpx.HTTPError("boom"))
    assert client._running is True
    assert client._backoff_attempts == 1
    assert client._backoff_until > 0.0


@pytest.mark.asyncio
async def test_polling_loop_logs_generic_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify polling loop handles generic errors.

    Given: A running client with error in fetch,
    When: Generic exception occurs,
    Then: Loop continues until stopped.
    """
    client = WalutomatExchangeClient()
    client._running = True
    client._fetch_market_data = AsyncMock(side_effect=ValueError("oops"))
    real_sleep = asyncio.sleep

    async def fast_sleep(_seconds: float) -> None:
        client._running = False
        await real_sleep(0)

    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.asyncio.sleep", fast_sleep
    )
    await client._polling_loop(["EUR-PLN"])
    assert client._running is False


@pytest.mark.asyncio
async def test_candle_builder_loop_emits_from_buffer(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify candle builder emits from buffer and clears it.

    Given: A running client with ticks in buffer,
    When: Time crosses minute boundary,
    Then: Candle is emitted and buffer is cleared.
    """
    client = WalutomatExchangeClient()
    client._running = True
    client._tick_buffers = {"EUR-PLN": [(70.0, 4.0), (118.0, 4.2)]}
    real_sleep = asyncio.sleep

    async def fast_sleep(_seconds: float) -> None:
        await real_sleep(0)

    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.asyncio.sleep", fast_sleep
    )
    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.time.time",
        lambda: 120.0,
    )
    task = asyncio.create_task(client._candle_builder_loop())
    candle = await asyncio.wait_for(client._candle_queue.get(), timeout=0.1)
    client._running = False
    with contextlib.suppress(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=0.1)
    assert candle.symbol == "EUR-PLN"
    assert candle.open == pytest.approx(4.0)
    assert client._tick_buffers["EUR-PLN"] == []


@pytest.mark.asyncio
async def test_subscribe_ticks_timeout_exits(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify subscribe_ticks handles timeout gracefully.

    Given: A running client with timeout on queue get,
    When: TimeoutError occurs and running is False,
    Then: Iteration stops.
    """
    client = WalutomatExchangeClient()
    client._running = True

    async def fake_get() -> TickerUpdate:
        client._running = False
        raise TimeoutError()

    client._tick_queue.get = fake_get
    gen = client.subscribe_ticks(["EUR-PLN"])
    with pytest.raises(StopAsyncIteration):
        await gen.__anext__()


@pytest.mark.asyncio
async def test_subscribe_candles_handles_timeout_and_cancel() -> None:
    """Verify subscribe_candles handles timeout and cancel.

    Given: A running client with timeout then cancel on queue,
    When: Iteration occurs,
    Then: CancelledError propagates after timeout retry.
    """
    client = WalutomatExchangeClient()
    client._running = True
    client._polling_task = cast(Any, SimpleNamespace(done=lambda: False))
    client._candle_builder_task = cast(Any, SimpleNamespace(done=lambda: False))
    client._candle_queue.get = AsyncMock(side_effect=[TimeoutError(), asyncio.CancelledError()])
    gen = client.subscribe_candles(["EUR-PLN"])
    with pytest.raises(asyncio.CancelledError):
        await gen.__anext__()


@pytest.mark.asyncio
async def test_subscribe_candles_starts_tasks(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify subscribe_candles starts polling and builder tasks.

    Given: A running client without active tasks,
    When: subscribe_candles() is called,
    Then: Polling and candle builder tasks are started.
    """
    client = WalutomatExchangeClient()
    client._running = True
    poll_started = asyncio.Event()
    builder_started = asyncio.Event()

    async def fake_polling(_symbols: list[str]) -> None:
        poll_started.set()

    async def fake_builder() -> None:
        builder_started.set()

    monkeypatch.setattr(client, "_polling_loop", fake_polling)
    monkeypatch.setattr(client, "_candle_builder_loop", fake_builder)
    monkeypatch.setattr(client, "get_supported_pairs", lambda: ["EUR-PLN"])
    gen = client.subscribe_candles(["*"])

    async def _consume_next() -> CandleUpdate:
        return await gen.__anext__()

    next_candle: asyncio.Task[CandleUpdate] = asyncio.create_task(_consume_next())
    await asyncio.wait_for(poll_started.wait(), timeout=0.1)
    await asyncio.wait_for(builder_started.wait(), timeout=0.1)
    await client._candle_queue.put(
        CandleUpdate(
            symbol="EUR-PLN",
            open=1.0,
            high=1.0,
            low=1.0,
            close=1.0,
            volume=0.0,
            vwap=1.0,
            trades=1,
            interval_begin=datetime.now(UTC),
            interval=1,
        )
    )
    candle = await next_candle
    assert candle.symbol == "EUR-PLN"
    client._running = False
    with pytest.raises(StopAsyncIteration):
        await gen.__anext__()


@pytest.mark.asyncio
async def test_subscribe_instruments_propagates_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify subscribe_instruments propagates errors.

    Given: A running client with fetch error,
    When: subscribe_instruments() is iterated,
    Then: ValueError is propagated.
    """
    client = WalutomatExchangeClient()
    client._running = True
    monkeypatch.setattr(client, "_fetch_market_data", AsyncMock(side_effect=ValueError("boom")))
    gen = client.subscribe_instruments()
    with pytest.raises(ValueError):
        await gen.__anext__()


@pytest.mark.asyncio
@pytest.mark.parametrize("duplicate", [False, True])
async def test_create_order_failure_raises(
    monkeypatch: pytest.MonkeyPatch, duplicate: bool
) -> None:
    """Classify a documented business refusal even when it is a replay.

    Given: An HTTP 200 response reporting insufficient funds.
    When: The client interprets a first or replayed refusal.
    Then: A definitive error carries the refusal code after one POST.
    """
    client = WalutomatExchangeClient(
        api_key="key",
        private_key_data=_generate_private_key_pem(),
    )
    stub_client = StubAsyncClient(
        post_responses=[
            StubResponse(
                {
                    "success": False,
                    "duplicate": duplicate,
                    "errors": [{"key": "INSUFFICIENT_FUNDS", "description": "Insufficient funds"}],
                }
            )
        ]
    )
    client._http_client = cast(httpx.AsyncClient, stub_client)
    monkeypatch.setattr(client, "_get_auth_headers", lambda *_args, **_kwargs: {"X-API-Key": "key"})
    request = ExchangeOrderRequest(
        symbol="EUR-PLN",
        side=OrderSideEnum.BUY,
        type=ExchangeOrderTypeEnum.LIMIT,
        amount=1.0,
        client_order_id="coid-create-order-failure-raises",
        price=4.2,
    )
    with pytest.raises(
        RuntimeError, match="ExchangeOrderSnapshot creation failed: INSUFFICIENT_FUNDS"
    ) as error:
        await client.create_order(request)
    assert type(error.value) is RuntimeError
    assert len(stub_client.post_calls) == 1


@pytest.mark.asyncio
async def test_cancel_order_not_connected() -> None:
    """Verify cancel_order requires connection.

    Given: An unconnected client with credentials,
    When: cancel_order() is called,
    Then: RuntimeError is raised.
    """
    client = WalutomatExchangeClient(api_key="key", private_key_data=_generate_private_key_pem())
    with pytest.raises(RuntimeError, match="Not connected"):
        await client.cancel_order("abc")


@pytest.mark.asyncio
async def test_cancel_order_failure_response(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify cancel_order raises on API failure.

    Given: A connected client with API returning failure,
    When: cancel_order() is called,
    Then: RuntimeError is raised.
    """
    client = WalutomatExchangeClient(
        api_key="key",
        private_key_data=_generate_private_key_pem(),
    )
    stub_client = StubAsyncClient(post_responses=[StubResponse({"success": False})])
    client._http_client = cast(httpx.AsyncClient, stub_client)
    monkeypatch.setattr(client, "_get_auth_headers", lambda *_args, **_kwargs: {"X-API-Key": "key"})
    with pytest.raises(RuntimeError, match="cancellation failed"):
        await client.cancel_order("abc")


@pytest.mark.asyncio
async def test_get_order_requires_auth() -> None:
    """Verify get_order requires authentication.

    Given: A connected client without credentials,
    When: get_order() is called,
    Then: RuntimeError is raised.
    """
    client = WalutomatExchangeClient()
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient())
    with pytest.raises(RuntimeError, match="Trading requires authentication"):
        await client.get_order("abc")


@pytest.mark.asyncio
async def test_get_orders_filters_and_requires_auth(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify get_orders filters by symbol and status.

    Given: A connected client with multiple orders,
    When: get_orders() is called with symbol and status filters,
    Then: Filtered orders are returned.
    """
    client = WalutomatExchangeClient(api_key="key", private_key_data=_generate_private_key_pem())
    stub_client = StubAsyncClient(
        get_responses=[
            StubResponse(
                {
                    "success": True,
                    "result": [
                        {
                            "orderId": "1",
                            "currencyPair": "EURPLN",
                            "buySell": "BUY",
                            "volume": "1",
                            "limitPrice": "1.1",
                            "status": "ACTIVE",
                            "boughtAmount": "0",
                        },
                        {
                            "orderId": "2",
                            "currencyPair": "USDPLN",
                            "buySell": "SELL",
                            "volume": "2",
                            "limitPrice": "2.2",
                            "status": "CLOSED",
                            "boughtAmount": "1",
                        },
                    ],
                }
            )
        ]
    )
    client._http_client = cast(httpx.AsyncClient, stub_client)
    monkeypatch.setattr(client, "_get_auth_headers", lambda *_args, **_kwargs: {"X-API-Key": "key"})
    orders = await client.get_orders(symbol="EUR-PLN", status=ExchangeOrderStatusEnum.OPEN)
    assert len(orders) == 1
    assert orders[0].symbol == "EUR-PLN"


@pytest.mark.asyncio
async def test_get_orders_failure_response(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify get_orders raises on API failure.

    Given: A connected client with API returning failure,
    When: get_orders() is called,
    Then: RuntimeError is raised.
    """
    client = WalutomatExchangeClient(api_key="key", private_key_data=_generate_private_key_pem())
    stub_client = StubAsyncClient(get_responses=[StubResponse({"success": False})])
    client._http_client = cast(httpx.AsyncClient, stub_client)
    monkeypatch.setattr(client, "_get_auth_headers", lambda *_args, **_kwargs: {"X-API-Key": "key"})
    with pytest.raises(RuntimeError, match="Failed to fetch orders"):
        await client.get_orders()


@pytest.mark.asyncio
async def test_get_balance_requires_connection_and_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify get_balance connection requirement and failure handling.

    Given: An unconnected client then connected with failure,
    When: get_balance() is called,
    Then: RuntimeError is raised for both cases.
    """
    client = WalutomatExchangeClient(api_key="key")
    with pytest.raises(RuntimeError, match="Not connected"):
        await client.get_balance()
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient())
    monkeypatch.setattr(client, "_get_auth_headers", lambda *_args, **_kwargs: {"X-API-Key": "key"})
    failing_client = StubAsyncClient(get_responses=[StubResponse({"success": False})])
    client._http_client = cast(httpx.AsyncClient, failing_client)
    with pytest.raises(RuntimeError, match="Failed to fetch balances"):
        await client.get_balance()


@pytest.mark.asyncio
async def test_get_ticker_requires_connection() -> None:
    """Verify get_ticker requires connection.

    Given: An unconnected client,
    When: get_ticker() is called,
    Then: RuntimeError is raised.
    """
    client = WalutomatExchangeClient()
    with pytest.raises(RuntimeError, match="Not connected"):
        await client.get_ticker("EUR/PLN")


@pytest.mark.asyncio
async def test_disconnect_cancels_candle_builder_task() -> None:
    """Verify disconnect cancels candle builder task.

    Given: A running client with candle builder task,
    When: disconnect() is called,
    Then: Candle builder task is cancelled.
    """
    client = WalutomatExchangeClient()
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient())
    client._running = True
    cancelled = False

    async def fake_builder() -> None:
        nonlocal cancelled
        try:
            await asyncio.sleep(100)
        except asyncio.CancelledError:
            cancelled = True
            raise

    client._candle_builder_task = asyncio.create_task(fake_builder())
    await asyncio.sleep(0.01)
    await client.disconnect()
    assert cancelled or client._candle_builder_task is None


@pytest.mark.asyncio
async def test_polling_loop_adds_to_new_tick_buffer(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify polling loop creates tick buffer for new symbols.

    Given: A running client with empty tick buffers,
    When: Market data is fetched,
    Then: New buffer entry is created for the symbol.
    """
    client = WalutomatExchangeClient(polling_interval=0.01)
    market_data = [
        {
            "pair": "EUR_PLN",
            "bestOffers": {
                "bid_now": 4.3107,
                "ask_now": 4.3157,
                "forex_now": 4.3166,
            },
        }
    ]
    call_count = 0

    class LimitedStubClient:
        async def get(self, url: str, **kwargs: Any) -> StubResponse:
            nonlocal call_count
            call_count += 1
            if call_count > 1:
                client._running = False
            return StubResponse(market_data)

        async def aclose(self) -> None:
            """No-op async close for test stub."""
            pass

    client._http_client = cast(httpx.AsyncClient, LimitedStubClient())
    client._running = True
    client._tick_buffers.clear()
    await client._polling_loop(["EUR-PLN"])
    assert "EUR-PLN" in client._tick_buffers
    assert len(client._tick_buffers["EUR-PLN"]) > 0


def test_polling_loop_http_error_max_consecutive_sets_backoff() -> None:
    """Verify max consecutive HTTP errors set backoff.

    Given: A client with max_consecutive_errors=2,
    When: Two consecutive HTTP errors occur,
    Then: Running stays True and the first backoff attempt is recorded.
    """
    client = WalutomatExchangeClient(polling_interval=0.01)
    client._max_consecutive_errors = 2
    client._running = True
    client._handle_http_error(httpx.HTTPError("Connection failed"))
    client._handle_http_error(httpx.HTTPError("Connection failed"))
    assert client._running is True
    assert client._consecutive_error_count == 2
    assert client._backoff_attempts == 1


def test_handle_http_error_in_flight_retry_logs_warning_not_error(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """In-flight retry (n/max where n < max) logs WARNING, not ERROR.

    Given: A client with max_consecutive_errors=5 and zero prior errors,
    When: _handle_http_error is called once with an httpx.HTTPError,
    Then: The error counter increments to 1, the client keeps polling,
        the log records a WARNING with 'will retry', and no ERROR
        record is emitted. Per the
        clean-signal-log rule, ERROR is reserved for terminal retry
        exhaustion so the operator-actionable signal stays meaningful.
    """
    client = WalutomatExchangeClient(polling_interval=0.01)
    client._max_consecutive_errors = 5
    sink_id = logger.add(caplog.handler, format="{message}", level="DEBUG")
    try:
        with caplog.at_level("DEBUG"):
            client._handle_http_error(httpx.HTTPError("connect timeout"))
    finally:
        logger.remove(sink_id)
    assert client._consecutive_error_count == 1
    warning_records = [r for r in caplog.records if r.levelname == "WARNING"]
    error_records = [r for r in caplog.records if r.levelname == "ERROR"]
    assert any(
        "will retry" in r.message for r in warning_records
    ), f"expected WARNING with 'will retry', got {[r.message for r in warning_records]}"
    assert (
        not error_records
    ), f"in-flight retry must not log ERROR, got {[r.message for r in error_records]}"


def test_handle_http_error_below_threshold_sets_no_backoff() -> None:
    """Below-threshold HTTP errors do not enter backoff.

    Given: A client below its max consecutive error threshold,
    When: _handle_http_error is called,
    Then: No backoff is scheduled.
    """
    client = WalutomatExchangeClient()
    client._max_consecutive_errors = 5
    client._handle_http_error(httpx.HTTPError("timeout"))
    assert client._consecutive_error_count == 1
    assert client._backoff_attempts == 0
    assert client._backoff_until == pytest.approx(0.0)


@pytest.mark.asyncio
async def test_handle_http_error_at_threshold_sets_backoff_60s(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Threshold HTTP errors schedule the first 60s backoff.

    Given: A client at the first threshold and a wakeup event already set,
    When: _handle_http_error is called,
    Then: Backoff is set for 60 seconds and the wakeup event is cleared.
    """
    client = WalutomatExchangeClient()
    client._running = True
    client._max_consecutive_errors = 1
    client._backoff_wakeup_event = asyncio.Event()
    client._backoff_wakeup_event.set()
    monkeypatch.setattr(walutomat_mod.time, "monotonic", lambda: 1000.0)
    client._handle_http_error(httpx.HTTPError("timeout"))
    assert client._running is True
    assert client._backoff_attempts == 1
    assert client._backoff_until == pytest.approx(1060.0)
    assert not client._backoff_wakeup_event.is_set()


def test_handle_http_error_grows_backoff_exponentially_capped_at_1800s(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """HTTP error backoff grows exponentially up to the cap.

    Given: A client whose error threshold is one,
    When: Multiple threshold errors are handled,
    Then: Backoff reaches the 1800 second cap.
    """
    client = WalutomatExchangeClient()
    client._max_consecutive_errors = 1
    monkeypatch.setattr(walutomat_mod.time, "monotonic", lambda: 1000.0)
    for _ in range(6):
        client._handle_http_error(httpx.HTTPError("timeout"))
    assert client._backoff_attempts == 6
    assert client._backoff_until == pytest.approx(2800.0)


def test_handle_http_error_never_sets_running_false() -> None:
    """HTTP errors never stop the polling client.

    Given: A running client at its error threshold,
    When: _handle_http_error is called,
    Then: _running remains True.
    """
    client = WalutomatExchangeClient()
    client._running = True
    client._max_consecutive_errors = 1
    client._handle_http_error(httpx.HTTPError("timeout"))
    assert client._running is True


def test_handle_http_error_keeps_running_control_on_client_state() -> None:
    """HTTP error handling does not expose a loop-control return value.

    Given: A client below and at its threshold,
    When: _handle_http_error is called repeatedly,
    Then: The client remains running and records backoff state.
    """
    client = WalutomatExchangeClient()
    client._max_consecutive_errors = 2
    client._running = True
    client._handle_http_error(httpx.HTTPError("timeout"))
    client._handle_http_error(httpx.HTTPError("timeout"))
    assert client._running is True
    assert client._backoff_attempts == 1


@pytest.mark.asyncio
async def test_polling_loop_wakeup_event_breaks_sleep_early() -> None:
    """The polling loop can be woken while in HTTP backoff.

    Given: A running client in backoff,
    When: The wakeup event is set,
    Then: Backoff clears and polling resumes immediately.
    """
    client = WalutomatExchangeClient(polling_interval=0.0)
    client._running = True
    client._consecutive_error_count = 5
    client._backoff_attempts = 1
    client._backoff_until = walutomat_mod.time.monotonic() + 60.0
    pair = WalutomatMarketPair.model_validate(
        {
            "pair": "EUR_PLN",
            "bestOffers": {"bid_now": 4.3107, "ask_now": 4.3157, "forex_now": 4.3166},
        }
    )

    async def fake_fetch() -> dict[str, WalutomatMarketPair]:
        client._running = False
        return {"EUR_PLN": pair}

    client._fetch_market_data = AsyncMock(side_effect=fake_fetch)
    task = asyncio.create_task(client._polling_loop(["EUR-PLN"]))
    while client._backoff_wakeup_event is None:
        await asyncio.sleep(0)
    client._backoff_wakeup_event.set()
    await asyncio.wait_for(task, timeout=0.5)
    assert client._backoff_until == pytest.approx(0.0)
    assert client._backoff_attempts == 0
    assert client._consecutive_error_count == 0
    ticker = await client._tick_queue.get()
    assert ticker.symbol == "EUR-PLN"


@pytest.mark.asyncio
async def test_polling_loop_sleeps_during_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    """The polling loop honors scheduled backoff before polling.

    Given: A running client in backoff,
    When: The backoff sleep completes,
    Then: Polling resumes and backoff state is cleared.
    """
    client = WalutomatExchangeClient(polling_interval=0.0)
    client._running = True
    client._consecutive_error_count = 5
    client._backoff_attempts = 1
    client._backoff_until = walutomat_mod.time.monotonic() + 60.0
    pair = WalutomatMarketPair.model_validate(
        {
            "pair": "EUR_PLN",
            "bestOffers": {"bid_now": 4.3107, "ask_now": 4.3157, "forex_now": 4.3166},
        }
    )
    real_sleep = asyncio.sleep

    async def fast_sleep(_seconds: float) -> None:
        await real_sleep(0)

    async def fake_fetch() -> dict[str, WalutomatMarketPair]:
        client._running = False
        return {"EUR_PLN": pair}

    monkeypatch.setattr(walutomat_mod.asyncio, "sleep", fast_sleep)
    client._fetch_market_data = AsyncMock(side_effect=fake_fetch)
    await client._polling_loop(["EUR-PLN"])
    assert client._backoff_until == pytest.approx(0.0)
    assert client._backoff_attempts == 0
    assert client._consecutive_error_count == 0


@pytest.mark.asyncio
async def test_polling_loop_cancellation_during_backoff_does_not_leak_tasks() -> None:
    """Backoff child tasks are cancelled when the polling loop is cancelled.

    Given: A polling loop suspended in backoff,
    When: The polling task is cancelled,
    Then: Cancellation propagates without leaving the tracked backoff wait active.
    """
    client = WalutomatExchangeClient(polling_interval=0.0)
    client._running = True
    client._backoff_until = walutomat_mod.time.monotonic() + 60.0
    task = asyncio.create_task(client._polling_loop(["EUR-PLN"]))
    while client._backoff_wakeup_event is None:
        await asyncio.sleep(0)
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task
    assert task.done()


@pytest.mark.asyncio
async def test_successful_poll_after_backoff_resets_consecutive_and_attempt_counters() -> None:
    """Successful polling clears error and backoff counters.

    Given: A client with stale error and backoff counters,
    When: The next poll succeeds,
    Then: Consecutive error count and backoff attempts reset to zero.
    """
    client = WalutomatExchangeClient(polling_interval=0.0)
    client._running = True
    client._consecutive_error_count = 3
    client._backoff_attempts = 2
    pair = WalutomatMarketPair.model_validate(
        {
            "pair": "EUR_PLN",
            "bestOffers": {"bid_now": 4.3107, "ask_now": 4.3157, "forex_now": 4.3166},
        }
    )

    async def fake_fetch() -> dict[str, WalutomatMarketPair]:
        client._running = False
        return {"EUR_PLN": pair}

    client._fetch_market_data = AsyncMock(side_effect=fake_fetch)
    await client._polling_loop(["EUR-PLN"])
    assert client._consecutive_error_count == 0
    assert client._backoff_attempts == 0


@pytest.mark.asyncio
async def test_polling_loop_handles_http_error_without_breaking() -> None:
    """HTTP errors are handled without breaking the polling loop.

    Given: A running client whose first poll raises HTTPError and second poll succeeds,
    When: The polling loop runs,
    Then: The loop calls the HTTP error handler and continues to the successful poll.
    """
    client = WalutomatExchangeClient(polling_interval=0.0)
    client._running = True
    client._max_consecutive_errors = 5
    pair = WalutomatMarketPair.model_validate(
        {
            "pair": "EUR_PLN",
            "bestOffers": {"bid_now": 4.3107, "ask_now": 4.3157, "forex_now": 4.3166},
        }
    )
    calls = 0

    async def fake_fetch() -> dict[str, WalutomatMarketPair]:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise httpx.HTTPError("timeout")
        client._running = False
        return {"EUR_PLN": pair}

    client._fetch_market_data = AsyncMock(side_effect=fake_fetch)
    await client._polling_loop(["EUR-PLN"])
    assert calls == 2
    assert client._consecutive_error_count == 0


@pytest.mark.asyncio
async def test_candle_builder_loop_no_ticks_in_window(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify candle builder handles empty tick window.

    Given: A running client with empty tick buffer,
    When: Candle builder loop runs,
    Then: No candle is emitted.
    """
    client = WalutomatExchangeClient()
    client._running = True
    client._tick_buffers["EUR-PLN"] = []
    iteration = 0
    _real_sleep = asyncio.sleep

    async def fake_sleep(seconds: float) -> None:
        nonlocal iteration
        iteration += 1
        if iteration >= 2:
            client._running = False
        await _real_sleep(0.01)

    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.asyncio.sleep",
        fake_sleep,
    )
    await client._candle_builder_loop()
    assert client._candle_queue.empty()


@pytest.mark.asyncio
async def test_subscribe_candles_restarts_done_builder_task(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify subscribe_candles restarts completed builder task.

    Given: A running client with completed builder task,
    When: subscribe_candles() is called,
    Then: New builder task is created.
    """
    client = WalutomatExchangeClient(polling_interval=0.01)
    market_data = [
        {
            "pair": "EUR_PLN",
            "bestOffers": {"bid_now": 4.3107, "ask_now": 4.3157, "forex_now": 4.3166},
        }
    ]
    stub_client = StubAsyncClient(get_responses=[StubResponse(market_data)])
    client._http_client = cast(httpx.AsyncClient, stub_client)
    client._running = True
    task_created = False
    original_create_task = asyncio.create_task

    def tracking_create_task(coro: Any, **kwargs: Any) -> asyncio.Task[Any]:
        nonlocal task_created
        task_created = True
        return original_create_task(coro, **kwargs)

    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.walutomat.asyncio.create_task",
        tracking_create_task,
    )
    done_task: asyncio.Task[None] = original_create_task(asyncio.sleep(0))
    await done_task
    client._candle_builder_task = done_task

    async def stop_after_brief() -> None:
        await asyncio.sleep(0.05)
        client._running = False

    original_create_task(stop_after_brief())
    async for _ in client.subscribe_candles(["EUR-PLN"]):
        break
    assert task_created


@pytest.mark.asyncio
async def test_place_order_with_limit_price(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify create_order includes limitPrice in request.

    Given: A connected client with credentials,
    When: create_order() is called with price,
    Then: Request body includes limitPrice parameter.
    """
    pem = _generate_private_key_pem()
    client = WalutomatExchangeClient(api_key="testkey", private_key_data=pem)
    order_response = {
        "success": True,
        "result": {
            "orderId": "ord-123",
            "submitId": "submit-1",
            "currencyPair": "EURPLN",
            "buySell": "BUY",
            "volume": "100.00",
            "limitPrice": "4.5000",
            "status": "ACTIVE",
            "boughtAmount": "0",
        },
    }
    stub_client = StubAsyncClient(post_responses=[StubResponse(order_response)])
    client._http_client = cast(httpx.AsyncClient, stub_client)
    captured_body: str | None = None

    def capture_headers(endpoint: str, body: str) -> dict[str, str]:
        nonlocal captured_body
        captured_body = body
        return {"X-API-Key": "key"}

    monkeypatch.setattr(client, "_get_auth_headers", capture_headers)
    request = ExchangeOrderRequest(
        symbol="EUR/PLN",
        side=OrderSideEnum.BUY,
        type=ExchangeOrderTypeEnum.LIMIT,
        amount=100.0,
        client_order_id="coid-place-order-with-limit-price",
        price=4.5000,
    )
    await client.create_order(request)
    assert captured_body is not None
    assert "limitPrice=4.5000" in captured_body


@pytest.mark.asyncio
async def test_cancel_order_requires_connection() -> None:
    """Verify cancel_order requires connection.

    Given: An unconnected client with credentials,
    When: cancel_order() is called,
    Then: RuntimeError is raised.
    """
    pem = _generate_private_key_pem()
    client = WalutomatExchangeClient(api_key="testkey", private_key_data=pem)
    with pytest.raises(RuntimeError, match="Not connected"):
        await client.cancel_order("ord-123", "EUR/PLN")


@pytest.mark.asyncio
async def test_get_order_requires_connection() -> None:
    """Verify get_order requires connection.

    Given: An unconnected client with credentials,
    When: get_order() is called,
    Then: RuntimeError is raised.
    """
    pem = _generate_private_key_pem()
    client = WalutomatExchangeClient(api_key="testkey", private_key_data=pem)
    with pytest.raises(RuntimeError, match="Not connected"):
        await client.get_order("ord-123")


@pytest.mark.asyncio
async def test_get_order_requires_api_key() -> None:
    """Verify get_order requires API key.

    Given: A connected client without API key,
    When: get_order() is called,
    Then: RuntimeError is raised.
    """
    client = WalutomatExchangeClient()
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient())
    with pytest.raises(RuntimeError, match="Trading requires authentication"):
        await client.get_order("ord-123")


@pytest.mark.asyncio
async def test_get_orders_filters_by_symbol_and_status(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify get_orders filters by symbol.

    Given: A connected client with orders for multiple symbols,
    When: get_orders() is called with symbol filter,
    Then: Only orders for matching symbol are returned.
    """
    pem = _generate_private_key_pem()
    client = WalutomatExchangeClient(api_key="testkey", private_key_data=pem)
    orders_response = {
        "success": True,
        "result": [
            {
                "orderId": "ord-1",
                "submitId": "sub-1",
                "currencyPair": "EURPLN",
                "buySell": "BUY",
                "volume": "100",
                "limitPrice": "4.5",
                "status": "ACTIVE",
                "boughtAmount": "0",
            },
            {
                "orderId": "ord-2",
                "submitId": "sub-2",
                "currencyPair": "USDPLN",
                "buySell": "SELL",
                "volume": "200",
                "limitPrice": "4.0",
                "status": "ACTIVE",
                "boughtAmount": "0",
            },
        ],
    }
    stub_client = StubAsyncClient(get_responses=[StubResponse(orders_response)])
    client._http_client = cast(httpx.AsyncClient, stub_client)
    monkeypatch.setattr(client, "_get_auth_headers", lambda *_args, **_kwargs: {"X-API-Key": "key"})
    orders = await client.get_orders(symbol="EUR-PLN")
    assert len(orders) == 1
    assert orders[0].symbol == "EUR-PLN"


@pytest.mark.asyncio
async def test_get_orders_applies_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify get_orders applies limit parameter.

    Given: A connected client with 10 orders,
    When: get_orders() is called with limit=3,
    Then: Only 3 orders are returned.
    """
    pem = _generate_private_key_pem()
    client = WalutomatExchangeClient(api_key="testkey", private_key_data=pem)
    orders_response = {
        "success": True,
        "result": [
            {
                "orderId": f"ord-{i}",
                "submitId": f"sub-{i}",
                "currencyPair": "EURPLN",
                "buySell": "BUY",
                "volume": "100",
                "limitPrice": "4.5",
                "status": "ACTIVE",
                "boughtAmount": "0",
            }
            for i in range(10)
        ],
    }
    stub_client = StubAsyncClient(get_responses=[StubResponse(orders_response)])
    client._http_client = cast(httpx.AsyncClient, stub_client)
    monkeypatch.setattr(client, "_get_auth_headers", lambda *_args, **_kwargs: {"X-API-Key": "key"})
    orders = await client.get_orders(limit=3)
    assert len(orders) == 3


def generate_test_rsa_key() -> bytes:
    """Generate a test RSA private key in PEM format."""
    private_key = rsa.generate_private_key(
        public_exponent=65537,
        key_size=2048,
    )
    return private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


class TestWalutomatLiveFixtures:
    """Verify order lifecycle using real Walutomat API responses captured from EUR-PLN.

    Each mock dict mirrors an actual REST API return value recorded during
    live integration tests.  The tests confirm that ``_parse_walutomat_order``
    (via ``create_order`` / ``cancel_order`` / ``get_order``) produces the
    correct ``ExchangeOrderSnapshot`` fields.

    Walutomat specifics:
    - create_order returns minimal ``{"success": true, "result": {"orderId": "..."}}``
      and the client constructs a PENDING snapshot from request data
    - cancel_order and get_order return full order details parsed via
      ``_parse_walutomat_order``
    - P2P matching only, all orders are LIMIT
    - Side-aware fill fields: boughtAmount (BUY) / soldAmount (SELL)
    """

    @pytest.fixture
    def client(self) -> WalutomatExchangeClient:
        """Provide an authenticated WalutomatExchangeClient for order tests."""
        return WalutomatExchangeClient(
            api_key="live-key",
            private_key_data=_generate_private_key_pem(),
        )

    @staticmethod
    def _auth_headers(_endpoint: str, _body: str) -> dict[str, str]:
        """Bypass real signature generation for tests."""
        return {"X-API-Key": "live-key"}

    @pytest.mark.asyncio
    async def test_passive_buy_create(
        self, client: WalutomatExchangeClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Passive limit buy returns PENDING snapshot from request data.

        Given: A limit buy at 4.2500 PLN/EUR (well below market).
        When: create_order is called.
        Then: Snapshot has status=PENDING, filled=0, id from API response.
        """
        api_response = {
            "success": True,
            "result": {"orderId": "d10da06a-7d6f-40a9-952c-2a88396a136e"},
        }
        stub = StubAsyncClient(post_responses=[StubResponse(api_response)])
        client._http_client = cast(httpx.AsyncClient, stub)
        monkeypatch.setattr(client, "_get_auth_headers", self._auth_headers)
        monkeypatch.setattr(client, "_log_order_to_db", AsyncMock(return_value=None))
        request = ExchangeOrderRequest(
            symbol="EUR-PLN",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=1.0,
            price=4.0613,
            client_order_id="test-pass-buy-1775398174",
        )
        snap = await client.create_order(request)
        assert snap.id == "d10da06a-7d6f-40a9-952c-2a88396a136e"
        assert snap.client_order_id == "test-pass-buy-1775398174"
        assert snap.symbol == "EUR-PLN"
        assert snap.side == OrderSideEnum.BUY
        assert snap.type == ExchangeOrderTypeEnum.LIMIT
        assert snap.amount == pytest.approx(1.0)
        assert snap.price == pytest.approx(4.0613)
        assert snap.status == ExchangeOrderStatusEnum.PENDING
        assert snap.filled == pytest.approx(0.0)
        assert snap.remaining == pytest.approx(1.0)

    @pytest.mark.asyncio
    async def test_passive_buy_fetch(
        self, client: WalutomatExchangeClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Fetch passive buy returns OPEN (ACTIVE) snapshot with zero fill.

        Given: Order was placed as passive limit buy, still resting.
        When: get_order is called.
        Then: Snapshot has status=OPEN, filled=0, boughtAmount=0.
        """
        api_response: dict[str, Any] = {
            "success": True,
            "result": [
                {
                    "orderId": "d10da06a-7d6f-40a9-952c-2a88396a136e",
                    "submitId": "test-pass-buy-1775398174",
                    "currencyPair": "EURPLN",
                    "buySell": "BUY",
                    "volume": "1.00",
                    "limitPrice": "4.0613",
                    "status": "ACTIVE",
                    "completion": 0,
                    "boughtAmount": "0.00",
                    "soldAmount": "0.00",
                    "commissionAmount": "0",
                    "commissionCurrency": "EUR",
                },
            ],
        }
        stub = StubAsyncClient(get_responses=[StubResponse(api_response)])
        client._http_client = cast(httpx.AsyncClient, stub)
        monkeypatch.setattr(client, "_get_auth_headers", self._auth_headers)
        snap = await client.get_order("d10da06a-7d6f-40a9-952c-2a88396a136e")
        assert snap.id == "d10da06a-7d6f-40a9-952c-2a88396a136e"
        assert snap.client_order_id == "test-pass-buy-1775398174"
        assert snap.symbol == "EUR-PLN"
        assert snap.side == OrderSideEnum.BUY
        assert snap.status == ExchangeOrderStatusEnum.OPEN
        assert snap.filled == pytest.approx(0.0)
        assert snap.remaining == pytest.approx(1.0)
        assert snap.fee is None

    @pytest.mark.asyncio
    async def test_passive_buy_cancel(
        self, client: WalutomatExchangeClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Cancel of passive buy returns CANCELED snapshot with zero fill.

        Given: Order is still resting (no fills).
        When: cancel_order is called.
        Then: Snapshot has status=CANCELED (completion=0, not ACTIVE).
        """
        api_response: dict[str, Any] = {
            "success": True,
            "result": {
                "orderId": "d10da06a-7d6f-40a9-952c-2a88396a136e",
                "submitId": "test-pass-buy-1775398174",
                "currencyPair": "EURPLN",
                "buySell": "BUY",
                "volume": "1.00",
                "limitPrice": "4.0613",
                "status": "CLOSED",
                "completion": 0,
                "boughtAmount": "0.00",
                "soldAmount": "0.00",
                "commissionAmount": "0",
                "commissionCurrency": "EUR",
            },
        }
        stub = StubAsyncClient(post_responses=[StubResponse(api_response)])
        client._http_client = cast(httpx.AsyncClient, stub)
        monkeypatch.setattr(client, "_get_auth_headers", self._auth_headers)
        snap = await client.cancel_order("d10da06a-7d6f-40a9-952c-2a88396a136e")
        assert snap.id == "d10da06a-7d6f-40a9-952c-2a88396a136e"
        assert snap.status == ExchangeOrderStatusEnum.CANCELED
        assert snap.side == OrderSideEnum.BUY
        assert snap.filled == pytest.approx(0.0)
        assert snap.remaining == pytest.approx(1.0)
        assert snap.fee is None

    @pytest.mark.asyncio
    async def test_passive_sell_create(
        self, client: WalutomatExchangeClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Passive limit sell returns PENDING snapshot.

        Given: A limit sell at 4.3500 PLN/EUR (well above market).
        When: create_order is called.
        Then: Snapshot has status=PENDING, side=SELL.
        """
        api_response = {
            "success": True,
            "result": {"orderId": "2977d227-9712-4077-8df2-58ae761ee86d"},
        }
        stub = StubAsyncClient(post_responses=[StubResponse(api_response)])
        client._http_client = cast(httpx.AsyncClient, stub)
        monkeypatch.setattr(client, "_get_auth_headers", self._auth_headers)
        monkeypatch.setattr(client, "_log_order_to_db", AsyncMock(return_value=None))
        request = ExchangeOrderRequest(
            symbol="EUR-PLN",
            side=OrderSideEnum.SELL,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=1.0,
            price=4.4938,
            client_order_id="test-pass-sell-1775398177",
        )
        snap = await client.create_order(request)
        assert snap.id == "2977d227-9712-4077-8df2-58ae761ee86d"
        assert snap.side == OrderSideEnum.SELL
        assert snap.status == ExchangeOrderStatusEnum.PENDING

    @pytest.mark.asyncio
    async def test_passive_sell_cancel(
        self, client: WalutomatExchangeClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Cancel of passive sell returns CANCELED with soldAmount=0.

        Given: Sell order resting, no fills.
        When: cancel_order is called.
        Then: Snapshot has status=CANCELED, filled=0 (uses soldAmount for SELL).
        """
        api_response: dict[str, Any] = {
            "success": True,
            "result": {
                "orderId": "2977d227-9712-4077-8df2-58ae761ee86d",
                "submitId": "test-pass-sell-1775398177",
                "currencyPair": "EURPLN",
                "buySell": "SELL",
                "volume": "1.00",
                "limitPrice": "4.4938",
                "status": "CLOSED",
                "completion": 0,
                "boughtAmount": "0.00",
                "soldAmount": "0.00",
                "commissionAmount": "0",
                "commissionCurrency": "PLN",
            },
        }
        stub = StubAsyncClient(post_responses=[StubResponse(api_response)])
        client._http_client = cast(httpx.AsyncClient, stub)
        monkeypatch.setattr(client, "_get_auth_headers", self._auth_headers)
        snap = await client.cancel_order("2977d227-9712-4077-8df2-58ae761ee86d")
        assert snap.id == "2977d227-9712-4077-8df2-58ae761ee86d"
        assert snap.status == ExchangeOrderStatusEnum.CANCELED
        assert snap.side == OrderSideEnum.SELL
        assert snap.filled == pytest.approx(0.0)

    @pytest.mark.asyncio
    async def test_topbook_buy_filled_as_maker(
        self, client: WalutomatExchangeClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Topbook buy at best ask fills via P2P matching with commission.

        Given: Limit buy placed at/near best ask, matched by counter-party.
        When: get_order is called after fill.
        Then: Snapshot has status=CLOSED, completion=100, filled=volume, fee > 0.
        """
        api_response: dict[str, Any] = {
            "success": True,
            "result": [
                {
                    "orderId": "wal-topbook-buy-001",
                    "submitId": "submit-topbook-buy",
                    "currencyPair": "EURPLN",
                    "buySell": "BUY",
                    "volume": "100.00",
                    "limitPrice": "4.2850",
                    "status": "CLOSED",
                    "completion": 100,
                    "boughtAmount": "100.00",
                    "soldAmount": "428.50",
                    "commissionAmount": "0.20",
                    "commissionCurrency": "EUR",
                },
            ],
        }
        stub = StubAsyncClient(get_responses=[StubResponse(api_response)])
        client._http_client = cast(httpx.AsyncClient, stub)
        monkeypatch.setattr(client, "_get_auth_headers", self._auth_headers)
        snap = await client.get_order("wal-topbook-buy-001")
        assert snap.id == "wal-topbook-buy-001"
        assert snap.status == ExchangeOrderStatusEnum.CLOSED
        assert snap.filled == pytest.approx(100.0)
        assert snap.remaining == pytest.approx(0.0)
        assert snap.fee == pytest.approx(0.20)
        assert snap.fee_currency == "EUR"

    @pytest.mark.asyncio
    async def test_aggressive_sell_filled(
        self, client: WalutomatExchangeClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Aggressive sell fills using soldAmount for fill tracking.

        Real capture: SELL at 4.2323 (below market bid), P2P matched.
        BUY commission is in EUR, SELL commission is in PLN.

        Given: Limit sell at 4.2323, crossed spread.
        When: get_order is called after fill.
        Then: Snapshot uses soldAmount (not boughtAmount), fee in PLN.
        """
        api_response: dict[str, Any] = {
            "success": True,
            "result": [
                {
                    "orderId": "855c0bce-65ec-4ca5-8f4f-860c8e85f414",
                    "submitId": "test-aggr-sell-1775398184",
                    "currencyPair": "EURPLN",
                    "buySell": "SELL",
                    "volume": "1.00",
                    "limitPrice": "4.2323",
                    "status": "CLOSED",
                    "completion": 100,
                    "boughtAmount": "4.23",
                    "soldAmount": "1.00",
                    "commissionAmount": "0.01",
                    "commissionCurrency": "PLN",
                },
            ],
        }
        stub = StubAsyncClient(get_responses=[StubResponse(api_response)])
        client._http_client = cast(httpx.AsyncClient, stub)
        monkeypatch.setattr(client, "_get_auth_headers", self._auth_headers)
        snap = await client.get_order("855c0bce-65ec-4ca5-8f4f-860c8e85f414")
        assert snap.id == "855c0bce-65ec-4ca5-8f4f-860c8e85f414"
        assert snap.status == ExchangeOrderStatusEnum.CLOSED
        assert snap.side == OrderSideEnum.SELL
        assert snap.filled == pytest.approx(1.0)
        assert snap.remaining == pytest.approx(0.0)
        assert snap.fee == pytest.approx(0.01)
        assert snap.fee_currency == "PLN"

    @pytest.mark.asyncio
    async def test_aggressive_buy_immediate_fill(
        self, client: WalutomatExchangeClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Aggressive buy crosses spread and fills immediately.

        Real capture: Walutomat P2P matching can overfill (boughtAmount > volume)
        due to rounding.  Live test showed boughtAmount="1.01" for volume="1.00".
        The parser must clamp remaining to max(0.0) to avoid negative values.

        Given: Limit buy at 4.3226 crosses the spread and fills via P2P.
        When: get_order is called after fill.
        Then: status=CLOSED, filled=1.01, remaining=0.0 (clamped), fee=0.01 EUR.
        """
        api_response: dict[str, Any] = {
            "success": True,
            "result": [
                {
                    "orderId": "70296031-f26b-43db-94ae-7ab8902560c6",
                    "submitId": "test-aggr-buy-1775398178",
                    "currencyPair": "EURPLN",
                    "buySell": "BUY",
                    "volume": "1.00",
                    "limitPrice": "4.3226",
                    "status": "CLOSED",
                    "completion": 100,
                    "boughtAmount": "1.01",
                    "soldAmount": "4.31",
                    "commissionAmount": "0.01",
                    "commissionCurrency": "EUR",
                },
            ],
        }
        stub = StubAsyncClient(get_responses=[StubResponse(api_response)])
        client._http_client = cast(httpx.AsyncClient, stub)
        monkeypatch.setattr(client, "_get_auth_headers", self._auth_headers)
        snap = await client.get_order("70296031-f26b-43db-94ae-7ab8902560c6")
        assert snap.status == ExchangeOrderStatusEnum.CLOSED
        assert snap.filled == pytest.approx(1.01)
        assert snap.remaining == pytest.approx(0.0)
        assert snap.fee == pytest.approx(0.01)
        assert snap.fee_currency == "EUR"

    @pytest.mark.asyncio
    async def test_cancel_inflight_no_fill(
        self, client: WalutomatExchangeClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Cancel inflight order before P2P match returns CANCELED.

        Given: Order placed but not yet matched.
        When: cancel_order is called immediately.
        Then: Close endpoint returns CLOSED with completion=0 -> CANCELED.
        """
        api_response: dict[str, Any] = {
            "success": True,
            "result": {
                "orderId": "1821545b-6a7a-47b9-b099-15c9c7a5a70b",
                "submitId": "test-cancel-1775398189",
                "currencyPair": "EURPLN",
                "buySell": "BUY",
                "volume": "1.00",
                "limitPrice": "4.0613",
                "status": "CLOSED",
                "completion": 0,
                "boughtAmount": "0.00",
                "soldAmount": "0.00",
                "commissionAmount": "0",
                "commissionCurrency": "EUR",
            },
        }
        stub = StubAsyncClient(post_responses=[StubResponse(api_response)])
        client._http_client = cast(httpx.AsyncClient, stub)
        monkeypatch.setattr(client, "_get_auth_headers", self._auth_headers)
        snap = await client.cancel_order("1821545b-6a7a-47b9-b099-15c9c7a5a70b")
        assert snap.status == ExchangeOrderStatusEnum.CANCELED
        assert snap.filled == pytest.approx(0.0)
        assert snap.remaining == pytest.approx(1.0)

    @pytest.mark.asyncio
    async def test_partial_fill_then_cancel(
        self, client: WalutomatExchangeClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Cancel after partial P2P fill returns CANCELED with partial boughtAmount.

        Given: Order partially matched (50 of 100 EUR), then canceled.
        When: cancel_order is called.
        Then: Snapshot has status=CANCELED, filled=50, remaining=50, fee on partial.
        """
        api_response: dict[str, Any] = {
            "success": True,
            "result": {
                "orderId": "f458fbf1-5819-4813-890c-b58f629e3402",
                "submitId": "test-partial-1775398160",
                "currencyPair": "EURPLN",
                "buySell": "BUY",
                "volume": "100.00",
                "limitPrice": "4.2850",
                "status": "CLOSED",
                "completion": 50,
                "boughtAmount": "50.00",
                "soldAmount": "214.25",
                "commissionAmount": "0.10",
                "commissionCurrency": "EUR",
            },
        }
        stub = StubAsyncClient(post_responses=[StubResponse(api_response)])
        client._http_client = cast(httpx.AsyncClient, stub)
        monkeypatch.setattr(client, "_get_auth_headers", self._auth_headers)
        snap = await client.cancel_order("wal-partial-001")
        assert snap.status == ExchangeOrderStatusEnum.CANCELED
        assert snap.filled == pytest.approx(50.0)
        assert snap.remaining == pytest.approx(50.0)
        assert snap.fee == pytest.approx(0.10)

    @pytest.mark.asyncio
    async def test_get_balance_live_multicurrency(
        self, client: WalutomatExchangeClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify balance parsing with realistic multi-currency account.

        Given: Account holds EUR, PLN, GBP with reserved amounts.
        When: get_balance is called.
        Then: All currencies present with correct free/used/total split.
        """
        api_response: dict[str, Any] = {
            "success": True,
            "result": [
                {
                    "currency": "EUR",
                    "balanceAvailable": "1523.45",
                    "balanceReserved": "100.00",
                    "balanceTotal": "1623.45",
                },
                {
                    "currency": "PLN",
                    "balanceAvailable": "5280.12",
                    "balanceReserved": "428.50",
                    "balanceTotal": "5708.62",
                },
                {
                    "currency": "GBP",
                    "balanceAvailable": "0.00",
                    "balanceReserved": "0.00",
                    "balanceTotal": "0.00",
                },
            ],
        }
        stub = StubAsyncClient(get_responses=[StubResponse(api_response)])
        client._http_client = cast(httpx.AsyncClient, stub)
        monkeypatch.setattr(client, "_get_auth_headers", self._auth_headers)
        balances = await client.get_balance()
        assert len(balances) == 3
        assert balances["EUR"].free == pytest.approx(1523.45)
        assert balances["EUR"].used == pytest.approx(100.0)
        assert balances["EUR"].total == pytest.approx(1623.45)
        assert balances["PLN"].free == pytest.approx(5280.12)
        assert balances["PLN"].used == pytest.approx(428.50)
        assert balances["GBP"].free == pytest.approx(0.0)
        assert balances["GBP"].total == pytest.approx(0.0)

    @pytest.mark.asyncio
    async def test_create_order_sends_caller_submit_id_verbatim(
        self, client: WalutomatExchangeClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The caller's client_order_id is the submitId, byte-for-byte.

        Given: ExchangeOrderRequest carrying a known client_order_id.
        When: create_order is called.
        Then: The POST body's submitId and the returned snapshot's
            client_order_id both equal that id exactly.

        This inverts a test that pinned the opposite: the adapter used
        to substitute ``str(uuid.uuid4())`` whenever the caller supplied
        nothing, and that test asserted only that *some* non-empty id
        came back. The fabricated value was sent to the venue as its
        idempotency key and persisted onto the snapshot, while both
        recovery paths — ambiguous-submit verification and the
        cross-restart dispatched sweep — query with the command's own
        client_order_id. An order submitted under a fabricated id can
        never be found again by either.
        """
        api_response = {"success": True, "result": {"orderId": "wal-autoid-001"}}
        stub = StubAsyncClient(post_responses=[StubResponse(api_response)])
        client._http_client = cast(httpx.AsyncClient, stub)
        monkeypatch.setattr(client, "_get_auth_headers", self._auth_headers)
        monkeypatch.setattr(client, "_log_order_to_db", AsyncMock(return_value=None))
        request = ExchangeOrderRequest(
            symbol="EUR-PLN",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=50.0,
            client_order_id="0198f3d2-7a11-7c3e-9d40-6f1b2c3d4e5f",
            price=4.2600,
        )
        snap = await client.create_order(request)
        assert snap.id == "wal-autoid-001"
        body = parse_qs(stub.post_calls[0][1]["content"])
        assert body["submitId"] == ["0198f3d2-7a11-7c3e-9d40-6f1b2c3d4e5f"]
        assert snap.client_order_id == "0198f3d2-7a11-7c3e-9d40-6f1b2c3d4e5f"

    @pytest.mark.asyncio
    async def test_create_order_sends_limit_price_in_body(
        self, client: WalutomatExchangeClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify create_order includes limitPrice in the POST body.

        Given: ExchangeOrderRequest with price=4.2850.
        When: create_order is called.
        Then: POST body contains limitPrice=4.2850.
        """
        api_response = {"success": True, "result": {"orderId": "wal-price-001"}}
        stub = StubAsyncClient(post_responses=[StubResponse(api_response)])
        client._http_client = cast(httpx.AsyncClient, stub)
        monkeypatch.setattr(client, "_get_auth_headers", self._auth_headers)
        monkeypatch.setattr(client, "_log_order_to_db", AsyncMock(return_value=None))
        request = ExchangeOrderRequest(
            symbol="EUR-PLN",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=100.0,
            client_order_id="coid-create-order-sends-limit-price-in-body",
            price=4.2850,
        )
        await client.create_order(request)
        post_kwargs = stub.post_calls[0][1]
        body_str = post_kwargs["content"]
        assert "limitPrice=4.2850" in body_str

    @pytest.mark.parametrize(
        ("amount", "price", "refused"),
        [
            (5.0, 5.0, False),
            (4.999, 5.001, True),
            (9.0, 2.77777, True),
            (4.991, 5.00002, False),
            (float("inf"), 5.0, True),
        ],
    )
    async def test_create_order_keeps_checked_wire_bound(
        self,
        client: WalutomatExchangeClient,
        monkeypatch: pytest.MonkeyPatch,
        amount: float,
        price: float,
        refused: bool,
    ) -> None:
        """Check the final form operands at the notional boundary.

        Given: A limit with exact, downward, upward, or invalid formatting.
        When: The client prepares the signed order form.
        Then: Positive wire operands within the checked terms are the only ones sent.
        """
        stub = StubAsyncClient(
            post_responses=[StubResponse({"success": True, "result": {"orderId": "wal-bounded"}})]
        )
        client._http_client = cast(httpx.AsyncClient, stub)
        monkeypatch.setattr(client, "_get_auth_headers", self._auth_headers)
        request = ExchangeOrderRequest(
            symbol="EUR-PLN",
            side=OrderSideEnum.SELL,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=amount,
            price=price,
            client_order_id="wal-bounded",
        )
        if refused:
            with pytest.raises(
                OrderNotionalWireBoundError, match="live_order_notional_cap_exceeded"
            ):
                await client.create_order(request)
            assert not stub.post_calls
            return
        order = await client.create_order(request)
        fields = parse_qs(stub.post_calls[0][1]["content"])
        wire_amount, wire_price = Decimal(fields["volume"][0]), Decimal(fields["limitPrice"][0])
        assert wire_amount * wire_price <= Decimal("25")
        assert float(wire_amount) == order.amount == order.remaining
        assert float(wire_price) == order.price


class TestWalutomatPrivateKeyLoading:
    """Tests for Walutomat private key loading and parsing."""

    def test_pem_plaintext_format(self) -> None:
        """Verify plaintext PEM key is loaded.

        Given: A PEM key in plaintext format,
        When: Client is initialized,
        Then: Private key is loaded successfully.
        """
        pem_bytes = generate_test_rsa_key()
        pem_text = pem_bytes.decode()
        client = WalutomatExchangeClient(
            api_key="test-key",
            private_key_data=pem_text,
        )
        assert client._private_key is not None
        assert hasattr(client._private_key, "sign")

    def test_pem_base64_encoded_format(self) -> None:
        """Verify base64-encoded PEM key is loaded.

        Given: A PEM key encoded as base64,
        When: Client is initialized,
        Then: Private key is loaded successfully.
        """
        pem_bytes = generate_test_rsa_key()
        pem_text = pem_bytes.decode()
        base64_encoded = base64.b64encode(pem_text.encode()).decode()
        client = WalutomatExchangeClient(
            api_key="test-key",
            private_key_data=base64_encoded,
        )
        assert client._private_key is not None
        assert hasattr(client._private_key, "sign")

    def test_pem_with_whitespace(self) -> None:
        """Verify PEM key with whitespace is loaded.

        Given: A PEM key with surrounding whitespace,
        When: Client is initialized,
        Then: Private key is loaded successfully.
        """
        pem_bytes = generate_test_rsa_key()
        pem_text = pem_bytes.decode()
        pem_with_whitespace = f"\n\n  {pem_text}  \n\n"
        client = WalutomatExchangeClient(
            api_key="test-key",
            private_key_data=pem_with_whitespace,
        )
        assert client._private_key is not None

    def test_invalid_base64_format(self) -> None:
        """Verify invalid base64 raises ValueError.

        Given: Invalid base64 string,
        When: Client is initialized,
        Then: ValueError is raised.
        """
        invalid_data = "this-is-not-base64-!!!"
        with pytest.raises(ValueError, match="Invalid private key format"):
            WalutomatExchangeClient(
                api_key="test-key",
                private_key_data=invalid_data,
            )

    def test_corrupted_pem_format(self) -> None:
        """Verify corrupted PEM raises ValueError.

        Given: Corrupted PEM data,
        When: Client is initialized,
        Then: ValueError is raised.
        """
        corrupted_pem = """-----BEGIN PRIVATE KEY-----
MIIJQQIBADANBgkqhkiG9w0BAQEFAA corrupted data here!!!
-----END PRIVATE KEY-----"""
        with pytest.raises(ValueError, match="Failed to load RSA private key"):
            WalutomatExchangeClient(
                api_key="test-key",
                private_key_data=corrupted_pem,
            )

    def test_no_private_key_data(self) -> None:
        """Verify no private key data is handled.

        Given: No private key data provided,
        When: Client is initialized,
        Then: Private key attribute is None.
        """
        client = WalutomatExchangeClient()
        assert client._private_key is None

    def test_both_pem_formats_produce_same_key(self) -> None:
        """Verify plaintext and base64 PEM produce same key.

        Given: Same PEM key in two formats,
        When: Two clients are initialized,
        Then: Both have equivalent private keys.
        """
        pem_bytes = generate_test_rsa_key()
        pem_text = pem_bytes.decode()
        base64_encoded = base64.b64encode(pem_text.encode()).decode()
        client_pem = WalutomatExchangeClient(
            api_key="test-key",
            private_key_data=pem_text,
        )
        client_base64 = WalutomatExchangeClient(
            api_key="test-key",
            private_key_data=base64_encoded,
        )
        assert client_pem._private_key is not None
        assert client_base64._private_key is not None
        pem_numbers = client_pem._private_key.private_numbers()
        base64_numbers = client_base64._private_key.private_numbers()
        assert pem_numbers.public_numbers.n == base64_numbers.public_numbers.n


class _StatusErrorResponse:
    """Stub response whose raise_for_status raises a real HTTPStatusError."""

    def __init__(self, status_code: int) -> None:
        self.status_code = status_code

    def raise_for_status(self) -> None:
        """Raise httpx.HTTPStatusError carrying the stub status code."""
        raise httpx.HTTPStatusError(
            f"HTTP {self.status_code}",
            request=httpx.Request("POST", "https://api.walutomat.pl/api/v2.0.0/market_fx/orders"),
            response=httpx.Response(self.status_code),
        )

    def json(self) -> Any:
        """Return an empty payload (never reached in these tests)."""
        return {}


class _UnparseableResponse:
    """Stub 200 response whose body fails to parse as JSON."""

    status_code = 200

    def raise_for_status(self) -> None:
        """No-op for the 200 status."""

    def json(self) -> Any:
        """Raise the json decode failure."""
        raise ValueError("invalid json")


class TestWalutomatAmbiguousSubmitClassification:
    """Exception taxonomy pins for Walutomat create_order.

    Connection-setup failures provably happened before the request left
    the process and stay plain; post-send transport failures, non-200
    responses, and invalid HTTP 200 envelopes wrap as ambiguous because the
    venue may have accepted the order under the submitId.
    """

    def _client(
        self, monkeypatch: pytest.MonkeyPatch, responses: list[Any]
    ) -> WalutomatExchangeClient:
        """Build an authenticated client with stubbed POST responses."""
        client = WalutomatExchangeClient(
            api_key="key",
            private_key_data=_generate_private_key_pem(),
        )
        client._http_client = cast(httpx.AsyncClient, StubAsyncClient(post_responses=responses))
        monkeypatch.setattr(
            client, "_get_auth_headers", lambda *_args, **_kwargs: {"X-API-Key": "key"}
        )
        return client

    def _request(self) -> ExchangeOrderRequest:
        """Build a priced limit request with a fixed submit id.

        Limit rather than market because the venue has no market orders
        and ``create_order`` refuses them before it reaches the network.
        These tests are about how a request that DID leave the process is
        classified on failure, so the request has to be one the client
        will actually send.
        """
        return ExchangeOrderRequest(
            symbol="EUR-PLN",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=100.0,
            client_order_id="amb-w1",
            price=4.2,
        )

    @pytest.mark.asyncio
    async def test_connect_error_is_not_wrapped(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A connection-refused failure keeps its native type.

        Given: The POST raising ConnectError (request never left),
        When: create_order is called,
        Then: The plain ConnectError propagates (safe to reject).
        """
        client = self._client(monkeypatch, [httpx.ConnectError("refused")])
        submit_request = self._request()
        with pytest.raises(httpx.ConnectError):
            await client.create_order(submit_request)

    @pytest.mark.asyncio
    async def test_read_timeout_is_wrapped(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A post-send read timeout wraps as ambiguous.

        Given: The POST raising ReadTimeout (the venue may have
            accepted the order under this submitId),
        When: create_order is called,
        Then: AmbiguousOrderSubmitError surfaces with the original
            error chained and the submit identity attached.
        """
        client = self._client(monkeypatch, [httpx.ReadTimeout("read timed out")])
        submit_request = self._request()
        with pytest.raises(AmbiguousOrderSubmitError) as exc_info:
            await client.create_order(submit_request)
        assert isinstance(exc_info.value.__cause__, httpx.ReadTimeout)
        assert exc_info.value.client_order_id == "amb-w1"
        assert exc_info.value.instrument == "EUR-PLN"

    @pytest.mark.parametrize("status", [201, 202, 204, 307, 400, 429, 502])
    async def test_non_200_response_is_ambiguous(
        self, monkeypatch: pytest.MonkeyPatch, status: int
    ) -> None:
        """Preserve submit correlation for every response outside exact HTTP 200.

        Given: A non-200 response containing what looks like a valid refusal.
        When: The client interprets the response.
        Then: It preserves the original submit ID and any HTTPStatusError without retrying.
        """
        response = httpx.Response(
            status,
            json={
                "success": False,
                "errors": [{"key": "INSUFFICIENT_FUNDS", "description": "Synthetic body"}],
            },
            request=httpx.Request("POST", "https://example.test/market_fx/orders"),
        )
        client = self._client(monkeypatch, [response])
        with pytest.raises(AmbiguousOrderSubmitError, match=f"HTTP {status}") as error:
            await client.create_order(self._request())
        assert error.value.client_order_id == "amb-w1"
        assert error.value.instrument == "EUR-PLN"
        assert "Synthetic body" not in str(error.value)
        if response.is_success:
            assert error.value.__cause__ is None
        else:
            assert isinstance(error.value.__cause__, httpx.HTTPStatusError)
            assert error.value.__cause__.response is response
        assert len(cast(StubAsyncClient, client._http_client).post_calls) == 1

    @pytest.mark.parametrize("status", [307, 400])
    async def test_cancel_redirect_is_ambiguous(
        self, monkeypatch: pytest.MonkeyPatch, status: int
    ) -> None:
        """Treat a redirect from the cancel endpoint as an unknown outcome.

        Given: A signed cancel response that is a redirect or an authoritative rejection.
        When: The client interprets the response.
        Then: Only the redirect is elevated to ambiguous cancellation.
        """
        client = self._client(monkeypatch, [_StatusErrorResponse(status)])
        expected = AmbiguousOrderCancelError if status == 307 else httpx.HTTPStatusError
        with pytest.raises(expected):
            await client.cancel_order("order-1", "EUR-PLN")

    @pytest.mark.parametrize(
        "envelope",
        [
            None,
            [],
            {},
            {"success": 1, "result": {"orderId": "order-1"}},
            {"success": "false"},
            {"success": False},
            {"success": False, "errors": []},
            {"success": False, "errors": ["INSUFFICIENT_FUNDS"]},
            {"success": False, "errors": [{"description": "Insufficient funds"}]},
            {"success": False, "errors": [{"key": "INSUFFICIENT_FUNDS", "description": 42}]},
            {"success": False, "errors": [{"key": "INSUFFICIENT_FUNDS", "description": " "}]},
            {"success": False, "errors": [{"key": "OTHER", "description": "Synthetic body"}]},
            {
                "success": False,
                "errors": [{"key": "UNRECOGNIZED", "description": "Synthetic body"}],
            },
            {
                "success": False,
                "duplicate": True,
                "errors": [{"key": "INSUFFICIENT_FUNDS", "description": "Insufficient funds"}],
                "result": {"orderId": "order-1"},
            },
            {"success": True, "duplicate": "true", "result": {"orderId": "order-1"}},
            {"success": True, "duplicate": True, "result": {}},
            {
                "success": True,
                "errors": [{"key": "INSUFFICIENT_FUNDS", "description": "Insufficient funds"}],
                "result": {"orderId": "order-1"},
            },
        ],
    )
    async def test_malformed_200_response_is_ambiguous(
        self, monkeypatch: pytest.MonkeyPatch, envelope: JsonValue
    ) -> None:
        """Park the submit when a decoded HTTP 200 does not establish its outcome.

        Given: An incomplete or contradictory envelope, or an unspecified refusal.
        When: The client interprets the response.
        Then: The ambiguous error retains the original ID and the order is not logged.
        """
        client = self._client(monkeypatch, [StubResponse(envelope)])
        log_order = AsyncMock()
        monkeypatch.setattr(client, "_log_order_to_db", log_order)
        with pytest.raises(AmbiguousOrderSubmitError) as error:
            await client.create_order(self._request())
        assert error.value.client_order_id == "amb-w1"
        assert error.value.instrument == "EUR-PLN"
        assert not error.value.venue_answered
        assert "Synthetic body" not in str(error.value)
        log_order.assert_not_awaited()

    async def test_duplicate_success_preserves_order_id(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Accept a replay that confirms the original venue order ID.

        Given: A replayed HTTP 200 success response with a usable order ID.
        When: The client interprets the response.
        Then: The snapshot retains both the venue and client order IDs.
        """
        response = StubResponse(
            {"success": True, "duplicate": True, "result": {"orderId": "order-1"}}
        )
        client = self._client(monkeypatch, [response])
        monkeypatch.setattr(client, "_log_order_to_db", AsyncMock(return_value=None))
        order = await client.create_order(self._request())
        assert order.id == "order-1"
        assert order.client_order_id == "amb-w1"

    @pytest.mark.asyncio
    async def test_unparseable_success_body_is_wrapped(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An HTTP 200 with an unparseable body wraps as ambiguous.

        Given: A 200 response whose body fails JSON decoding (the venue
            likely accepted but the confirmation is unusable),
        When: create_order is called,
        Then: AmbiguousOrderSubmitError surfaces carrying the caller's
            correlation id, never a fabricated or empty one.
        """
        client = self._client(monkeypatch, [cast(Any, _UnparseableResponse())])
        submit_request = self._request()
        with pytest.raises(AmbiguousOrderSubmitError) as exc_info:
            await client.create_order(submit_request)
        assert exc_info.value.client_order_id == "amb-w1"
        assert isinstance(exc_info.value.__cause__, ValueError)

    @pytest.mark.asyncio
    async def test_success_without_order_id_is_wrapped(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """success=true with no orderId wraps as ambiguous.

        Given: A success body lacking result.orderId (accepted but the
            id was lost),
        When: create_order is called,
        Then: AmbiguousOrderSubmitError surfaces carrying the caller's
            correlation id — the only handle left on an order the venue
            accepted and whose venue id we never learned.
        """
        client = self._client(monkeypatch, [StubResponse({"success": True, "result": {}})])
        submit_request = self._request()
        with pytest.raises(AmbiguousOrderSubmitError) as exc_info:
            await client.create_order(submit_request)
        assert exc_info.value.client_order_id == "amb-w1"

    @pytest.mark.asyncio
    async def test_success_with_empty_order_id_is_wrapped(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """success=true with an empty orderId wraps as ambiguous.

        A falsy id passed downstream would be misread as a definitive
        venue rejection while the order may be live. The error carries
        the caller's correlation id, never a fabricated or empty one.
        """
        client = self._client(
            monkeypatch, [StubResponse({"success": True, "result": {"orderId": ""}})]
        )
        submit_request = self._request()
        with pytest.raises(AmbiguousOrderSubmitError) as exc_info:
            await client.create_order(submit_request)
        assert exc_info.value.client_order_id == "amb-w1"

    @pytest.mark.asyncio
    async def test_success_with_null_order_id_is_wrapped(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """success=true with a null orderId wraps as ambiguous."""
        client = self._client(
            monkeypatch, [StubResponse({"success": True, "result": {"orderId": None}})]
        )
        submit_request = self._request()
        with pytest.raises(AmbiguousOrderSubmitError):
            await client.create_order(submit_request)

    @pytest.mark.asyncio
    async def test_success_with_whitespace_order_id_is_wrapped_and_not_logged(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """success=true with a whitespace-only orderId wraps as ambiguous without DB logging."""
        client = self._client(
            monkeypatch, [StubResponse({"success": True, "result": {"orderId": "   "}})]
        )
        log_order = AsyncMock()
        monkeypatch.setattr(client, "_log_order_to_db", log_order)
        submit_request = self._request()
        with pytest.raises(AmbiguousOrderSubmitError) as exc_info:
            await client.create_order(submit_request)
        assert exc_info.value.client_order_id == "amb-w1"
        log_order.assert_not_awaited()


@pytest.mark.asyncio
async def test_create_order_rejects_stop_types_before_any_send() -> None:
    """Stop orders are honestly refused pre-send — Walutomat has none (#156).

    Given: A client (even unauthenticated — the gate runs first),
    When: create_order() is called with a stop or stop-limit request,
    Then: a ValueError surfaces BEFORE auth or any HTTP send, so the
        executor's definitive-reject branch publishes REJECTED instead
        of parking the order as ambiguous.
    """
    client = WalutomatExchangeClient(api_key="key")
    for order_type in (
        ExchangeOrderTypeEnum.STOP_LOSS,
        ExchangeOrderTypeEnum.STOP_LOSS_LIMIT,
    ):
        request = ExchangeOrderRequest(
            symbol="EUR-PLN",
            side=OrderSideEnum.BUY,
            type=order_type,
            amount=100.0,
            client_order_id="coid-create-order-rejects-stop-types-before-any-send",
            price=4.2,
            stop_price=4.3,
        )
        with pytest.raises(ValueError, match="does not support stop orders"):
            await client.create_order(request)


@pytest.mark.asyncio
async def test_create_order_rejects_market_type_before_any_send() -> None:
    """Market orders are refused pre-send — the venue rejected every one.

    Given: A client (even unauthenticated — the gate runs first),
    When: create_order() is called with a MARKET request,
    Then: a ValueError surfaces BEFORE auth or any HTTP send.

    This was previously left to the venue and failed there every single
    time. The body attaches ``limitPrice`` only ``if request.price``, a
    market order carries no price, and the venue requires the field, so
    every market submit came back ``INVALID_ARGUMENTS`` naming
    ``limitPrice`` as required — after a full dispatch round trip of
    roughly forty seconds. Refusing locally turns a late and generic
    venue rejection into an immediate and specific one, and keeps the
    disposition definitively-rejected rather than ambiguously parked.

    Deliberately NOT solved by synthesizing a crossing limit: that would
    invent a price the caller never named, on a venue whose book can be
    thin, and hide that this venue has no market-order concept.
    """
    client = WalutomatExchangeClient(api_key="key")
    request = ExchangeOrderRequest(
        symbol="EUR-PLN",
        side=OrderSideEnum.SELL,
        type=ExchangeOrderTypeEnum.MARKET,
        amount=10.0,
        client_order_id="coid-create-order-rejects-market-type-before-any-send",
    )
    with pytest.raises(ValueError, match="does not support market orders"):
        await client.create_order(request)


def test_account_history_capability_supported() -> None:
    """Given: The WalutomatExchangeClient class.

    When: Its account-history capability is inspected,
    Then: It is SUPPORTED (the venue exposes a faithful account/history ledger).
    """
    assert WalutomatExchangeClient.account_history_capability is CapabilityStatus.SUPPORTED


@pytest.mark.asyncio
async def test_read_account_history_tip_returns_descending_page_and_tip() -> None:
    """Given: A connected, authenticated client returning an ascending page.

    When: read_account_history_tip is called,
    Then: The page is sorted newest-first, the tip is the max id, and each item
        parses its order id and exact signed amount (both amount renderings).
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse(
        {
            "success": True,
            "result": [
                {
                    "historyItemId": 99,
                    "ts": "2026-11-01T09:59:00Z",
                    "operationType": "MARKET_FX",
                    "operationAmount": "-30 PLN",
                    "balanceAfter": "70 PLN",
                    "currency": "PLN",
                    "transactionId": "T1",
                    "orderedBy": "API/key",
                    "operationDetails": [{"key": "orderId", "value": "O1"}],
                },
                {
                    "historyItemId": 100,
                    "ts": "2026-11-01T10:00:00Z",
                    "operationType": "MARKET_FX",
                    "operationAmount": "6",
                    "balanceAfter": "106",
                    "currency": "EUR",
                    "transactionId": "T1",
                    "orderedBy": "API/key",
                    "operationDetails": [{"key": "orderId", "value": "O1"}],
                },
            ],
        }
    )
    stub = StubAsyncClient(get_responses=[get_resp])
    client._http_client = cast(httpx.AsyncClient, stub)
    tip = await client.read_account_history_tip(200)
    assert tip is not None
    assert isinstance(tip, VenueAccountHistoryTip)
    assert tip.item_id == 100
    assert tip.reached_genesis is True
    assert [item.item_id for item in tip.items] == [100, 99]
    assert tip.items[0].order_id == "O1"
    assert tip.items[0].operation_amount == Decimal("6")
    assert tip.items[1].operation_amount == Decimal("-30")
    assert "itemLimit=200" in stub.get_calls[0][0]


@pytest.mark.asyncio
async def test_read_account_history_tip_empty_history_returns_none() -> None:
    """Given: An account with no history rows.

    When: read_account_history_tip is called,
    Then: None is returned (there is no tip to seal).
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse({"success": True, "result": []})
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    assert await client.read_account_history_tip(200) is None


@pytest.mark.asyncio
async def test_read_account_history_tip_non_success_raises() -> None:
    """Given: A non-success account/history envelope.

    When: read_account_history_tip is called,
    Then: RuntimeError is raised so the observer degrades to no-bootstrap.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse({"success": False})
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    with pytest.raises(RuntimeError, match="did not report success"):
        await client.read_account_history_tip(200)


@pytest.mark.asyncio
async def test_read_account_history_tip_non_list_result_raises() -> None:
    """Given: An account/history result that is not a list.

    When: read_account_history_tip is called,
    Then: ValueError is raised.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse({"success": True, "result": {"not": "a list"}})
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    with pytest.raises(ValueError, match="not a list"):
        await client.read_account_history_tip(200)


def _closed_boundary_row() -> JsonObject:
    """Build a complete synthetic boundary order with explicit cumulative currencies."""
    return {
        "orderId": "A&x=1/+",
        "submitId": "sub-boundary",
        "status": "CLOSED",
        "completion": 100,
        "submitTs": "2026-04-04T02:00:00+02:00",
        "updateTs": "2026-04-04T00:00:01Z",
        "buySell": "BUY",
        "boughtCurrency": "EUR",
        "soldCurrency": "PLN",
        "commissionCurrency": "EUR",
        "boughtAmount": "10.000000000000000001 EUR",
        "soldAmount": "43.50",
        "commissionAmount": "0.01",
    }


def _boundary_reader(
    monkeypatch: pytest.MonkeyPatch, response: StubResponse
) -> WalutomatExchangeClient:
    """Route the single order lookup to an offline HTTP stub."""
    client = WalutomatExchangeClient()
    stub = StubAsyncClient(get_responses=[response])
    monkeypatch.setattr(client, "_require_authenticated", lambda: stub)
    monkeypatch.setattr(client, "_get_auth_headers", lambda endpoint, body: {})
    monkeypatch.setattr(
        walutomat_mod, "get_rest_call_tracker", lambda: SimpleNamespace(acquire=AsyncMock())
    )
    return client


@pytest.mark.parametrize("completion", [100, 100.0])
@pytest.mark.asyncio
async def test_read_closed_boundary_order_signs_only_one_scan_read(
    monkeypatch: pytest.MonkeyPatch, completion: int | float
) -> None:
    """Preserve the exact identity, time and amount evidence.

    Given: One fully filled order with special characters in its identity,
    When: The boundary reader signs and sends its query,
    Then: The exact encoded query uses scan headroom and returns the verified order.
    """
    row = _closed_boundary_row()
    row["completion"] = completion
    response = StubResponse({"success": True, "errors": [], "result": [row]})
    client = WalutomatExchangeClient()
    stub = StubAsyncClient(get_responses=[response])
    sign = MagicMock(return_value={"X-Test": "signed"})
    acquire = AsyncMock()
    monkeypatch.setattr(client, "_require_authenticated", lambda: stub)
    monkeypatch.setattr(client, "_get_auth_headers", sign)
    monkeypatch.setattr(
        walutomat_mod, "get_rest_call_tracker", lambda: SimpleNamespace(acquire=acquire)
    )

    order = await client.read_closed_boundary_order("A&x=1/+")

    path = "/market_fx/orders?orderId=A%26x%3D1%2F%2B"
    sign.assert_called_once_with(f"/api/v2.0.0{path}", "")
    assert stub.get_calls == [(f"{client.api_base_url}{path}", {"headers": {"X-Test": "signed"}})]
    assert not stub.post_calls
    acquire.assert_awaited_once_with(client.exchange_name, min_free=5)
    assert not walutomat_mod._WALUTOMAT_SCAN_READ.get()
    assert order is not None
    assert order.submit_id == "sub-boundary"
    assert order.submitted_at == datetime(2026, 4, 4, tzinfo=UTC)
    assert order.updated_at == datetime(2026, 4, 4, 0, 0, 1, tzinfo=UTC)
    assert order.legs == VenueOrderFillLegs(
        order_id="A&x=1/+",
        bought_amount=Decimal("10.000000000000000001"),
        sold_amount=Decimal("43.50"),
        commission_amount=Decimal("0.01"),
        bought_currency="EUR",
        sold_currency="PLN",
        commission_currency="EUR",
        buy_sell="BUY",
    )


@pytest.mark.asyncio
async def test_closed_boundary_order_checks_sell_pair(monkeypatch: pytest.MonkeyPatch) -> None:
    """Preserve both currencies for a sell filled immediately.

    Given: A sell with a matching native pair and an explicit zero commission,
    When: The exchange returns identical submission and update instants,
    Then: The exchange evidence preserves the direction, chronology and fee.
    """
    row = _closed_boundary_row()
    row.update(
        buySell="SELL",
        currencyPair="EURPLN",
        boughtCurrency="PLN",
        boughtAmount="43.50",
        soldCurrency="EUR",
        soldAmount="10",
        commissionCurrency="PLN",
        commissionAmount="0.00",
        updateTs=row["submitTs"],
    )
    client = _boundary_reader(monkeypatch, StubResponse({"success": True, "result": [row]}))
    order = await client.read_closed_boundary_order("A&x=1/+")
    assert order is not None
    assert order.submitted_at == order.updated_at
    assert order.legs.buy_sell == "SELL"
    assert order.legs.commission_amount == Decimal("0.00")
    assert order.legs.bought_currency == order.legs.commission_currency == "PLN"
    assert order.legs.sold_currency == "EUR"


@pytest.mark.asyncio
async def test_closed_boundary_order_requires_identity_and_success(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Do not treat a failed request as an absent order.

    Given: A blank identity, an HTTP failure and a successful empty result,
    When: Each boundary lookup is attempted,
    Then: Only the successful empty result returns None and scan headroom is restored.
    """
    client = _boundary_reader(monkeypatch, StubResponse({}, status_code=503))
    with pytest.raises(ValueError, match="identity"):
        await client.read_closed_boundary_order("   ")
    with pytest.raises(httpx.HTTPError):
        await client.read_closed_boundary_order("A&x=1/+")
    assert not walutomat_mod._WALUTOMAT_SCAN_READ.get()
    client = _boundary_reader(monkeypatch, StubResponse({"success": True, "result": []}))
    assert await client.read_closed_boundary_order("A&x=1/+") is None


@pytest.mark.parametrize(
    "payload",
    [
        None,
        {"success": 1, "result": [_closed_boundary_row()]},
        {"success": True, "error": "rejected", "result": [_closed_boundary_row()]},
        {"success": True, "errors": ["rejected"], "result": [_closed_boundary_row()]},
        {"success": True},
        {"success": True, "result": {}},
        {"success": True, "result": [None]},
        {"success": True, "result": [_closed_boundary_row(), _closed_boundary_row()]},
    ],
)
@pytest.mark.asyncio
async def test_closed_boundary_order_refuses_ambiguous_envelopes(
    monkeypatch: pytest.MonkeyPatch, payload: JsonValue
) -> None:
    """Reject malformed order responses.

    Given: A failed envelope or a response without a unique order,
    When: The order is looked up,
    Then: No boundary evidence is returned.
    """
    client = _boundary_reader(monkeypatch, StubResponse(payload))
    with pytest.raises((RuntimeError, ValueError)):
        await client.read_closed_boundary_order("A&x=1/+")


@pytest.mark.parametrize(
    ("field", "invalid"),
    [
        ("orderId", "A"),
        ("orderId", 1),
        ("submitId", ""),
        ("submitId", 9),
        ("status", "ACTIVE"),
        ("completion", True),
        ("completion", "100"),
        ("completion", 99.99),
        ("submitTs", "2026-04-04T00:01:00Z"),
        ("submitTs", "2026-04-04T00:00:00"),
        ("updateTs", "not-a-time"),
        ("updateTs", None),
        ("buySell", 1),
        ("buySell", "NONE"),
        ("currencyPair", "PLNEUR"),
        ("boughtAmount", "0"),
        ("boughtAmount", "10 USD"),
        ("boughtAmount", "0.0000000000000000001"),
        ("soldAmount", "-1"),
        ("soldAmount", 43.5),
        ("commissionAmount", None),
        ("commissionAmount", "-0.01"),
        ("commissionAmount", "11"),
        ("commissionCurrency", None),
        ("commissionCurrency", "USD"),
        ("boughtCurrency", "eur"),
        ("soldCurrency", "EUR"),
        ("soldAmount", "43.50 EUR"),
    ],
)
@pytest.mark.asyncio
async def test_closed_boundary_order_rejects_bad_fields(
    monkeypatch: pytest.MonkeyPatch, field: str, invalid: JsonValue
) -> None:
    """Validate identities, settlement and the cumulative legs independently.

    Given: A complete order with one malformed field,
    When: The reader validates the venue evidence,
    Then: The malformed field cannot establish an opening balance.
    """
    row = _closed_boundary_row()
    row[field] = invalid
    client = _boundary_reader(monkeypatch, StubResponse({"success": True, "result": [row]}))
    with pytest.raises(ValueError):
        await client.read_closed_boundary_order("A&x=1/+")


@pytest.mark.parametrize("field", tuple(_closed_boundary_row()))
@pytest.mark.asyncio
async def test_closed_boundary_order_requires_all_fields(
    monkeypatch: pytest.MonkeyPatch, field: str
) -> None:
    """Do not substitute missing cumulative fields.

    Given: A boundary order missing one field,
    When: The reader tries to establish the completed order,
    Then: No default, including a zero commission, is substituted.
    """
    row = _closed_boundary_row()
    del row[field]
    client = _boundary_reader(monkeypatch, StubResponse({"success": True, "result": [row]}))
    with pytest.raises(ValueError):
        await client.read_closed_boundary_order("A&x=1/+")


@pytest.mark.asyncio
async def test_read_order_fill_legs_parses_both_legs() -> None:
    """Given: A filled order with distinct bought/sold/commission legs.

    When: read_order_fill_legs is called,
    Then: Both legs and the commission are parsed as exact Decimals with the
        venue's direct currencies and direction.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse(
        {
            "success": True,
            "result": [
                {
                    "orderId": "O1",
                    "boughtAmount": "10",
                    "soldAmount": "50",
                    "commissionAmount": "0.02",
                    "boughtCurrency": "EUR",
                    "soldCurrency": "PLN",
                    "commissionCurrency": "EUR",
                    "buySell": "BUY",
                }
            ],
        }
    )
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    legs = await client.read_order_fill_legs("O1")
    assert legs is not None
    assert isinstance(legs, VenueOrderFillLegs)
    assert legs.order_id == "O1"
    assert legs.bought_amount == Decimal("10")
    assert legs.sold_amount == Decimal("50")
    assert legs.commission_amount == Decimal("0.02")
    assert legs.bought_currency == "EUR"
    assert legs.sold_currency == "PLN"
    assert legs.commission_currency == "EUR"
    assert legs.buy_sell == "BUY"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "bad_order_id",
    [None, "", "   ", "\t\n", 12345, True],
)
async def test_read_order_fill_legs_rejects_unusable_order_id(bad_order_id: object) -> None:
    """Given: A market_fx/orders row whose orderId is null, blank, or non-string.

    When: read_order_fill_legs is called,
    Then: ValueError is raised instead of coercing the value to text.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    row: dict[str, object] = {
        "orderId": bad_order_id,
        "boughtAmount": "10",
        "soldAmount": "50",
        "commissionAmount": "0.02",
        "boughtCurrency": "EUR",
        "soldCurrency": "PLN",
        "commissionCurrency": "EUR",
        "buySell": "BUY",
    }
    get_resp = StubResponse({"success": True, "result": [row]})
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    with pytest.raises(ValueError, match="unusable orderId"):
        await client.read_order_fill_legs("O1")


@pytest.mark.asyncio
async def test_read_order_fill_legs_rejects_missing_order_id() -> None:
    """Given: A market_fx/orders row that omits orderId entirely.

    When: read_order_fill_legs is called,
    Then: ValueError is raised.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    row: dict[str, object] = {
        "boughtAmount": "10",
        "soldAmount": "50",
        "commissionAmount": "0.02",
        "boughtCurrency": "EUR",
        "soldCurrency": "PLN",
        "commissionCurrency": "EUR",
        "buySell": "BUY",
    }
    get_resp = StubResponse({"success": True, "result": [row]})
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    with pytest.raises(ValueError, match="unusable orderId"):
        await client.read_order_fill_legs("O1")


@pytest.mark.asyncio
async def test_read_order_fill_legs_rejects_mismatched_order_id() -> None:
    """Given: A market_fx/orders row whose orderId differs from the requested id.

    When: read_order_fill_legs is called,
    Then: ValueError is raised naming the returned and expected ids.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    row: dict[str, object] = {
        "orderId": "O2",
        "boughtAmount": "10",
        "soldAmount": "50",
        "commissionAmount": "0.02",
        "boughtCurrency": "EUR",
        "soldCurrency": "PLN",
        "commissionCurrency": "EUR",
        "buySell": "BUY",
    }
    get_resp = StubResponse({"success": True, "result": [row]})
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    with pytest.raises(ValueError, match="expected 'O1'"):
        await client.read_order_fill_legs("O1")


@pytest.mark.asyncio
async def test_read_order_fill_legs_unknown_order_returns_none() -> None:
    """Given: An order id the venue does not know (empty result list).

    When: read_order_fill_legs is called,
    Then: None is returned.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse({"success": True, "result": []})
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    assert await client.read_order_fill_legs("missing") is None


@pytest.mark.asyncio
async def test_read_order_fill_legs_non_success_raises() -> None:
    """Given: A non-success market_fx/orders envelope.

    When: read_order_fill_legs is called,
    Then: RuntimeError is raised.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse({"success": False})
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    with pytest.raises(RuntimeError, match="did not report success"):
        await client.read_order_fill_legs("O1")


def test_parse_walutomat_decimal_bare_and_suffixed() -> None:
    """Given: Both the bare and amount-plus-currency Walutomat renderings.

    When: They are parsed,
    Then: Each yields the exact signed Decimal from the leading token.
    """
    assert _parse_walutomat_decimal("-999.00") == Decimal("-999.00")
    assert _parse_walutomat_decimal("-432.43 PLN") == Decimal("-432.43")


def test_parse_walutomat_decimal_empty_raises() -> None:
    """Given: An empty amount string.

    When: It is parsed,
    Then: ValueError is raised.
    """
    with pytest.raises(ValueError, match="empty Walutomat amount"):
        _parse_walutomat_decimal("   ")


def test_parse_walutomat_decimal_invalid_raises() -> None:
    """Given: A non-numeric amount token.

    When: It is parsed,
    Then: ValueError is raised.
    """
    with pytest.raises(ValueError, match="invalid Walutomat amount"):
        _parse_walutomat_decimal("abc")


def test_walutomat_operation_detail_found_and_absent() -> None:
    """Given: A Walutomat operationDetails key/value array.

    When: A present and an absent key are resolved,
    Then: The present key returns its value and the absent key returns None.
    """
    details = [{"key": "orderId", "value": "O1"}, {"key": "buySell", "value": "BUY"}]
    assert _walutomat_operation_detail(details, "orderId") == "O1"
    assert _walutomat_operation_detail(details, "missing") is None


def test_walutomat_operation_detail_non_list_returns_none() -> None:
    """Given: An operationDetails value that is not an array.

    When: A key is resolved,
    Then: None is returned.
    """
    assert _walutomat_operation_detail("not-a-list", "orderId") is None


def test_walutomat_operation_detail_non_string_value_raises() -> None:
    """Given: An operationDetails entry whose value is not a string.

    When: The key is resolved,
    Then: The malformed detail is rejected.
    """
    with pytest.raises(ValueError, match="non-string operationDetails orderId"):
        _walutomat_operation_detail([{"key": "orderId", "value": 123}], "orderId")


def test_walutomat_operation_detail_duplicate_key_raises() -> None:
    """Given: An operationDetails array containing two ``orderId`` entries.

    When: ``_walutomat_operation_detail`` resolves ``orderId``,
    Then: ``ValueError`` is raised so conflicting duplicate identity keys cannot hide.
    """
    details = [
        {"key": "orderId", "value": "ord-4"},
        {"key": "orderId", "value": "foreign-ord"},
    ]
    with pytest.raises(ValueError, match="duplicate operationDetails key"):
        _walutomat_operation_detail(details, "orderId")


def test_parse_walutomat_history_item_full() -> None:
    """Given: A complete MARKET_FX account/history row.

    When: It is parsed,
    Then: Every typed field, the order id, and the transaction id are populated.
    """
    item = _parse_walutomat_history_item(
        {
            "historyItemId": 100,
            "operationType": "MARKET_FX",
            "operationAmount": "6",
            "balanceAfter": "106",
            "currency": "EUR",
            "transactionId": "T1",
            "orderedBy": "API/key",
            "submitId": "cid-1",
            "operationDetails": [{"key": "orderId", "value": "O1"}],
        }
    )
    assert isinstance(item, VenueAccountHistoryItem)
    assert item.item_id == 100
    assert item.operation_type == "MARKET_FX"
    assert item.operation_amount == Decimal("6")
    assert item.balance_after == Decimal("106")
    assert item.transaction_id == "T1"
    assert item.ordered_by == "API/key"
    assert item.order_id == "O1"
    assert item.submit_id == "cid-1"


def test_parse_walutomat_history_item_missing_optional_fields_default() -> None:
    """Given: A non-order row without orderedBy, transactionId, or order details.

    When: It is parsed,
    Then: ordered_by defaults empty and the ids are None (unattributed).
    """
    item = _parse_walutomat_history_item(
        {
            "historyItemId": 42,
            "operationType": "PAYIN",
            "operationAmount": "1000",
            "balanceAfter": "1000",
            "currency": "PLN",
        }
    )
    assert item.transaction_id is None
    assert item.ordered_by == ""
    assert item.order_id is None


def test_parse_walutomat_exec_id_active_and_terminal() -> None:
    """Given: Active and terminal Walutomat exec ids, including a UUID order id.

    When: They are parsed,
    Then: The order id, basis-unit cumulative, and terminal flag are recovered.
    """
    assert _parse_walutomat_exec_id("wal-2035e361-e672-457a-9c3c-0e86e5ff54d6-c600000000") == (
        "2035e361-e672-457a-9c3c-0e86e5ff54d6",
        600000000,
        False,
    )
    assert _parse_walutomat_exec_id("wal-ord-9-c400000000-t") == ("ord-9", 400000000, True)


def test_parse_walutomat_exec_id_last_c_is_the_cumulative() -> None:
    """Given: An order id that itself contains ``-c``.

    When: The exec id is parsed,
    Then: The LAST ``-c`` (the cumulative's) splits it, not an earlier one.
    """
    assert _parse_walutomat_exec_id("wal-abc-c5-c100") == ("abc-c5", 100, False)


def test_parse_walutomat_exec_id_rejects_foreign_or_malformed() -> None:
    """Given: Non-Walutomat or malformed exec ids.

    When: They are parsed,
    Then: None is returned so they fail the witness bijection closed.
    """
    assert _parse_walutomat_exec_id("kraken-abc") is None
    assert _parse_walutomat_exec_id("wal-abc") is None
    assert _parse_walutomat_exec_id("wal--c100") is None
    assert _parse_walutomat_exec_id("wal-ord-cXYZ") is None


def test_parse_execution_exec_id_delegates_to_the_module_parser() -> None:
    """Given: A Walutomat client and an active exec id.

    When: parse_execution_exec_id is called,
    Then: It returns the decoded components via the module parser.
    """
    client = WalutomatExchangeClient()
    assert client.parse_execution_exec_id("wal-ord-1-c500000000") == ("ord-1", 500000000, False)


def test_parse_walutomat_recon_exec_id_decodes_live_and_variants() -> None:
    """Given: The executor's corrective ``recon-{oid}-c{cumulative!r}`` ids.

    When: They are parsed,
    Then: The order id and basis-unit cumulative are recovered, never terminal, with
        the LAST ``-c`` splitting an order id that itself contains ``-c``.
    """
    assert _parse_walutomat_recon_exec_id("recon-060903a6-8bdf-4adb-8108-97e09e7030a6-c20.04") == (
        "060903a6-8bdf-4adb-8108-97e09e7030a6",
        2004000000,
        False,
    )
    assert _parse_walutomat_recon_exec_id("recon-ord-c2.0") == ("ord", 200000000, False)
    assert _parse_walutomat_recon_exec_id("recon-ord-c1e-08") == ("ord", 1, False)
    assert _parse_walutomat_recon_exec_id("recon-aaaa-c111-bbbb-c20.04") == (
        "aaaa-c111-bbbb",
        2004000000,
        False,
    )


def test_parse_walutomat_recon_exec_id_fails_closed() -> None:
    """Given: Foreign or malformed recon ids.

    When: They are parsed,
    Then: None is returned so a corrupt or non-canonical id fails the bijection closed.
    """
    assert _parse_walutomat_recon_exec_id("wal-x-c1") is None
    assert _parse_walutomat_recon_exec_id("x") is None
    assert _parse_walutomat_recon_exec_id("recon-oid") is None
    assert _parse_walutomat_recon_exec_id("recon--c5.0") is None
    assert _parse_walutomat_recon_exec_id("recon-oid-c") is None
    assert _parse_walutomat_recon_exec_id("recon-oid-cabc") is None
    assert _parse_walutomat_recon_exec_id("recon-oid-cinf") is None
    assert _parse_walutomat_recon_exec_id("recon-oid-cnan") is None
    assert _parse_walutomat_recon_exec_id("recon-oid-c-5.0") is None
    assert _parse_walutomat_recon_exec_id("recon-oid-c20.040") is None


def test_parse_execution_exec_id_accepts_both_wal_and_recon_schemes() -> None:
    """Given: A Walutomat client and ids from both emission schemes.

    When: parse_execution_exec_id is called,
    Then: Streamed ``wal-`` and corrective ``recon-`` ids both decode, foreign ids do
        not, so a corrective-booked instant fill witnesses like a streamed one.
    """
    client = WalutomatExchangeClient()
    assert client.parse_execution_exec_id("wal-ord-1-c500000000") == ("ord-1", 500000000, False)
    assert client.parse_execution_exec_id("recon-ord-2-c20.04") == ("ord-2", 2004000000, False)
    assert client.parse_execution_exec_id("kraken-abc") is None


def test_recon_and_streamed_ids_decode_to_identical_witness_components() -> None:
    """Given: The same fill expressed as a committed recon id and a streamed wal id.

    When: Both are decoded,
    Then: They yield identical witness components and the basis units round-trip to the
        venue's reported base volume — the frozen recon row seals exactly as a streamed
        fill would.
    """
    order_id = "060903a6-8bdf-4adb-8108-97e09e7030a6"
    client = WalutomatExchangeClient()
    streamed = _parse_walutomat_exec_id(_walutomat_exec_id(order_id, 20.04))
    assert client.parse_execution_exec_id(f"recon-{order_id}-c20.04") == streamed
    assert streamed == (order_id, 2004000000, False)
    assert decode_execution_cumulative(2004000000) == Decimal("20.04")


@pytest.mark.asyncio
async def test_read_account_history_tip_full_page_is_not_genesis() -> None:
    """Given: A page exactly at the requested limit.

    When: read_account_history_tip is called with limit 2,
    Then: reached_genesis is False — older history may exist beyond the page.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    rows = [
        {
            "historyItemId": item_id,
            "ts": "2026-11-01T10:00:00Z",
            "operationType": "PAYIN",
            "operationAmount": "10",
            "balanceAfter": "10",
            "currency": "PLN",
        }
        for item_id in (99, 100)
    ]
    get_resp = StubResponse({"success": True, "result": rows})
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    tip = await client.read_account_history_tip(2)
    assert tip is not None
    assert tip.reached_genesis is False


def test_parse_walutomat_decimal_grouped_amount_raises() -> None:
    """Given: A digit-grouped amount whose tokens are all numeric.

    When: It is parsed,
    Then: ValueError is raised rather than silently truncating to the first group.
    """
    with pytest.raises(ValueError, match="ambiguous Walutomat amount"):
        _parse_walutomat_decimal("1 234.56")
    with pytest.raises(ValueError, match="ambiguous Walutomat amount"):
        _parse_walutomat_decimal("1 234.56 PLN")


def _snapshot_with_counter(
    *,
    filled: str = "6",
    counter: str | None = "30.30",
    side: OrderSideEnum = OrderSideEnum.BUY,
    price: float = 5.10,
    status: ExchangeOrderStatusEnum = ExchangeOrderStatusEnum.OPEN,
) -> ExchangeOrderSnapshot:
    """Build an order snapshot carrying two-sided cumulative fill truth."""
    return ExchangeOrderSnapshot(
        id="ord-cf",
        client_order_id="cid-cf",
        symbol="EUR-PLN",
        side=side,
        type=ExchangeOrderTypeEnum.LIMIT,
        amount=10.0,
        price=price,
        status=status,
        filled=float(filled),
        remaining=10.0 - float(filled),
        timestamp=0.0,
        filled_decimal=filled,
        counter_filled=float(counter) if counter is not None else None,
        counter_filled_decimal=counter,
    )


def test_parse_walutomat_order_carries_the_counter_cumulative() -> None:
    """Given: BUY and SELL order payloads with both cumulative sides.

    When: They are parsed,
    Then: filled stays the side-specific base cumulative and counter_filled
        carries the opposite side, exactly.
    """
    buy = WalutomatExchangeClient._parse_walutomat_order(
        {
            "orderId": "O1",
            "buySell": "BUY",
            "currencyPair": "EURPLN",
            "volume": "10",
            "limitPrice": "5.10",
            "status": "ACTIVE",
            "boughtAmount": "6",
            "soldAmount": "30.30",
        }
    )
    assert buy.filled == 6.0
    assert buy.counter_filled_decimal == "30.30"
    sell = WalutomatExchangeClient._parse_walutomat_order(
        {
            "orderId": "O2",
            "buySell": "SELL",
            "currencyPair": "EURPLN",
            "volume": "10",
            "limitPrice": "5.10",
            "status": "ACTIVE",
            "boughtAmount": "30.90",
            "soldAmount": "6",
        }
    )
    assert sell.filled == 6.0
    assert sell.counter_filled_decimal == "30.90"


def test_effective_price_first_emission_prices_from_zero() -> None:
    """Given: A first fill snapshot (no previous) with price improvement.

    When: The effective price fields are derived,
    Then: The delta covers the whole cumulative and the price is exact
        counter/filled — better than the 5.10 limit.
    """
    last_qty, last_price, average_price, counter_amount_decimal = (
        walutomat_mod._effective_price_fields(_snapshot_with_counter(), None)
    )
    assert last_qty == 6.0
    assert last_price == 5.05
    assert average_price == 5.05
    assert counter_amount_decimal == "30.30"


def test_effective_price_second_delta_prices_the_increment() -> None:
    """Given: A second partial fill at a different effective price.

    When: The effective price fields are derived against the tracked previous,
    Then: last_price prices ONLY the increment and average_price the VWAP.
    """
    previous = _TrackedOrder(
        order_id="ord-cf",
        cl_ord_id="cid-cf",
        symbol="EUR-PLN",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        amount=10.0,
        filled=6.0,
        price=5.10,
        counter_filled=30.30,
        counter_filled_decimal="30.30",
        filled_decimal="6",
    )
    last_qty, last_price, average_price, counter_amount_decimal = (
        walutomat_mod._effective_price_fields(
            _snapshot_with_counter(filled="10", counter="50.70"), previous
        )
    )
    assert last_qty == 4.0
    assert last_price == 5.10
    assert average_price == 5.07
    assert counter_amount_decimal == "20.40"


def test_effective_price_zero_delta_terminal_omits_last_fields() -> None:
    """Given: A terminal snapshot repeating the tracked cumulative.

    When: The effective price fields are derived,
    Then: last_qty/last_price are omitted (status-only frame) and the
        cumulative VWAP survives.
    """
    previous = _TrackedOrder(
        order_id="ord-cf",
        cl_ord_id="cid-cf",
        symbol="EUR-PLN",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        amount=10.0,
        filled=6.0,
        price=5.10,
        counter_filled=30.30,
        counter_filled_decimal="30.30",
        filled_decimal="6",
    )
    last_qty, last_price, average_price, counter_amount_decimal = (
        walutomat_mod._effective_price_fields(_snapshot_with_counter(), previous)
    )
    assert last_qty is None
    assert last_price is None
    assert average_price == 5.05
    assert counter_amount_decimal is None


def test_effective_price_without_counter_returns_nothing() -> None:
    """Given: A snapshot with no counter cumulative (legacy venue payload).

    When: The effective price fields are derived,
    Then: Everything is None so the caller falls back to the limit price.
    """
    assert walutomat_mod._effective_price_fields(_snapshot_with_counter(counter=None), None) == (
        None,
        None,
        None,
        None,
    )


def test_effective_price_zero_filled_returns_nothing() -> None:
    """Given: A snapshot with counter data but zero filled.

    When: The effective price fields are derived,
    Then: Everything is None (no division by zero).
    """
    assert walutomat_mod._effective_price_fields(
        _snapshot_with_counter(filled="0", counter="0"), None
    ) == (None, None, None, None)


def test_effective_price_previous_without_counter_keeps_only_average() -> None:
    """Given: A tracked previous from before the counter upgrade.

    When: The effective price fields are derived,
    Then: The delta is not derivable (no previous counter) but the cumulative
        VWAP still is.
    """
    previous = _TrackedOrder(
        order_id="ord-cf",
        cl_ord_id="cid-cf",
        symbol="EUR-PLN",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        amount=10.0,
        filled=3.0,
        price=5.10,
    )
    last_qty, last_price, average_price, counter_amount_decimal = (
        walutomat_mod._effective_price_fields(_snapshot_with_counter(), previous)
    )
    assert last_qty is None
    assert last_price is None
    assert average_price == 5.05
    assert counter_amount_decimal is None


def test_effective_price_negative_counter_delta_keeps_only_average() -> None:
    """Given: A counter cumulative that regressed against the tracked previous.

    When: The effective price fields are derived,
    Then: The anomalous delta is refused (no last fields) and the VWAP kept.
    """
    previous = _TrackedOrder(
        order_id="ord-cf",
        cl_ord_id="cid-cf",
        symbol="EUR-PLN",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        amount=10.0,
        filled=3.0,
        price=5.10,
        counter_filled=40.0,
        counter_filled_decimal="40.0",
        filled_decimal="3",
    )
    last_qty, last_price, average_price, counter_amount_decimal = (
        walutomat_mod._effective_price_fields(_snapshot_with_counter(), previous)
    )
    assert last_qty is None
    assert last_price is None
    assert average_price == 5.05
    assert counter_amount_decimal is None


def test_active_execution_update_emits_effective_prices() -> None:
    """Given: An improved fill snapshot with counter data.

    When: The active execution update is built,
    Then: The update carries the effective prices and the counter cumulative,
        never the limit price as economics.
    """
    client = WalutomatExchangeClient()
    update = client._build_active_execution_update(_snapshot_with_counter(), None)
    assert update.last_qty == 6.0
    assert update.last_price == 5.05
    assert update.average_price == 5.05
    assert update.cum_cost == 30.30
    assert update.limit_price == 5.10
    assert update.average_price_decimal is None
    assert update.counter_amount_decimal == "30.30"


def test_active_execution_update_falls_back_to_limit_price_with_warning() -> None:
    """Given: A snapshot without counter data.

    When: The active execution update is built,
    Then: The legacy limit-price shape is preserved (defensive fallback).
    """
    client = WalutomatExchangeClient()
    update = client._build_active_execution_update(_snapshot_with_counter(counter=None), None)
    assert update.last_qty is None
    assert update.last_price is None
    assert update.average_price == 5.10
    assert update.counter_amount_decimal is None


@pytest.mark.asyncio
async def test_resolve_disappeared_closed_with_counter_prices_effectively() -> None:
    """Given: A disappeared order with counter data and a new fill delta.

    When: The terminal is resolved,
    Then: The FILLED event prices the delta effectively (no limit-price
        economics, no warning fallback) and carries the counter cumulative.
    """
    client = WalutomatExchangeClient()
    final = _snapshot_with_counter(
        filled="10", counter="50.70", status=ExchangeOrderStatusEnum.CLOSED
    )

    async def mock_get_order(order_id: str, symbol: str | None = None) -> ExchangeOrderSnapshot:
        return final

    client.get_order = mock_get_order
    tracked = _TrackedOrder(
        order_id="ord-cf",
        cl_ord_id="cid-cf",
        symbol="EUR-PLN",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        amount=10.0,
        filled=6.0,
        price=5.10,
        counter_filled=30.30,
        counter_filled_decimal="30.30",
        filled_decimal="6",
    )
    events = [event async for event in client._resolve_disappeared("ord-cf", tracked)]
    assert len(events) == 1
    assert events[0].order_status is ExchangeOrderStatusEnum.CLOSED
    assert events[0].last_qty == 4.0
    assert events[0].last_price == 5.10
    assert events[0].average_price == 5.07
    assert events[0].cum_cost == 50.70
    assert events[0].counter_amount_decimal == "20.40"


@pytest.mark.asyncio
async def test_resolve_disappeared_canceled_partial_carries_counter() -> None:
    """Given: A disappeared order that canceled after a new partial fill delta.

    When: The terminal is resolved,
    Then: The PARTIALLY_FILLED trade event carries the exact per-fill counter
        amount while the trailing CANCELED event carries no economics.
    """
    client = WalutomatExchangeClient()
    final = _snapshot_with_counter(
        filled="10", counter="50.70", status=ExchangeOrderStatusEnum.CANCELED
    )

    async def mock_get_order(order_id: str, symbol: str | None = None) -> ExchangeOrderSnapshot:
        return final

    client.get_order = mock_get_order
    tracked = _TrackedOrder(
        order_id="ord-cf",
        cl_ord_id="cid-cf",
        symbol="EUR-PLN",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        amount=10.0,
        filled=6.0,
        price=5.10,
        counter_filled=30.30,
        counter_filled_decimal="30.30",
        filled_decimal="6",
    )
    events = [event async for event in client._resolve_disappeared("ord-cf", tracked)]
    assert len(events) == 2
    assert events[0].exec_type == "trade"
    assert events[0].last_qty == 4.0
    assert events[0].counter_amount_decimal == "20.40"
    assert events[1].exec_type == "canceled"
    assert events[1].counter_amount_decimal is None


def test_effective_price_zero_counter_delta_keeps_only_average() -> None:
    """Given: A filled delta whose counter cumulative did not advance.

    When: The effective price fields are derived,
    Then: The last fields are omitted (a zero price would poison the executor's
        economics gate and drop the fill) and the VWAP survives.
    """
    previous = _TrackedOrder(
        order_id="ord-cf",
        cl_ord_id="cid-cf",
        symbol="EUR-PLN",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        amount=10.0,
        filled=5.99,
        price=5.10,
        counter_filled=30.30,
        counter_filled_decimal="30.30",
        filled_decimal="5.99",
    )
    last_qty, last_price, average_price, counter_amount_decimal = (
        walutomat_mod._effective_price_fields(_snapshot_with_counter(), previous)
    )
    assert last_qty is None
    assert last_price is None
    assert average_price == 5.05
    assert counter_amount_decimal is None


def test_effective_price_zero_counter_cumulative_returns_nothing() -> None:
    """Given: A snapshot whose counter cumulative is zero despite a fill.

    When: The effective price fields are derived,
    Then: Everything is None so the caller falls back to the limit price —
        a zero VWAP must never bypass the fallback.
    """
    assert walutomat_mod._effective_price_fields(_snapshot_with_counter(counter="0"), None) == (
        None,
        None,
        None,
        None,
    )


def _history_row(item_id: int) -> dict[str, Any]:
    """Build one minimal PAYIN account/history row for range-walk tests."""
    return {
        "historyItemId": item_id,
        "operationType": "PAYIN",
        "operationAmount": "10",
        "balanceAfter": "10",
        "currency": "PLN",
    }


@pytest.mark.asyncio
async def test_read_account_history_range_multi_page_walk_concatenates_pages() -> None:
    """Given: A range whose rows span one full page and one short page.

    When: read_account_history_range walks with item_limit 2,
    Then: Both signed GETs carry the advancing exclusive continueFrom cursor
        with itemLimit and sortOrder=ASC, and the pages concatenate in order.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    stub = StubAsyncClient(
        get_responses=[
            StubResponse({"success": True, "result": [_history_row(101), _history_row(102)]}),
            StubResponse({"success": True, "result": [_history_row(103)]}),
        ]
    )
    client._http_client = cast(httpx.AsyncClient, stub)
    rows = await client.read_account_history_range(100, 1000, item_limit=2)
    assert rows is not None
    assert [item.item_id for item in rows] == [101, 102, 103]
    assert "continueFrom=100&itemLimit=2&sortOrder=ASC" in stub.get_calls[0][0]
    assert "continueFrom=102&itemLimit=2&sortOrder=ASC" in stub.get_calls[1][0]


@pytest.mark.asyncio
async def test_read_account_history_range_row_above_upto_ends_walk_excluded() -> None:
    """Given: A page whose last row lies above the inclusive upper bound.

    When: read_account_history_range walks up to item id 102,
    Then: The walk ends at the bound and the above-bound row is excluded.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    stub = StubAsyncClient(
        get_responses=[
            StubResponse(
                {
                    "success": True,
                    "result": [_history_row(101), _history_row(102), _history_row(103)],
                }
            )
        ]
    )
    client._http_client = cast(httpx.AsyncClient, stub)
    rows = await client.read_account_history_range(100, 102)
    assert rows is not None
    assert [item.item_id for item in rows] == [101, 102]
    assert len(stub.get_calls) == 1


@pytest.mark.asyncio
async def test_read_account_history_range_id_not_advancing_returns_none(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Given: A page whose row id does not advance past the exclusive cursor.

    When: read_account_history_range walks the range,
    Then: None is returned (unfaithful walk) and the refusal is a WARNING.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    stub = StubAsyncClient(
        get_responses=[StubResponse({"success": True, "result": [_history_row(100)]})]
    )
    client._http_client = cast(httpx.AsyncClient, stub)
    sink_id = logger.add(caplog.handler, format="{message}", level="DEBUG")
    try:
        with caplog.at_level("DEBUG"):
            rows = await client.read_account_history_range(100, 1000)
    finally:
        logger.remove(sink_id)
    assert rows is None
    warning_records = [r for r in caplog.records if r.levelname == "WARNING"]
    assert any(
        "did not advance" in r.message and "refusing" in r.message for r in warning_records
    ), f"expected refusal WARNING, got {[r.message for r in warning_records]}"


@pytest.mark.asyncio
async def test_read_account_history_range_non_success_envelope_raises() -> None:
    """Given: A non-success account/history envelope on the first page.

    When: read_account_history_range walks the range,
    Then: RuntimeError is raised so the certificate cycle degrades loudly.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse({"success": False})
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    with pytest.raises(RuntimeError, match="did not report success"):
        await client.read_account_history_range(100, 1000)


@pytest.mark.asyncio
async def test_read_account_history_range_non_list_result_raises() -> None:
    """Given: An account/history result that is not a list.

    When: read_account_history_range walks the range,
    Then: ValueError is raised rather than coercing a malformed payload.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    get_resp = StubResponse({"success": True, "result": {"not": "a list"}})
    client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[get_resp]))
    with pytest.raises(ValueError, match="not a list"):
        await client.read_account_history_range(100, 1000)


@pytest.mark.asyncio
async def test_read_account_history_range_page_cap_returns_partial_walk() -> None:
    """Given: A full below-bound page and an exhausted one-page cap.

    When: read_account_history_range walks with max_pages 1,
    Then: The partial walk is returned as-is — the pure validator, not the
        adapter, owns the reached-the-bound refusal.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    stub = StubAsyncClient(
        get_responses=[StubResponse({"success": True, "result": [_history_row(101)]})]
    )
    client._http_client = cast(httpx.AsyncClient, stub)
    rows = await client.read_account_history_range(100, 1000, item_limit=1, max_pages=1)
    assert rows is not None
    assert [item.item_id for item in rows] == [101]
    assert len(stub.get_calls) == 1


def test_parse_walutomat_history_item_correcting_entry_flag() -> None:
    """Given: One row flagged correctingEntry true and one without the key.

    When: They are parsed,
    Then: correcting_entry is True for the flagged row and False when absent.
    """
    flagged = dict(_history_row(7), correctingEntry=True)
    assert _parse_walutomat_history_item(flagged).correcting_entry is True
    assert _parse_walutomat_history_item(_history_row(8)).correcting_entry is False


def _best_offer(
    bid: float | None = 4.3107,
    ask: float | None = 4.3157,
    forex: float | None = 4.3166,
) -> WalutomatBestOffer:
    """Build a bestOffers payload defaulting to the production quote shape.

    Args:
        bid: Value for ``bid_now``.
        ask: Value for ``ask_now``.
        forex: Value for the unread ``forex_now`` reference rate.

    Returns:
        A WalutomatBestOffer carrying exactly those three values.
    """
    return WalutomatBestOffer(bid_now=bid, ask_now=ask, forex_now=forex)


def _market_pair(offer: WalutomatBestOffer, pair: str = "EUR_PLN") -> WalutomatMarketPair:
    """Wrap a bestOffers payload in a market pair without going through the API filter.

    Args:
        offer: The bestOffers payload to carry.
        pair: Walutomat-format pair name.

    Returns:
        A WalutomatMarketPair built directly, below the one-sided-pair filter.
    """
    return WalutomatMarketPair(pair=pair, bestOffers=offer)


@pytest.mark.asyncio
async def test_production_shape_marks_the_same_mid_at_all_three_sites() -> None:
    """Given: The production quote shape measured on 2026-07-25 15:58.

    When: The ticker builder, the polling path and get_ticker each run on it,
    Then: All three carry the mid 4.3132 with no drift, and none carries the
        reference rate 4.3166 that used to occupy every price slot.
    """
    offer = _best_offer()
    quote = walutomat_quote(offer)
    assert quote is not None
    assert math.isclose(quote.mark, 4.3132, rel_tol=1e-9)

    client = WalutomatExchangeClient()
    built = client._build_ticker_from_pair("EUR-PLN", quote)
    assert math.isclose(built.last, 4.3132, rel_tol=1e-9)

    await client._process_polling_data({"EUR_PLN": _market_pair(offer)}, {"EUR_PLN": "EUR-PLN"})
    assert math.isclose(client._tick_buffers["EUR-PLN"][0][1], 4.3132, rel_tol=1e-9)

    rest = WalutomatExchangeClient()
    payload: list[dict[str, Any]] = [
        {
            "pair": "EUR_PLN",
            "bestOffers": {"bid_now": 4.3107, "ask_now": 4.3157, "forex_now": 4.3166},
        }
    ]
    rest._http_client = cast(
        httpx.AsyncClient, StubAsyncClient(get_responses=[StubResponse(payload)])
    )
    snapshot = await rest.get_ticker("EUR-PLN")
    assert math.isclose(snapshot.last, 4.3132, rel_tol=1e-9)
    assert not math.isclose(snapshot.last, 4.3166, rel_tol=1e-9)


@pytest.mark.asyncio
async def test_mark_moves_when_the_book_moves_and_forex_now_is_frozen() -> None:
    """Given: Four polls whose bid/ask move while forex_now never changes.

    When: The polling path processes each of them,
    Then: The tick buffer holds four DISTINCT marks and none equals the frozen
        reference rate. This is the unit-level form of the six-hour production
        measurement where bid took 14 values, ask 18, and last exactly one.
    """
    client = WalutomatExchangeClient()
    books = [(4.3107, 4.3157), (4.3111, 4.3161), (4.3098, 4.3148), (4.3120, 4.3170)]
    for bid, ask in books:
        offer = _best_offer(bid=bid, ask=ask, forex=4.3166)
        await client._process_polling_data({"EUR_PLN": _market_pair(offer)}, {"EUR_PLN": "EUR-PLN"})
    marks = [price for _, price in client._tick_buffers["EUR-PLN"]]
    assert len(marks) == len(books)
    assert len(set(marks)) == len(books)
    assert all(not math.isclose(mark, 4.3166, rel_tol=1e-9) for mark in marks)


@pytest.mark.asyncio
async def test_mark_is_frozen_when_the_book_is_frozen_and_forex_now_moves() -> None:
    """Given: Four polls whose bid/ask never change while forex_now varies.

    When: The polling path processes each of them,
    Then: The tick buffer holds exactly ONE distinct mark. A dispersion count
        alone would still pass if the mark were re-derived from a moving
        forex_now; this is the assertion that would not.
    """
    client = WalutomatExchangeClient()
    for forex in (4.3166, 4.3201, 4.3050, 4.3312):
        offer = _best_offer(bid=4.3107, ask=4.3157, forex=forex)
        await client._process_polling_data({"EUR_PLN": _market_pair(offer)}, {"EUR_PLN": "EUR-PLN"})
    marks = {price for _, price in client._tick_buffers["EUR-PLN"]}
    assert marks == {4.3132}


def test_from_api_response_drops_a_one_sided_pair() -> None:
    """Given: A payload whose EUR_PLN entry has a null bid.

    When: from_api_response parses it,
    Then: The one-sided pair is dropped and the two-sided pair survives.
    """
    response = WalutomatMarketResponse.from_api_response(
        [
            {"pair": "EUR_PLN", "bestOffers": {"bid_now": None, "ask_now": 4.3157}},
            {
                "pair": "USD_PLN",
                "bestOffers": {"bid_now": 3.9512, "ask_now": 3.9556, "forex_now": 3.9571},
            },
        ]
    )
    assert [pair.pair for pair in response.pairs] == ["USD_PLN"]


@pytest.mark.asyncio
async def test_one_sided_book_below_the_upstream_filter_emits_nothing() -> None:
    """Given: A market pair built DIRECTLY with a null bid, bypassing the filter.

    When: The polling path processes it,
    Then: No ticker is enqueued, no tick buffer entry is created, no exception
        escapes, and no fabricated 0.0 reaches any price slot.
    """
    client = WalutomatExchangeClient()
    offer = _best_offer(bid=None)
    await client._process_polling_data({"EUR_PLN": _market_pair(offer)}, {"EUR_PLN": "EUR-PLN"})
    assert client._tick_queue.empty()
    assert client._tick_buffers == {}
    assert client._refused_marks == {"EUR-PLN"}


@pytest.mark.parametrize(
    ("bid", "ask"),
    [
        (0.0, 4.3157),
        (-4.3107, 4.3157),
        (float("nan"), 4.3157),
        (float("inf"), 4.3157),
        (None, 4.3157),
        (4.3107, 0.0),
        (4.3107, -4.3157),
        (4.3107, float("nan")),
        (4.3107, float("inf")),
        (4.3107, None),
    ],
)
def test_walutomat_quote_refuses_non_positive_finite_sides(
    bid: float | None, ask: float | None
) -> None:
    """Given: A book whose bid or ask is zero, negative, NaN, infinite or absent.

    When: walutomat_quote inspects it,
    Then: It refuses. is_positive_finite is strictly stronger than the upstream
        `is not None` filter, so these are new holes relative to the old code.
    """
    assert walutomat_quote(_best_offer(bid=bid, ask=ask)) is None


def test_walutomat_quote_refuses_crossed_book_and_accepts_locked_book() -> None:
    """Given: One crossed book (bid > ask) and one locked book (bid == ask).

    When: walutomat_quote inspects each,
    Then: The crossed book is refused because its midpoint is not a price, and
        the locked book is accepted with the mark equal to both sides.
    """
    assert walutomat_quote(_best_offer(bid=4.3157, ask=4.3107)) is None
    locked = walutomat_quote(_best_offer(bid=4.3132, ask=4.3132))
    assert locked is not None
    assert locked.mark == locked.bid == locked.ask == 4.3132


def test_walutomat_quote_relative_spread_ceiling_is_a_boundary_not_a_major_filter() -> None:
    """Given: Books whose relative spread straddles the degenerate-book ceiling.

    When: walutomat_quote inspects each,
    Then: Just under the ceiling is accepted and just over is refused, while
        the production EUR-PLN spread of 11.6 bps passes with room to spare.
    """
    mid = 1.0
    under_half = mid * WALUTOMAT_MAX_RELATIVE_SPREAD * 0.499
    over_half = mid * WALUTOMAT_MAX_RELATIVE_SPREAD * 0.501
    assert walutomat_quote(_best_offer(bid=mid - under_half, ask=mid + under_half)) is not None
    assert walutomat_quote(_best_offer(bid=mid - over_half, ask=mid + over_half)) is None
    assert walutomat_quote(_best_offer()) is not None


@pytest.mark.parametrize(
    ("bid", "ask"),
    [
        (None, 4.3157),
        (4.3107, None),
        (4.3157, 4.3107),
        (0.01, 4.31),
        (4.3107, 4.3157),
        (4.3132, 4.3132),
    ],
)
def test_quote_refusal_reason_agrees_with_the_quote_decision(
    bid: float | None, ask: float | None
) -> None:
    """Given: Books spanning every refusal and two accepted shapes.

    When: walutomat_quote and walutomat_quote_refusal both inspect them,
    Then: A reason is present exactly when a quote is absent, so the logged
        message can never describe a decision that was not taken.
    """
    offer = _best_offer(bid=bid, ask=ask)
    assert (walutomat_quote(offer) is None) is (walutomat_quote_refusal(offer) is not None)


@pytest.mark.asyncio
async def test_refusal_logs_once_on_entry_and_once_on_recovery(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Given: Three polls — refused, still refused, then recovered.

    When: The polling path processes them in order,
    Then: Exactly one refusal warning is emitted (not one per poll across 44
        pairs), one recovery info is emitted, and the latch is released.
    """
    client = WalutomatExchangeClient()
    sink_id = logger.add(caplog.handler, format="{message}", level="DEBUG")
    try:
        with caplog.at_level("DEBUG"):
            for offer in (_best_offer(bid=None), _best_offer(bid=None), _best_offer()):
                await client._process_polling_data(
                    {"EUR_PLN": _market_pair(offer)}, {"EUR_PLN": "EUR-PLN"}
                )
    finally:
        logger.remove(sink_id)
    refusals = [r for r in caplog.records if "mark refused" in r.message]
    recoveries = [r for r in caplog.records if "mark recovered" in r.message]
    assert len(refusals) == 1
    assert refusals[0].levelname == "WARNING"
    assert "bid_now=None" in refusals[0].message
    assert "not a positive finite number" in refusals[0].message
    assert len(recoveries) == 1
    assert recoveries[0].levelname == "INFO"
    assert client._refused_marks == set()


@pytest.mark.asyncio
async def test_get_ticker_refuses_an_unusable_quote_with_a_distinct_message() -> None:
    """Given: A connected client whose only pair carries a crossed book.

    When: get_ticker is called for it,
    Then: ValueError names the unusable quote rather than a missing symbol, and
        no snapshot with a fabricated price is returned.
    """
    payload: list[dict[str, Any]] = [
        {
            "pair": "EUR_PLN",
            "bestOffers": {"bid_now": 4.3157, "ask_now": 4.3107, "forex_now": 4.3166},
        }
    ]
    client = WalutomatExchangeClient()
    client._http_client = cast(
        httpx.AsyncClient, StubAsyncClient(get_responses=[StubResponse(payload)])
    )
    with pytest.raises(ValueError, match="has no usable two-sided quote"):
        await client.get_ticker("EUR-PLN")


def test_ticker_reports_honest_zeros_for_unreported_fields() -> None:
    """Given: An accepted production-shaped quote.

    When: The ticker is built from it,
    Then: The 24-hour columns and the size/volume columns are honest zeros —
        an instantaneous price in a 24h-extreme column is a fabrication.
    """
    quote = walutomat_quote(_best_offer())
    assert quote is not None
    ticker = WalutomatExchangeClient()._build_ticker_from_pair("EUR-PLN", quote)
    assert ticker.vwap == 0.0
    assert ticker.low == 0.0
    assert ticker.high == 0.0
    assert ticker.volume == 0.0
    assert ticker.bid_qty == 0.0
    assert ticker.ask_qty == 0.0
    assert ticker.change == 0.0
    assert ticker.change_pct == 0.0


@pytest.mark.asyncio
async def test_candle_from_moving_mids_is_not_flat_and_reports_no_trades() -> None:
    """Given: A tick buffer holding four distinct mids inside one minute.

    When: The 1m candle is built from it,
    Then: Open, high, low and close are four distinct values — O==H==L==C is no
        longer structural — and trades is 0 because polls are not trades.
    """
    client = WalutomatExchangeClient()
    ticks = [(1.0, 4.3132), (2.0, 4.3145), (3.0, 4.3121), (4.0, 4.3138)]
    await client._build_candle_for_symbol("EUR-PLN", ticks, 0, 60)
    candle = client._candle_queue.get_nowait()
    assert {candle.open, candle.high, candle.low, candle.close} == {
        4.3132,
        4.3145,
        4.3121,
        4.3138,
    }
    assert candle.trades == 0


def test_measured_try_pln_book_is_accepted_by_the_recalibrated_ceiling() -> None:
    """Given: The TRY-PLN book measured in production — bid 0.0754 / ask 0.0850.

    When: walutomat_quote inspects it,
    Then: It is ACCEPTED and marks on 0.0802. Its relative spread is 1197 bps,
        the widest of the venue's 44 pairs and 60x the retired 0.02 ceiling
        that silenced this pair on the day the mid convention shipped. Wide
        spreads are this venue's normal condition, not a pathology.
    """
    quote = walutomat_quote(_best_offer(bid=0.0754, ask=0.0850, forex=0.0799))
    assert quote is not None
    assert quote.mark == pytest.approx(0.0802)
    relative_spread = (quote.ask - quote.bid) / quote.mark
    assert relative_spread == pytest.approx(0.1197, abs=1e-4)
    assert relative_spread > 0.02


def test_dust_order_book_is_refused_by_the_recalibrated_ceiling() -> None:
    """Given: A peer-to-peer book whose only bid is dust — 0.01 against ask 4.31.

    When: walutomat_quote inspects it,
    Then: It is REFUSED. The book is positive, finite and uncrossed, so it
        passes all three structural refusals, and its midpoint of 2.16 is ~50%
        off any real price. Every consumer of this mark is monotone — trailing
        stops ratchet, the equity peaks are max() — so such a mid would ratchet
        a phantom breach into a real forced close or a permanent phantom
        drawdown. A refusal hole costs one stale minute; a wrong value in a
        ratchet costs state that never recovers by market action.
    """
    assert walutomat_quote(_best_offer(bid=0.01, ask=4.31)) is None


def test_refusal_counter_counts_every_poll_and_survives_recovery() -> None:
    """Given: Three refused polls, one recovery and one further refusal.

    When: The refusal report is read after each phase,
    Then: The counter counts POLLS (not transitions), the latch and the clock
        clear on recovery, and the cumulative count is NOT reset — a pair that
        flaps between usable and refused books keeps its evidence.
    """
    client = WalutomatExchangeClient()
    for _ in range(3):
        client._note_refused_mark("TRY-PLN", _best_offer(bid=0.01, ask=4.31))
    assert client.mark_refusal_report().counts == {"TRY-PLN": 3}
    assert client.mark_refusal_report().symbols == ("TRY-PLN",)
    client._note_recovered_mark("TRY-PLN")
    recovered = client.mark_refusal_report()
    assert recovered.symbols == ()
    assert recovered.seconds == {}
    assert recovered.counts == {"TRY-PLN": 3}
    assert recovered.escalated is False
    client._note_refused_mark("TRY-PLN", _best_offer(bid=0.01, ask=4.31))
    assert client.mark_refusal_report().counts == {"TRY-PLN": 4}


def test_refusal_report_escalates_only_after_the_warning_duration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Given: One symbol refused continuously across a moving monotonic clock.

    When: The refusal report is read just below and just above the warning
        duration,
    Then: Only the second read escalates. The bound sits well above the venue's
        longest observed healthy silence, so a transiently wide book never
        degrades the feed while a chronic refusal always does.
    """
    clock = 1000.0
    monkeypatch.setattr(
        walutomat_mod, "time", SimpleNamespace(monotonic=lambda: clock, time=lambda: clock)
    )
    client = WalutomatExchangeClient()
    client._note_refused_mark("TRY-PLN", _best_offer(bid=0.01, ask=4.31))
    clock = 1000.0 + walutomat_mod.WALUTOMAT_REFUSAL_WARNING_SECONDS - 1.0
    below = client.mark_refusal_report()
    assert below.escalated is False
    assert below.seconds == {"TRY-PLN": int(walutomat_mod.WALUTOMAT_REFUSAL_WARNING_SECONDS) - 1}
    clock = 1000.0 + walutomat_mod.WALUTOMAT_REFUSAL_WARNING_SECONDS
    above = client.mark_refusal_report()
    assert above.escalated is True
    assert above.seconds == {"TRY-PLN": int(walutomat_mod.WALUTOMAT_REFUSAL_WARNING_SECONDS)}


@pytest.mark.asyncio
async def test_refusal_report_is_empty_on_a_healthy_poll() -> None:
    """Given: A client that has only ever seen a usable book.

    When: The refusal report is read,
    Then: It is empty and not escalated, so the heartbeat carries the keys
        with nothing in them rather than omitting them until something breaks.
    """
    client = WalutomatExchangeClient()
    await client._process_polling_data(
        {"EUR_PLN": _market_pair(_best_offer())}, {"EUR_PLN": "EUR-PLN"}
    )
    report = client.mark_refusal_report()
    assert report.symbols == ()
    assert report.counts == {}
    assert report.seconds == {}
    assert report.fractions == {}
    assert report.escalated is False


def _freeze_walutomat_clock(monkeypatch: pytest.MonkeyPatch, clock: list[float]) -> None:
    """Point the walutomat module's ``time`` at a caller-advanced clock.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        clock: Single-element list holding the current monotonic instant, so a
            test can advance time by mutating ``clock[0]``.

    Returns:
        None.
    """
    monkeypatch.setattr(
        walutomat_mod,
        "time",
        SimpleNamespace(monotonic=lambda: clock[0], time=lambda: clock[0]),
    )


@pytest.mark.asyncio
async def test_a_pair_absent_from_the_payload_is_latched_as_refused(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Given: A subscribed pair that has vanished from the venue payload.

    When: The polling path processes a sweep that no longer carries it,
    Then: It is latched, counted and clocked exactly like an unusable book,
        and the transition is a WARNING naming the absence. Previously this
        produced a DEBUG line and nothing else — no latch, no count, no
        clock — which is the TRY-PLN blackout shape with zero observability,
        even though the frozen mark and the candle hole are identical.
    """
    client = WalutomatExchangeClient()
    sink_id = logger.add(caplog.handler, format="{message}", level="DEBUG")
    try:
        with caplog.at_level("DEBUG"):
            await client._process_polling_data({}, {"TRY_PLN": "TRY-PLN"})
    finally:
        logger.remove(sink_id)
    report = client.mark_refusal_report()
    assert report.symbols == ("TRY-PLN",)
    assert report.counts == {"TRY-PLN": 1}
    assert list(report.seconds) == ["TRY-PLN"]
    absences = [r for r in caplog.records if "absent from the venue payload" in r.message]
    assert len(absences) == 1
    assert absences[0].levelname == "WARNING"


@pytest.mark.asyncio
async def test_a_persistently_absent_pair_logs_once_and_keeps_counting(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Given: A pair absent twice, present once, then absent inside the cooldown.

    When: The polling path processes the four sweeps,
    Then: Only the first absence is logged — the second is latched and silent,
        and the re-entry after recovery is rate-limited — while every absent
        sweep still bumps the cumulative count. A pair that vanishes for hours
        must not turn the log into one line per poll per pair.
    """
    clock = [1000.0]
    _freeze_walutomat_clock(monkeypatch, clock)
    client = WalutomatExchangeClient()
    present = {"EUR_PLN": _market_pair(_best_offer())}
    symbol_map = {"EUR_PLN": "EUR-PLN"}
    sink_id = logger.add(caplog.handler, format="{message}", level="DEBUG")
    try:
        with caplog.at_level("DEBUG"):
            await client._process_polling_data({}, symbol_map)
            await client._process_polling_data({}, symbol_map)
            await client._process_polling_data(present, symbol_map)
            await client._process_polling_data({}, symbol_map)
    finally:
        logger.remove(sink_id)
    absences = [r for r in caplog.records if "absent from the venue payload" in r.message]
    assert len(absences) == 1
    report = client.mark_refusal_report()
    assert report.counts == {"EUR-PLN": 3}
    assert report.symbols == ("EUR-PLN",)


def test_a_flapping_book_escalates_on_the_windowed_refusal_fraction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Given: A book refused on nine polls out of every ten, for 100 polls.

    When: The refusal report is read,
    Then: It escalates on the windowed FRACTION even though the symbol is not
        currently refused and its longest unbroken streak was 90 s. Recovery
        pops the streak clock, so the streak rule alone can never see a book
        that is unusable almost always but flickers usable often enough — the
        dust-order shape the ceiling docstring describes is exactly such a
        generator, and its transition logs would otherwise be the only signal.
    """
    clock = [1000.0]
    _freeze_walutomat_clock(monkeypatch, clock)
    client = WalutomatExchangeClient()
    offer = _best_offer(bid=0.01, ask=4.31)
    for _ in range(10):
        for _ in range(9):
            client._note_refused_mark("TRY-PLN", offer)
            clock[0] += 10.0
        client._note_recovered_mark("TRY-PLN")
        clock[0] += 10.0
    report = client.mark_refusal_report()
    assert report.symbols == ()
    assert report.seconds == {}
    assert report.counts == {"TRY-PLN": 90}
    assert report.fractions == {"TRY-PLN": pytest.approx(0.9)}
    assert report.escalated is True


def test_the_refusal_fraction_needs_a_minimum_sample_before_it_escalates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Given: Ten refused polls, below the window's minimum sample count.

    When: The refusal report is read,
    Then: No fraction is published and nothing escalates. Without the floor the
        very first refused poll would read as a 100 percent refusal fraction
        and page on a single transiently wide book.
    """
    clock = [1000.0]
    _freeze_walutomat_clock(monkeypatch, clock)
    client = WalutomatExchangeClient()
    for _ in range(10):
        client._note_refused_mark("TRY-PLN", _best_offer(bid=0.01, ask=4.31))
        clock[0] += 10.0
    report = client.mark_refusal_report()
    assert report.counts == {"TRY-PLN": 10}
    assert report.fractions == {}
    assert report.escalated is False


def test_a_clean_window_publishes_no_fraction(monkeypatch: pytest.MonkeyPatch) -> None:
    """Given: A symbol polled well past the minimum sample with no refusals.

    When: The refusal report is read,
    Then: It carries no fraction entry at all. Publishing a zero for every
        healthy pair would bury the one pair that matters under 44 zeroes.
    """
    clock = [1000.0]
    _freeze_walutomat_clock(monkeypatch, clock)
    client = WalutomatExchangeClient()
    for _ in range(walutomat_mod.WALUTOMAT_REFUSAL_WINDOW_MIN_POLLS):
        client._note_recovered_mark("EUR-PLN")
        clock[0] += 10.0
    report = client.mark_refusal_report()
    assert report.fractions == {}
    assert report.escalated is False


def test_poll_outcomes_older_than_the_window_stop_counting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Given: A chronic refusal followed by a full window of usable books.

    When: The refusal report is read after the refusals have aged out,
    Then: The fraction has decayed to zero and the entry disappears, so a
        resolved incident stops degrading the feed instead of pinning it to
        WARNING forever. The cumulative counter still remembers it.
    """
    clock = [1000.0]
    _freeze_walutomat_clock(monkeypatch, clock)
    client = WalutomatExchangeClient()
    for _ in range(walutomat_mod.WALUTOMAT_REFUSAL_WINDOW_MIN_POLLS):
        client._note_refused_mark("TRY-PLN", _best_offer(bid=0.01, ask=4.31))
        clock[0] += 10.0
    assert client.mark_refusal_report().escalated is True
    clock[0] += walutomat_mod.WALUTOMAT_REFUSAL_WINDOW_SECONDS
    for _ in range(walutomat_mod.WALUTOMAT_REFUSAL_WINDOW_MIN_POLLS):
        client._note_recovered_mark("TRY-PLN")
        clock[0] += 10.0
    report = client.mark_refusal_report()
    assert report.fractions == {}
    assert report.escalated is False
    assert report.counts == {"TRY-PLN": walutomat_mod.WALUTOMAT_REFUSAL_WINDOW_MIN_POLLS}


def test_transition_logs_are_rate_limited_per_symbol_and_report_suppression(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Given: A book flapping three times fast, then once past the cooldown.

    When: The transitions are logged,
    Then: Only the first refusal, the first recovery and the post-cooldown
        refusal reach the log, and the last one names the two suppressed
        transitions. Transition-only logging keeps a 44-pair sweep quiet but
        does nothing to bound a flapping pair, which at a 10 s cadence emits
        thousands of lines a day on its own.
    """
    clock = [1000.0]
    _freeze_walutomat_clock(monkeypatch, clock)
    client = WalutomatExchangeClient()
    offer = _best_offer(bid=0.01, ask=4.31)
    sink_id = logger.add(caplog.handler, format="{message}", level="DEBUG")
    try:
        with caplog.at_level("DEBUG"):
            for _ in range(3):
                client._note_refused_mark("TRY-PLN", offer)
                client._note_recovered_mark("TRY-PLN")
                clock[0] += 10.0
            clock[0] += walutomat_mod.WALUTOMAT_TRANSITION_LOG_COOLDOWN_SECONDS
            client._note_refused_mark("TRY-PLN", offer)
    finally:
        logger.remove(sink_id)
    refusals = [r for r in caplog.records if "mark refused" in r.message]
    recoveries = [r for r in caplog.records if "mark recovered" in r.message]
    assert len(refusals) == 2
    assert len(recoveries) == 1
    assert "suppressed" not in refusals[0].message
    assert "[2 further transition(s) suppressed]" in refusals[1].message
    assert client.mark_refusal_report().counts == {"TRY-PLN": 4}


@pytest.mark.parametrize("prefer_vpn", [None, False, True], ids=["unscoped", "private", "vpn"])
async def test_walutomat_market_and_signed_requests_route_by_scope(
    monkeypatch: pytest.MonkeyPatch,
    prefer_vpn: bool | None,
) -> None:
    """Route both kinds of Walutomat traffic according to the executor scope.

    Given: A pool with direct and VPN routes and a Walutomat client with credentials,
    When: The client fetches the market quote and then reads signed balances,
    Then: The executor uses one policy for both requests and unscoped calls use separate classes.
    """
    reset_egress_pool()
    configure_egress_pool(
        EgressPoolConfig(
            enabled=True,
            routes=[
                RouteConfig(id="direct", kind="direct"),
                RouteConfig(id="vpn", kind="socks5", proxy_url="socks5h://egress:1081"),
            ],
        )
    )
    proxies: list[str | None] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """Supply the two vendor payloads without making a socket connection."""
        if request.url.host == "user.walutomat.pl":
            return httpx.Response(
                200, json=[{"pair": "EUR_PLN", "bestOffers": {"bid_now": 4.3, "ask_now": 4.4}}]
            )
        return httpx.Response(200, json={"success": True, "result": []}, request=request)

    def factory(*, proxy: str | None) -> httpx.MockTransport:
        """Record the proxy chosen for each host's HTTP transport."""
        proxies.append(proxy)
        return httpx.MockTransport(respond)

    client = WalutomatExchangeClient(api_key="example")
    monkeypatch.setattr(httpx, "AsyncHTTPTransport", factory)
    monkeypatch.setattr(
        client, "_get_auth_headers", MagicMock(return_value={"X-API-Key": "example"})
    )
    try:
        with contextlib.ExitStack() as stack:
            if prefer_vpn is not None:
                stack.enter_context(
                    executor_egress_scope(
                        exchange="walutomat",
                        operation="client_lifecycle",
                        prefer_vpn=prefer_vpn,
                    )
                )
            await client.connect()
            assert await client.read_native_balances() == []
    finally:
        await client.disconnect()
        reset_egress_pool()
    vpn = "socks5h://egress:1081"
    assert proxies == {None: [vpn, None], False: [None, None], True: [vpn, vpn]}[prefer_vpn]


@pytest.mark.parametrize("redirect_host", ["user.walutomat.pl", "api.walutomat.pl"])
async def test_walutomat_rejects_redirect_without_following_location(
    monkeypatch: pytest.MonkeyPatch,
    redirect_host: str,
) -> None:
    """Stop redirects on both Walutomat transports.

    Given: The public or signed endpoint returns a redirect to another origin.
    When: The client makes the initial request.
    Then: The redirect surfaces as an HTTP error and the location receives no request.
    """
    hosts: list[str] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """Return a redirect on the selected endpoint and record every host."""
        hosts.append(request.url.host)
        if request.url.host == redirect_host:
            return httpx.Response(307, headers={"location": "https://redirect.invalid/receive"})
        return httpx.Response(
            200, json=[{"pair": "EUR_PLN", "bestOffers": {"bid_now": 4.3, "ask_now": 4.4}}]
        )

    monkeypatch.setattr(httpx, "AsyncHTTPTransport", lambda **_kwargs: httpx.MockTransport(respond))
    client = WalutomatExchangeClient(api_key="example")
    monkeypatch.setattr(
        client, "_get_auth_headers", MagicMock(return_value={"X-API-Key": "example"})
    )
    with executor_egress_scope(
        exchange="walutomat", operation="live_order_probe", prefer_vpn=False
    ):
        if redirect_host == "user.walutomat.pl":
            with pytest.raises(ConnectionError) as error:
                await client.connect()
            assert isinstance(error.value.__cause__, httpx.HTTPStatusError)
            assert hosts == [redirect_host]
        else:
            async with client:
                with pytest.raises(httpx.HTTPStatusError) as error_status:
                    await client.read_native_balances()
                assert error_status.value.response.status_code == 307
            assert hosts == ["user.walutomat.pl", redirect_host]


@pytest.mark.parametrize("owner", ["publisher", "one-shot"])
async def test_empty_walutomat_catalog_is_ready_outside_executor(
    monkeypatch: pytest.MonkeyPatch,
    owner: str,
) -> None:
    """Preserve empty-catalog connection behavior for public consumers.

    Given: MarketBrief responds with HTTP 200 and an empty catalog.
    When: A publisher or one-shot connects.
    Then: The connection succeeds and the pair lookup still reports no data.
    """
    stub = StubAsyncClient(get_responses=[StubResponse([])])
    monkeypatch.setattr(httpx, "AsyncClient", lambda **_kwargs: stub)
    client = WalutomatExchangeClient()
    with egress_identity(
        exchange="walutomat", traffic_class="public", owner=owner, operation="client_lifecycle"
    ):
        async with client:
            assert client._running
            with pytest.raises(RuntimeError, match="No data available"):
                client.get_supported_pairs()
    assert stub.closed


async def test_executor_retries_walutomat_proxy_error_and_empty_catalog(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Wait for a usable catalog in executor startup.

    Given: The private route returns a proxy error, an empty catalog, then a valid pair.
    When: The executor connects.
    Then: Startup retries each transient failure and becomes ready on the populated catalog.
    """
    stub = StubAsyncClient(
        get_responses=[
            httpx.ProxyError("proxy temporarily unavailable"),
            StubResponse([]),
            StubResponse([{"pair": "EUR_PLN", "bestOffers": {"bid_now": 4.3, "ask_now": 4.4}}]),
        ]
    )
    sleep = AsyncMock()
    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.catalog_retry._catalog_retry_sleep", sleep
    )
    monkeypatch.setattr(httpx, "AsyncClient", lambda **_kwargs: stub)
    client = WalutomatExchangeClient()
    with executor_egress_scope(
        exchange="walutomat", operation="client_lifecycle", prefer_vpn=False
    ):
        async with client:
            assert client.get_supported_pairs() == ["EUR-PLN"]
    assert [awaited.args for awaited in sleep.await_args_list] == [(5,), (5,)]


async def test_walutomat_connect_preserves_public_route_refusal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A public VPN refusal closes the HTTP client and retains the typed exception.

    Given: A Walutomat startup market request that raises AllRoutesQuarantinedError,
    When: The client connects,
    Then: The typed refusal propagates and the partially initialized HTTP client closes.
    """
    client = WalutomatExchangeClient()
    http_client = MagicMock(aclose=AsyncMock())
    monkeypatch.setattr(httpx, "AsyncClient", MagicMock(return_value=http_client))
    monkeypatch.setattr(
        client,
        "_fetch_market_data",
        AsyncMock(side_effect=AllRoutesQuarantinedError("no VPN")),
    )

    with pytest.raises(AllRoutesQuarantinedError, match="no VPN"):
        await client.connect()

    http_client.aclose.assert_awaited_once_with()
    assert client._http_client is None


@pytest.mark.parametrize("deadline, expected", [(None, 10.0), (60.0, 60.0)])
async def test_walutomat_polls_again_after_waiting_for_public_vpn(
    deadline: float | None, expected: float, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Unavailable VPNs defer the next poll without increasing HTTP error counts.

    Given: A Walutomat poll refused by public egress, with or without a release deadline,
    When: The polling loop handles the refusal,
    Then: It sleeps using the public pool's deadline with the polling interval as
        its floor and leaves the HTTP error count unchanged.
    """
    client = WalutomatExchangeClient(polling_interval=10.0)
    client._running = True
    pool = MagicMock(spec=EgressPool)
    pool.earliest_release_in_seconds.return_value = deadline
    configured = pool if deadline is not None else None
    resolve_public = MagicMock(return_value=pool)

    async def sleep(seconds: float) -> None:
        """End the polling loop after observing the refusal's scheduled delay."""
        assert seconds == expected
        client._running = False

    monkeypatch.setattr(walutomat_mod, "get_egress_pool", lambda: configured)
    monkeypatch.setattr(walutomat_mod, "public_egress_pool", resolve_public)
    monkeypatch.setattr(walutomat_mod.asyncio, "sleep", sleep)
    monkeypatch.setattr(
        client, "_fetch_market_data", AsyncMock(side_effect=AllRoutesQuarantinedError("no VPN"))
    )
    await client._polling_loop(["EUR-PLN"])

    assert client._consecutive_error_count == 0
    resolve_public.assert_called_once_with(configured)
    pool.earliest_release_in_seconds.assert_called_once_with(
        exchange="walutomat", traffic_class="public"
    )


async def test_walutomat_read_active_orders_for_scan_parses_and_rejects_bad_submit_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Active-order scan reader extracts orderId, submitId, and UTC submitTs.

    Given: A WalutomatExchangeClient yielding confirmed active-order dicts with
        string and null ``submitId`` values, and then a non-string ``submitId``,
    When: ``read_active_orders_for_scan`` runs on both streams,
    Then: Valid entries return typed ``WalutomatActiveOrderEntry`` tuples and a
        non-string ``submitId`` raises ``ValueError``.
    """
    client = WalutomatExchangeClient()

    async def valid_rows() -> AsyncIterator[JsonObject]:
        yield {
            "orderId": "ord-active-1",
            "submitId": "sub-1",
            "submitTs": "2026-11-09T09:15:00Z",
        }
        yield {
            "orderId": "ord-active-2",
            "submitId": None,
            "submitTs": "2026-11-09T08:00:00+01:00",
        }

    monkeypatch.setattr(client, "_confirmed_active_orders", valid_rows)
    entries = await client.read_active_orders_for_scan()
    assert len(entries) == 2
    assert entries[0].order_id == "ord-active-1"
    assert entries[0].submit_id == "sub-1"
    assert entries[1].submit_id is None
    assert entries[1].submit_ts == datetime(2026, 11, 9, 7, 0, tzinfo=UTC)

    async def invalid_rows() -> AsyncIterator[JsonObject]:
        yield {
            "orderId": "ord-active-bad",
            "submitId": 12345,
            "submitTs": "2026-11-09T09:15:00Z",
        }

    monkeypatch.setattr(client, "_confirmed_active_orders", invalid_rows)
    with pytest.raises(ValueError, match="non-string submitId"):
        await client.read_active_orders_for_scan()


async def test_walutomat_read_account_history_back_to_pages_and_preserves_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """History scan preserves descending ID order and checks full typed dateFrom rows.

    Given: An authenticated WalutomatExchangeClient whose ``dateFrom`` walk
        returns ``[510, 500]`` then ``[410]`` and whose unfiltered walk pages
        ``[510, 500]``, ``[420 (old), 410 (in)]``, and ``[400 (old)]``, followed
        by a second run where ``dateFrom`` returns a different ``submitId`` on ``500``,
    When: ``read_account_history_back_to`` runs with ``end_item_id=500`` and ``item_limit=2``,
    Then: The first run preserves ``[510, 500, 420, 410, 400]`` in true descending
        ID order with ``date_from_complete=True``, while the content discrepancy
        sets ``date_from_complete=False``.
    """
    client = WalutomatExchangeClient()
    row_510: JsonObject = {
        "historyItemId": 510,
        "ts": "2026-11-10T10:00:00Z",
        "operationType": "PAYIN",
        "operationAmount": "5.00 EUR",
        "balanceAfter": "105.00 EUR",
        "currency": "EUR",
    }
    row_500: JsonObject = {
        "historyItemId": 500,
        "ts": "2026-11-09T10:00:00Z",
        "operationType": "MARKET_FX",
        "operationAmount": "10.00",
        "balanceAfter": "100.00",
        "currency": "EUR",
        "submitId": "sub-1",
        "operationDetails": [{"key": "orderId", "value": "ord-1"}],
    }
    row_420_old: JsonObject = {
        "historyItemId": 420,
        "ts": "2026-07-18T23:59:59Z",
        "operationType": "PAYIN",
        "operationAmount": "30.00",
        "balanceAfter": "90.00",
        "currency": "EUR",
    }
    row_410_in_window: JsonObject = {
        "historyItemId": 410,
        "ts": "2026-07-19T00:05:00Z",
        "operationType": "PAYIN",
        "operationAmount": "10.00",
        "balanceAfter": "60.00",
        "currency": "EUR",
    }
    row_400_old: JsonObject = {
        "historyItemId": 400,
        "ts": "2026-07-18T23:00:00Z",
        "operationType": "PAYIN",
        "operationAmount": "50.00",
        "balanceAfter": "50.00",
        "currency": "EUR",
    }
    pages: list[JsonObject] = [
        {"success": True, "result": [row_510, row_500]},
        {"success": True, "result": [row_410_in_window]},
        {"success": True, "result": [row_510, row_500]},
        {"success": True, "result": [row_420_old, row_410_in_window]},
        {"success": True, "result": [row_400_old]},
    ]
    seen_urls: list[str] = []

    async def fake_get(url: str, headers: dict[str, str]) -> SimpleNamespace:
        seen_urls.append(url)
        assert headers["X-API-Key"] == "key"
        payload = pages.pop(0)
        return SimpleNamespace(raise_for_status=lambda: None, json=lambda: payload)

    monkeypatch.setattr(client, "_require_authenticated", lambda: SimpleNamespace(get=fake_get))
    monkeypatch.setattr(client, "_acquire_rest_slot", AsyncMock())
    monkeypatch.setattr(
        client,
        "_get_auth_headers",
        lambda endpoint, body: {"X-API-Key": "key", "endpoint": endpoint},
    )

    since = datetime(2026, 7, 19, 0, 0, tzinfo=UTC)
    window = await client.read_account_history_back_to(
        since, end_item_id=500, item_limit=2, max_pages=5
    )

    assert len(seen_urls) == 5
    assert "dateFrom=2026-07-19T00%3A00%3A00Z" in seen_urls[0]
    assert [row.item.item_id for row in window.unfiltered_rows] == [510, 500, 420, 410, 400]
    assert [row.item.item_id for row in window.newer_rows] == [510]
    assert [row.item.item_id for row in window.in_window_rows(since)] == [500, 410]
    assert [row.item.item_id for row in window.pre_since_rows(since)] == [420, 400]
    assert window.date_from_complete is True
    assert window.reached_before_since is True
    assert window.reached_genesis is False
    assert window.pages_read == 5

    row_500_tampered = {**row_500, "submitId": "sub-refused"}
    pages.extend(
        [
            {"success": True, "result": [row_500_tampered, row_410_in_window]},
            {"success": True, "result": []},
            {"success": True, "result": [row_500, row_410_in_window]},
            {"success": True, "result": []},
        ]
    )
    mismatch_tail = await client.read_account_history_back_to(since, item_limit=2, max_pages=5)
    assert mismatch_tail.reached_genesis is True
    assert mismatch_tail.reached_before_since is False
    assert mismatch_tail.date_from_complete is False


async def test_walutomat_read_account_history_back_to_handles_genesis_and_exhaustion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Descending history scan covers empty genesis, short-page genesis, and page exhaustion.

    Given: Empty, short-page with pre-since rows, and single-page capped
        responses on ``read_account_history_back_to``,
    When: Each response sequence is read,
    Then: Empty and short pages (even with pre-since rows) report
        ``reached_genesis=True``, while hitting ``max_pages`` sets completion
        flags ``False``.
    """
    client = WalutomatExchangeClient()
    since = datetime(2026, 7, 19, 0, 0, tzinfo=UTC)
    monkeypatch.setattr(client, "_acquire_rest_slot", AsyncMock())
    monkeypatch.setattr(client, "_get_auth_headers", lambda endpoint, body: {"X-API-Key": "k"})

    def set_payloads(items: list[Any]) -> None:
        queue = list(items)

        async def get_next(url: str, headers: dict[str, str]) -> Any:
            current = queue.pop(0)
            return SimpleNamespace(raise_for_status=lambda: None, json=lambda: current)

        monkeypatch.setattr(client, "_require_authenticated", lambda: SimpleNamespace(get=get_next))

    set_payloads([{"success": True, "result": []}, {"success": True, "result": []}])
    empty_window = await client.read_account_history_back_to(since)
    assert empty_window.reached_genesis is True
    assert empty_window.date_from_complete is True
    assert empty_window.end_item_id is None

    row_100 = {
        "historyItemId": 100,
        "ts": "2026-09-01T10:00:00Z",
        "operationType": "PAYIN",
        "operationAmount": "10.00",
        "balanceAfter": "20.00",
        "currency": "EUR",
    }
    row_50_old = {
        "historyItemId": 50,
        "ts": "2026-07-01T10:00:00Z",
        "operationType": "PAYIN",
        "operationAmount": "10.00",
        "balanceAfter": "10.00",
        "currency": "EUR",
    }
    set_payloads(
        [
            {"success": True, "result": [row_100]},
            {"success": True, "result": [row_100, row_50_old]},
        ]
    )
    short_with_old = await client.read_account_history_back_to(since, item_limit=3)
    assert short_with_old.reached_genesis is False
    assert short_with_old.reached_before_since is True
    assert short_with_old.date_from_complete is True

    set_payloads(
        [
            {"success": True, "result": [row_100]},
            {"success": True, "result": [row_100]},
        ]
    )
    true_short_genesis = await client.read_account_history_back_to(since, item_limit=3)
    assert true_short_genesis.reached_genesis is True
    assert true_short_genesis.reached_before_since is False
    assert true_short_genesis.date_from_complete is True

    set_payloads(
        [
            {"success": True, "result": [row_100]},
            {"success": True, "result": [row_100]},
        ]
    )
    exhausted = await client.read_account_history_back_to(since, item_limit=1, max_pages=1)
    assert exhausted.reached_before_since is False
    assert exhausted.reached_genesis is False
    assert exhausted.date_from_complete is False


async def test_walutomat_read_account_history_back_to_rejects_invalid_bounds_and_payloads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Descending history scan validates bounds and rejects malformed or NaN venue payloads.

    Given: Invalid arguments and malformed JSON envelopes (including ``NaN``
        amounts, bad currency codes, non-string optional IDs, bad details, and
        out-of-range ``dateFrom`` rows),
    When: Each invalid call executes,
    Then: ``ValueError`` or ``RuntimeError`` is raised immediately.
    """
    client = WalutomatExchangeClient()
    since = datetime(2026, 7, 19, 0, 0, tzinfo=UTC)

    with pytest.raises(ValueError, match="timezone-aware"):
        await client.read_account_history_back_to(datetime(2026, 7, 19, 0, 0))
    with pytest.raises(ValueError, match="page bounds"):
        await client.read_account_history_back_to(since, item_limit=201)
    with pytest.raises(ValueError, match="end_item_id must be positive"):
        await client.read_account_history_back_to(since, end_item_id=0)

    monkeypatch.setattr(client, "_acquire_rest_slot", AsyncMock())
    monkeypatch.setattr(client, "_get_auth_headers", lambda endpoint, body: {"X-API-Key": "k"})

    def set_payloads(items: list[Any]) -> None:
        queue = list(items)

        async def get_next(url: str, headers: dict[str, str]) -> Any:
            current = queue.pop(0)
            return SimpleNamespace(raise_for_status=lambda: None, json=lambda: current)

        monkeypatch.setattr(client, "_require_authenticated", lambda: SimpleNamespace(get=get_next))

    row_100 = {
        "historyItemId": 100,
        "ts": "2026-09-01T10:00:00Z",
        "operationType": "PAYIN",
        "operationAmount": "10.00",
        "balanceAfter": "10.00",
        "currency": "EUR",
    }
    set_payloads([{"success": False}])
    with pytest.raises(RuntimeError, match="did not report success"):
        await client.read_account_history_back_to(since)

    set_payloads([{"success": True, "result": "bad"}])
    with pytest.raises(ValueError, match="result is invalid"):
        await client.read_account_history_back_to(since)

    for bad_row, pattern in [
        ("not-a-dict", "not a dict"),
        ({**row_100, "historyItemId": True}, "positive integer"),
        ({**row_100, "currency": "eur"}, "invalid currency"),
        ({**row_100, "operationType": " "}, "invalid operationType"),
        ({**row_100, "operationAmount": 10}, "non-string amount"),
        ({**row_100, "operationAmount": "10.00 PLN"}, "unit does not match row currency"),
        ({**row_100, "balanceAfter": "10.00 PLN"}, "unit does not match row currency"),
        ({**row_100, "submitId": 99}, "non-string submitId"),
        ({**row_100, "correctingEntry": "no"}, "non-boolean correctingEntry"),
        ({**row_100, "operationDetails": ["bad"]}, "malformed operationDetails"),
        (
            {
                **row_100,
                "operationDetails": [
                    {"key": "orderId", "value": "ord-4"},
                    {"key": "orderId", "value": "foreign-ord"},
                ],
            },
            "duplicate operationDetails key",
        ),
        ({**row_100, "ts": None}, "missing ts"),
        ({**row_100, "ts": "2026-09-01T10:00:00"}, "timezone-aware"),
        ({**row_100, "operationAmount": "NaN"}, "invalid Walutomat amount"),
        ({**row_100, "operationAmount": "1" + ("0" * 39)}, "non-finite or out-of-bounds"),
        ({**row_100, "ts": "2026-07-18T00:00:00Z"}, "before dateFrom"),
    ]:
        set_payloads([{"success": True, "result": [bad_row]}])
        with pytest.raises(ValueError, match=pattern):
            await client.read_account_history_back_to(since)

    set_payloads([{"success": True, "result": [row_100, row_100]}])
    with pytest.raises(ValueError, match="ordering regressed"):
        await client.read_account_history_back_to(since, item_limit=2)

    set_payloads(
        [
            {"success": True, "result": [row_100]},
            {"success": True, "result": [row_100, row_100]},
        ]
    )
    with pytest.raises(ValueError, match="ordering regressed"):
        await client.read_account_history_back_to(since, item_limit=2)


async def test_read_account_history_tip_strictly_validates_limit_and_duplicate_details() -> None:
    """Scan tip reader rejects invalid limits, extra rows, duplicate IDs, and duplicate keys.

    Given: A connected authenticated WalutomatExchangeClient receiving non-positive
        limits, extra tip rows above ``itemLimit=1``, duplicate ``historyItemId``s,
        duplicate ``orderId`` entries in ``operationDetails``, and ``NaN`` amounts,
    When: ``read_account_history_tip`` executes on each payload,
    Then: Every invalid payload raises ``ValueError`` before returning a tip.
    """
    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    with pytest.raises(ValueError, match="limit must be positive"):
        await client.read_account_history_tip(0)

    valid_row = {
        "historyItemId": 490,
        "ts": "2026-11-09T09:15:00Z",
        "operationType": "MARKET_FX",
        "operationAmount": "10.00 EUR",
        "balanceAfter": "139.90 EUR",
        "currency": "EUR",
        "transactionId": "tx-490",
        "orderedBy": "API/key",
        "submitId": "sub-filled-4",
        "operationDetails": [{"key": "orderId", "value": "ord-4"}],
    }
    cases = [
        ([valid_row, {**valid_row, "historyItemId": 489}], 1, "exceeded the requested limit"),
        ([valid_row, valid_row], 2, "duplicate item ids"),
        (
            [
                {
                    **valid_row,
                    "operationDetails": [
                        {"key": "orderId", "value": "ord-4"},
                        {"key": "orderId", "value": "foreign-ord"},
                    ],
                }
            ],
            1,
            "duplicate operationDetails key",
        ),
        (["not-a-dict"], 1, "not a dict"),
        ([{**valid_row, "operationAmount": "NaN"}], 1, "invalid Walutomat amount"),
        ([{**valid_row, "operationAmount": "1" + ("0" * 39)}], 1, "non-finite or out-of-bounds"),
        ([{**valid_row, "ts": None}], 1, "missing ts"),
        ([{**valid_row, "ts": "2026-11-09T09:15:00"}], 1, "timezone-aware"),
        ([{**valid_row, "ts": "2026-11-09T09:15:00.1234567Z"}], 1, "exceeds microsecond precision"),
    ]
    for rows, limit, pattern in cases:
        resp = StubResponse({"success": True, "result": rows})
        client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[resp]))
        with pytest.raises(ValueError, match=pattern):
            await client.read_account_history_tip(limit)


async def test_read_account_history_back_to_reads_each_in_window_currency_pre_since_link(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unfiltered scan pages past unrelated pre-since rows until every in-window currency links.

    Given: A history containing in-window ``EUR`` rows, an in-window ``PLN`` payout
        ``475`` (``-100.00 PLN``, ``balanceAfter=0.00``), a pre-since ``EUR`` row
        ``420``, and an older pre-since ``PLN`` payin ``400`` (``+90.00 PLN``,
        ``balanceAfter=90.00``, contradicting implied ``100.00 PLN``), followed by an
        older row with a malformed amount,
    When: ``read_account_history_back_to`` runs at ``item_limit=10`` and ``item_limit=12``
        (plus ``max_pages=1`` at ``item_limit=10``),
    Then: Both ``item_limit=10`` and ``item_limit=12`` read row ``400`` so the chain
        mismatch is exposed identically, and the irrelevant older amount is ignored.
        Caps and malformed or repeated rows in the selected prefix are refused.
        A visible in-window row omitted by ``dateFrom`` is also refused.
    """
    client = WalutomatExchangeClient()
    since = datetime(2026, 7, 19, 0, 0, tzinfo=UTC)
    in_window_eur = [
        {
            "historyItemId": 500 - idx,
            "ts": "2026-11-01T10:00:00Z",
            "operationType": "PAYIN",
            "operationAmount": "10.00",
            "balanceAfter": f"{130 - (idx * 10)}.00",
            "currency": "EUR",
        }
        for idx in range(8)
    ]
    pln_payout_475 = {
        "historyItemId": 475,
        "ts": "2026-10-21T09:00:00Z",
        "operationType": "PAYOUT",
        "operationAmount": "-100.00",
        "balanceAfter": "0.00",
        "currency": "PLN",
    }
    eur_boundary_420 = {
        "historyItemId": 420,
        "ts": "2026-07-18T23:00:00Z",
        "operationType": "PAYIN",
        "operationAmount": "50.00",
        "balanceAfter": "50.00",
        "currency": "EUR",
    }
    pln_mismatch_400 = {
        "historyItemId": 400,
        "ts": "2026-07-18T22:00:00Z",
        "operationType": "PAYIN",
        "operationAmount": "90.00",
        "balanceAfter": "90.00",
        "currency": "PLN",
    }
    malformed_older_row = {**pln_mismatch_400, "historyItemId": 390, "operationAmount": "invalid"}
    full_ledger = sorted(
        [*in_window_eur, pln_payout_475, eur_boundary_420, pln_mismatch_400, malformed_older_row],
        key=lambda row: int(str(row["historyItemId"])),
        reverse=True,
    )
    in_window_ledger = [row for row in full_ledger if str(row["ts"]) >= "2026-07-19T00:00:00Z"]

    async def fake_get(url: str, headers: dict[str, str]) -> SimpleNamespace:
        assert headers["X-API-Key"] == "k"
        source = in_window_ledger if "dateFrom=" in url else full_ledger
        cursor: int | None = None
        limit = 200
        for part in url.split("?", 1)[1].split("&"):
            key, val = part.split("=", 1)
            if key == "continueFrom":
                cursor = int(val)
            elif key == "itemLimit":
                limit = int(val)
        sliced = [
            row for row in source if cursor is None or int(str(row["historyItemId"])) < cursor
        ][:limit]
        return SimpleNamespace(
            raise_for_status=lambda: None,
            json=lambda: {"success": True, "result": sliced},
        )

    monkeypatch.setattr(client, "_require_authenticated", lambda: SimpleNamespace(get=fake_get))
    monkeypatch.setattr(client, "_acquire_rest_slot", AsyncMock())
    monkeypatch.setattr(client, "_get_auth_headers", lambda endpoint, body: {"X-API-Key": "k"})

    win_10 = await client.read_account_history_back_to(
        since, end_item_id=500, item_limit=10, max_pages=5
    )
    win_12 = await client.read_account_history_back_to(
        since, end_item_id=500, item_limit=12, max_pages=5
    )
    assert [row.item.item_id for row in win_10.unfiltered_rows] == [
        row.item.item_id for row in win_12.unfiltered_rows
    ]
    assert win_10.unfiltered_rows[-1].item.item_id == 400

    malformed_older_row["ts"] = "invalid"
    unreadable_tail = await client.read_account_history_back_to(
        since, end_item_id=500, item_limit=12, max_pages=5
    )
    assert unreadable_tail == win_12

    malformed_older_row["ts"] = "2026-07-19T00:00:00Z"
    with pytest.raises(ValueError, match="dateFrom omitted an in-window history row"):
        await client.read_account_history_back_to(
            since, end_item_id=500, item_limit=12, max_pages=5
        )
    malformed_older_row["ts"] = "2026-07-18T22:00:00Z"

    capped = await client.read_account_history_back_to(
        since, end_item_id=500, item_limit=10, max_pages=1
    )
    assert capped.unfiltered_rows[-1].item.item_id == 420
    assert capped.reached_before_since is False
    assert capped.reached_genesis is False
    assert capped.date_from_complete is False

    pln_mismatch_400["operationAmount"] = "invalid"
    with pytest.raises(ValueError, match="invalid Walutomat amount"):
        await client.read_account_history_back_to(
            since, end_item_id=500, item_limit=12, max_pages=5
        )
    pln_mismatch_400["operationAmount"] = "90.00"
    malformed_older_row["historyItemId"] = 400
    with pytest.raises(ValueError, match="ordering regressed"):
        await client.read_account_history_back_to(
            since, end_item_id=500, item_limit=12, max_pages=5
        )


def test_unretained_malformed_history_id_cannot_be_proven_older() -> None:
    """Reject an unidentifiable ledger row even when its payload is beyond the cut.

    Given: A complete prefix and a trailing row with no ledger ID.
    When: The scan checks whether the unretained row is older than its boundary.
    Then: The unidentifiable row blocks the proof of descending order.
    """
    with pytest.raises(ValueError, match="item id must be a positive integer"):
        walutomat_mod._require_older_walutomat_rows([None], 400, datetime(2026, 7, 19, tzinfo=UTC))


def test_history_row_with_conflicting_top_level_and_detail_order_or_submit_id_raises() -> None:
    """Conflicting top-level and operationDetails orderId or submitId raises ValueError.

    Given: Walutomat ``account/history`` rows carrying ``orderId`` or ``submitId``
        in both the row top-level object and ``operationDetails``, once with
        identical values, once in only one location, once with non-string top-level
        values, and once with conflicting values,
    When: ``_parse_walutomat_history_item`` parses each row,
    Then: Matching or single-location identities resolve cleanly, while non-string
        or conflicting values raise ``ValueError``.
    """
    base_row: JsonObject = {
        "historyItemId": 500,
        "ts": "2026-11-09T09:15:00+01:00",
        "operationType": "MARKET_FX",
        "operationAmount": "10.00 EUR",
        "balanceAfter": "110.00 EUR",
        "currency": "EUR",
        "transactionId": "tx-500",
        "orderedBy": "API/key",
    }
    matched = _parse_walutomat_history_item(
        {
            **base_row,
            "orderId": "ord-1",
            "submitId": "sub-1",
            "operationDetails": [
                {"key": "orderId", "value": "ord-1"},
                {"key": "submitId", "value": "sub-1"},
            ],
        }
    )
    assert matched.order_id == "ord-1"
    assert matched.submit_id == "sub-1"
    assert matched.occurred_at == datetime(2026, 11, 9, 8, 15, tzinfo=UTC)

    top_only = _parse_walutomat_history_item(
        {**base_row, "orderId": "ord-top", "submitId": "sub-top"}
    )
    assert top_only.order_id == "ord-top"
    assert top_only.submit_id == "sub-top"

    detail_only = _parse_walutomat_history_item(
        {
            **base_row,
            "operationDetails": [
                {"key": "orderId", "value": "ord-detail"},
                {"key": "submitId", "value": "sub-detail"},
            ],
        }
    )
    assert detail_only.order_id == "ord-detail"
    assert detail_only.submit_id == "sub-detail"

    with pytest.raises(ValueError, match="conflicting orderId"):
        _parse_walutomat_history_item(
            {
                **base_row,
                "orderId": "ord-top",
                "operationDetails": [{"key": "orderId", "value": "ord-detail"}],
            }
        )

    with pytest.raises(ValueError, match="conflicting submitId"):
        _parse_walutomat_history_item(
            {
                **base_row,
                "submitId": "sub-top",
                "operationDetails": [{"key": "submitId", "value": "sub-detail"}],
            }
        )

    with pytest.raises(ValueError, match="non-string orderId"):
        _parse_walutomat_history_item({**base_row, "orderId": 123})

    for key in ("orderId", "submitId"):
        with pytest.raises(ValueError, match=f"non-string operationDetails {key}"):
            _parse_walutomat_history_item(
                {**base_row, key: "valid-top", "operationDetails": [{"key": key, "value": 123}]}
            )

    with pytest.raises(ValueError, match="non-string transactionId"):
        walutomat_mod._parse_strict_walutomat_history_item({**base_row, "transactionId": 123})


@pytest.mark.asyncio
async def test_underscored_numbers_and_success_envelopes_with_errors_are_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Underscored or exponential numbers and success envelopes containing errors fail closed.

    Given: Walutomat amount and balance payloads containing ``1_0 EUR``, ``1_0``,
        ``1e2``, or booleans, and HTTP 200 envelopes containing
        ``{"success": True, "errors": [{"key": "ERR"}], "result": ...}``,
    When: ``_parse_walutomat_decimal``, ``read_native_balances``, and the authenticated
        order/balance/history readers inspect them,
    Then: Every malformed number raises ``ValueError`` and every ``errors``-bearing
        envelope is rejected, whereas ``"errors": []`` is accepted.
    """
    for bad_amount in ("1_0", "1_0 EUR", "-1_0.50 PLN", "1e2", "1E-2 EUR", ".5", "5."):
        with pytest.raises(ValueError, match="invalid Walutomat amount"):
            _parse_walutomat_decimal(bad_amount)

    client = WalutomatExchangeClient(api_key="k", private_key_data=_generate_private_key_pem())
    monkeypatch.setattr(client, "_acquire_rest_slot", AsyncMock())
    monkeypatch.setattr(client, "_get_auth_headers", lambda *_args: {"X-API-Key": "k"})

    for bad_balance in ("1_0", "1_0 EUR", "1e2", True, None):
        resp = StubResponse(
            {
                "success": True,
                "result": [
                    {
                        "currency": "EUR",
                        "balanceTotal": bad_balance,
                        "balanceAvailable": "1.00",
                        "balanceReserved": "0.00",
                    }
                ],
            }
        )
        client._http_client = cast(httpx.AsyncClient, StubAsyncClient(get_responses=[resp]))
        with pytest.raises(ValueError, match="is not finite"):
            await client.read_native_balances()

    empty_errors_resp = StubResponse({"success": True, "errors": [], "result": []})
    client._http_client = cast(
        httpx.AsyncClient, StubAsyncClient(get_responses=[empty_errors_resp])
    )
    assert await client.read_native_balances() == []

    err_list_env = {"success": True, "errors": [{"key": "PARTIAL_FAULT"}], "result": []}
    for reader in (
        lambda: client.read_active_orders_for_scan(),
        lambda: client.get_balance(),
        lambda: client.read_native_balances(),
        lambda: client.read_account_history_tip(1),
        lambda: client.read_account_history_range(0, 10),
        lambda: client.read_account_history_back_to(datetime(2026, 7, 19, 0, 0, tzinfo=UTC)),
        lambda: client.read_order_fill_legs("ord-1"),
    ):
        client._http_client = cast(
            httpx.AsyncClient,
            StubAsyncClient(get_responses=[StubResponse(err_list_env)]),
        )
        with pytest.raises(RuntimeError):
            await reader()

    client._http_client = cast(
        httpx.AsyncClient,
        StubAsyncClient(
            get_responses=[
                StubResponse(
                    {
                        "success": True,
                        "errors": [{"key": "PARTIAL_FAULT"}],
                        "result": [{"orderId": "ord-1"}],
                    }
                )
            ]
        ),
    )
    with pytest.raises(ValueError, match="not found"):
        await client.get_order("ord-1")

    client._http_client = cast(
        httpx.AsyncClient,
        StubAsyncClient(
            post_responses=[
                StubResponse(
                    {
                        "success": True,
                        "errors": [{"key": "PARTIAL_FAULT"}],
                        "result": {"orderId": "ord-1"},
                    }
                )
            ]
        ),
    )
    with pytest.raises(RuntimeError, match="Order cancellation failed"):
        await client.cancel_order("ord-1")
