"""Unit tests for Kraken Spot 5-second cancel timeout scoping and error classification."""

import asyncio
import base64
import json
import socket
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import ccxt
import pytest
import requests
from kraken.exceptions import KrakenApiLimitExceededError
from kraken.exceptions import KrakenInvalidNonceError
from kraken.exceptions import KrakenPermissionDeniedError
from kraken.exceptions import KrakenRateLimitExceededError
from kraken.exceptions import KrakenTemporaryLockoutError
from kraken.exceptions import KrakenUnknownOrderError
from kraken.spot import Trade
from kraken.spot import User

from snapper.infrastructure.exchanges import kraken_cancel_client
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.errors import AmbiguousOrderCancelError
from snapper.infrastructure.exchanges.errors import RestPoolDispatchError
from snapper.infrastructure.exchanges.implementations import kraken as kraken_module
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.kraken_cancel_client import KRAKEN_CANCEL_TIMEOUT_MS
from snapper.infrastructure.exchanges.kraken_cancel_client import KRAKEN_CANCEL_TIMEOUT_S
from snapper.infrastructure.exchanges.kraken_cancel_client import bounded_ccxt_cancel_method
from snapper.infrastructure.exchanges.kraken_cancel_client import bounded_spot_sdk_read_back
from snapper.infrastructure.exchanges.kraken_cancel_client import interpret_spot_cancel_send
from snapper.infrastructure.exchanges.kraken_cancel_client import run_bounded_ccxt_call
from snapper.infrastructure.exchanges.kraken_cancel_client import run_bounded_spot_sdk_cancel
from snapper.infrastructure.exchanges.kraken_cancel_client import scoped_ccxt_cancel_limits


class _SyncCcxtDouble:
    """Non-CcxtExchange synchronous test double for cancel/fetch wrapping."""

    def __init__(self) -> None:
        """Initialize empty recorded call history."""
        self.calls: list[tuple[str, str, str | None]] = []

    def cancel_order(self, order_id: str, symbol: str | None) -> dict[str, int]:
        """Record a synchronous cancel_order invocation."""
        self.calls.append(("cancel_order", order_id, symbol))
        return {"count": 1}

    def fetch_order(self, order_id: str, symbol: str | None) -> dict[str, str]:
        """Record a synchronous fetch_order invocation."""
        self.calls.append(("fetch_order", order_id, symbol))
        return {"id": order_id}


@contextmanager
def _blackhole_tcp_server() -> Iterator[tuple[str, int]]:
    """Accept one TCP connection and hold it silent until closed."""
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.bind(("127.0.0.1", 0))
    listener.listen(2)
    host, port = listener.getsockname()
    accepted: list[socket.socket] = []
    stop_event = threading.Event()

    def serve() -> None:
        listener.settimeout(0.05)
        while not stop_event.is_set():
            try:
                conn, _ = listener.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            accepted.append(conn)

    worker = threading.Thread(target=serve, daemon=True)
    worker.start()
    try:
        yield str(host), int(port)
    finally:
        stop_event.set()
        listener.close()
        worker.join(timeout=1.0)
        for conn in accepted:
            conn.close()


def test_scoped_ccxt_cancel_limits_overrides_and_restores_real_ccxt_client() -> None:
    """Temporarily set 5000 ms and no pauses on a real CCXT client.

    Given: A real ``ccxt.kraken`` client with a 30000 ms timeout and its own pauses.
    When: ``run_bounded_ccxt_call`` and ``scoped_ccxt_cancel_limits`` run normally and raise.
    Then: The client observes the cancel limits during execution and has its own settings
        again afterwards.
    """
    exchange = ccxt.kraken({"timeout": 30_000})
    observed: list[tuple[int, bool]] = []

    def capture_ccxt_limits() -> str:
        """Record the active CCXT limits during the bounded call."""
        observed.append((exchange.timeout, exchange.enableRateLimit))
        return "ok"

    try:
        result = run_bounded_ccxt_call(exchange, capture_ccxt_limits)
        assert result == "ok"
        assert (exchange.timeout, exchange.enableRateLimit) == (30_000, True)

        with pytest.raises(RuntimeError, match="boom"), scoped_ccxt_cancel_limits(exchange):
            capture_ccxt_limits()
            raise RuntimeError("boom")
        assert observed == [(KRAKEN_CANCEL_TIMEOUT_MS, False)] * 2
        assert (exchange.timeout, exchange.enableRateLimit) == (30_000, True)
    finally:
        exchange.session.close()


def test_bounded_ccxt_cancel_method_supports_sync_doubles_and_async_mocks() -> None:
    """Leave AsyncMock methods untouched and wrap synchronous callables cleanly.

    Given: A synchronous non-CCXT double and an ``AsyncMock`` cancel method double.
    When: ``bounded_ccxt_cancel_method`` wraps ``cancel_order`` and ``fetch_order``.
    Then: Synchronous methods forward arguments cleanly and ``AsyncMock`` is returned unchanged.
    """
    sync_double = _SyncCcxtDouble()
    wrapped_cancel = bounded_ccxt_cancel_method(sync_double, "cancel_order")
    wrapped_fetch = bounded_ccxt_cancel_method(sync_double, "fetch_order")
    assert wrapped_cancel("OID-1", "BTC/EUR") == {"count": 1}
    assert wrapped_fetch("OID-1", "BTC/EUR") == {"id": "OID-1"}
    assert sync_double.calls == [
        ("cancel_order", "OID-1", "BTC/EUR"),
        ("fetch_order", "OID-1", "BTC/EUR"),
    ]

    async_double = MagicMock()
    async_double.cancel_order = AsyncMock(return_value={"count": 1})
    assert bounded_ccxt_cancel_method(async_double, "cancel_order") is async_double.cancel_order


def test_run_bounded_spot_sdk_cancel_overrides_and_restores_spot_client_timeout() -> None:
    """Scope KRAKEN_CANCEL_TIMEOUT_S on kraken.spot.Trade and pass non-SDK doubles through.

    Given: A native ``kraken.spot.Trade`` client with 10 s default timeout and a plain mock.
    When: ``run_bounded_spot_sdk_cancel`` runs normally, raises an error, and wraps the mock.
    Then: ``Trade.TIMEOUT`` is 5 s during the call, restores to 10 s afterwards, and mocks pass.
    """
    secret = base64.b64encode(b"secret").decode()
    trade = Trade(key="key", secret=secret)
    assert trade.TIMEOUT == 10
    seen: list[int] = []

    def capture_sdk_timeout() -> dict[str, int]:
        """Record the active SpotClient TIMEOUT during the bounded call."""
        seen.append(trade.TIMEOUT)
        return {"count": 1}

    def raise_bad_sdk_call() -> dict[str, int]:
        """Raise a connect timeout to verify restoration after a pre-send failure."""
        raise requests.exceptions.ConnectTimeout("connection not opened")

    answer = run_bounded_spot_sdk_cancel(trade, capture_sdk_timeout)
    assert answer == {"count": 1}
    assert seen == [KRAKEN_CANCEL_TIMEOUT_S]
    assert trade.TIMEOUT == 10

    with pytest.raises(requests.exceptions.ConnectTimeout, match="connection not opened"):
        run_bounded_spot_sdk_cancel(trade, raise_bad_sdk_call)
    assert trade.TIMEOUT == 10

    mock_trade = MagicMock()
    mock_trade.cancel_order.return_value = {"count": 1}
    assert run_bounded_spot_sdk_cancel(mock_trade, lambda: mock_trade.cancel_order(txid="X")) == {
        "count": 1
    }


def test_bounded_spot_sdk_read_back_limits_only_a_real_client() -> None:
    """Give a native read after a cancel the cancel's socket limit.

    Given: A native ``kraken.spot.User`` client with its default limit of 10 s, and a mock.
    When: ``bounded_spot_sdk_read_back`` wraps a read that works and one that fails.
    Then: The limit is 5 s during each read and 10 s afterwards. The mock's own method is used.
    """
    user = User(key="key", secret=base64.b64encode(b"secret").decode())
    seen: list[int] = []

    def read(order_id: str) -> str:
        """Record the limit, and fail for an unknown order."""
        seen.append(user.TIMEOUT)
        if order_id == "unknown":
            raise KrakenUnknownOrderError("unknown order")
        return order_id

    bounded = bounded_spot_sdk_read_back(user, read)
    assert bounded("O-1") == "O-1"
    with pytest.raises(KrakenUnknownOrderError):
        bounded("unknown")
    assert seen == [KRAKEN_CANCEL_TIMEOUT_S] * 2
    assert user.TIMEOUT == 10
    assert bounded_spot_sdk_read_back(MagicMock(), read) is read


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (TimeoutError("socket timed out"), True),
        (ccxt.RequestTimeout("kraken POST CancelOrder"), True),
        (ccxt.NetworkError("connection reset"), True),
        (ccxt.ExchangeNotAvailable("502 gateway"), True),
        (requests.exceptions.ReadTimeout("native cancel timeout"), True),
        (requests.exceptions.ConnectTimeout("connection never opened"), False),
        (requests.exceptions.HTTPError("unproven HTTP response"), True),
        (RestPoolDispatchError("kraken", "cancel_order", "pool full"), True),
        (ccxt.RateLimitExceeded("unproven HTTP rate limit"), True),
        (ccxt.ChecksumError("checksum failure"), True),
        (RuntimeError("EOrder:Unknown order"), False),
    ],
)
def test_spot_cancel_send_distinguishes_lost_replies_from_refusals(
    error: Exception, expected: bool
) -> None:
    """Classify transport timeouts separately from definitive venue cancel refusals.

    Given: A candidate exception raised during ``cancel_order``.
    When: The Spot cancel adapter interprets the send outcome.
    Then: A lost reply is ambiguous. A refusal or proven setup failure keeps its error.
    """
    error_type = AmbiguousOrderCancelError if expected else type(error)
    with pytest.raises(error_type) as raised, interpret_spot_cancel_send():
        raise error
    assert (raised.value.__cause__ if expected else raised.value) is error


@pytest.mark.parametrize(
    ("codes", "sdk_error", "refused"),
    [
        (["EAPI:Rate limit exceeded"], ccxt.DDoSProtection, True),
        (["EOrder:Rate limit exceeded"], ccxt.DDoSProtection, True),
        (["EGeneral:Too many requests"], ccxt.DDoSProtection, True),
        (["EGeneral:Temporary lockout"], ccxt.DDoSProtection, True),
        (["EAPI:Invalid nonce"], ccxt.InvalidNonce, True),
        (["EAPI:Invalid nonce:unrecognized"], ccxt.InvalidNonce, False),
        (["EAPI:Rate limit exceeded:unrecognized"], ccxt.RateLimitExceeded, False),
        (["EService:Unavailable"], ccxt.ExchangeNotAvailable, False),
        (["EService:Busy"], ccxt.ExchangeNotAvailable, False),
        (["EDatabase:Internal error"], ccxt.ExchangeNotAvailable, False),
        (["EGeneral:Internal error"], ccxt.ExchangeNotAvailable, False),
        (["EService:Market in cancel_only mode"], ccxt.OnMaintenance, False),
        (["EService:Market in post_only mode"], ccxt.OnMaintenance, False),
        (["EOrder:Unknown order"], ccxt.InvalidOrder, True),
        (["EGeneral:Permission denied"], ccxt.PermissionDenied, True),
        (["EAPI:Invalid signature"], ccxt.ExchangeError, True),
        (["EGeneral:Invalid arguments"], ccxt.BadRequest, True),
        (["EQuery:Invalid asset pair"], ccxt.BadSymbol, True),
        (["ETrade:User Locked"], ccxt.AccountSuspended, True),
        (["EOrder:Cancel pending"], ccxt.CancelPending, False),
        (["EAPI:Rate limit exceeded", "EService:Busy"], ccxt.DDoSProtection, False),
    ],
)
def test_ccxt_kraken_decodes_cancel_refusals_and_uncertain_replies(
    codes: list[str], sdk_error: type[Exception], refused: bool
) -> None:
    """Classify the full Kraken reply carried by the real CCXT error decoder.

    Given: A Kraken error envelope with explicit refusal codes or an uncertain outcome.
    When: Kraken's CCXT handle_errors raises the SDK exception.
    Then: Only proven refusals keep the original exception.
    """
    client = ccxt.kraken()
    payload = {"error": codes}
    try:
        with pytest.raises(sdk_error) as decoded:
            client.handle_errors(200, "OK", "", "POST", {}, json.dumps(payload), payload, {}, None)
        expected = sdk_error if refused else AmbiguousOrderCancelError
        with pytest.raises(expected) as observed, interpret_spot_cancel_send():
            raise decoded.value
        assert (observed.value if refused else observed.value.__cause__) is decoded.value
    finally:
        client.session.close()


@pytest.mark.parametrize(
    ("status", "body", "error_type"),
    [
        (200, b'{"error":["EAPI:Rate limit exceeded"]}', KrakenApiLimitExceededError),
        (200, b'{"error":["EOrder:Rate limit exceeded"]}', KrakenRateLimitExceededError),
        (200, b'{"error":["EAPI:Invalid nonce"]}', KrakenInvalidNonceError),
        (200, b'{"error":["EGeneral:Temporary lockout"]}', KrakenTemporaryLockoutError),
        (200, b'{"error":["EGeneral:Too many requests"]}', RuntimeError),
        (200, b'{"error":["EGeneral:Permission denied"]}', KrakenPermissionDeniedError),
        (200, b'{"error":["EOrder:Unknown order"]}', KrakenUnknownOrderError),
        (200, b'{"error":["EService:Unavailable"]}', AmbiguousOrderCancelError),
        (200, b'{"error":["EService:Busy"]}', AmbiguousOrderCancelError),
        (200, b'{"error":["EGeneral:Internal error"]}', AmbiguousOrderCancelError),
        (
            200,
            b'{"error":["EGeneral:Permission denied","EService:Busy"]}',
            AmbiguousOrderCancelError,
        ),
        (200, b'{"error":["EAPI:Invalid nonce"],"result":{"count":1}}', AmbiguousOrderCancelError),
        (200, b'{"error":["EAPI:Invalid nonce:unrecognized"]}', AmbiguousOrderCancelError),
        (200, b'{"error":["EService:Busy"],"count":1}', AmbiguousOrderCancelError),
        (200, b'["unexpected reply"]', AmbiguousOrderCancelError),
        (200, b'{"error":[],"result":', AmbiguousOrderCancelError),
        (200, b'{"error":[],"result":{"count":1}}', None),
        (502, b"gateway response", AmbiguousOrderCancelError),
    ],
)
def test_native_trade_decodes_cancel_responses(
    monkeypatch: pytest.MonkeyPatch, status: int, body: bytes, error_type: type[Exception] | None
) -> None:
    """Exercise the real native Trade request and response decoder with offline replies.

    Given: A synthetic HTTP reply attached to the native SDK transport.
    When: Trade.cancel_order makes one request.
    Then: Success and proven refusals survive, and uncertain replies raise a bounded error.
    """
    response = requests.Response()
    response.status_code = status
    response._content = body
    request = MagicMock(return_value=response)
    monkeypatch.setattr(requests.Session, "request", request)
    trade = Trade(key="key", secret=base64.b64encode(b"secret").decode())
    if error_type is None:
        assert run_bounded_spot_sdk_cancel(trade, lambda: trade.cancel_order(txid="O-1")) == {
            "count": 1
        }
    else:
        with pytest.raises(error_type) as observed:
            run_bounded_spot_sdk_cancel(trade, lambda: trade.cancel_order(txid="O-1"))
        assert type(observed.value) is error_type
        if error_type is AmbiguousOrderCancelError:
            assert str(observed.value) == "Kraken CancelOrder outcome unknown"
    request.assert_called_once()
    assert request.call_args.kwargs["timeout"] == KRAKEN_CANCEL_TIMEOUT_S
    assert trade.TIMEOUT == 10


@pytest.mark.parametrize(
    "error",
    [
        KrakenUnknownOrderError("x" * 4097),
        KrakenUnknownOrderError("unparseable details"),
        KrakenUnknownOrderError({"error": ["EAPI:Invalid nonce"]}),
        KrakenUnknownOrderError({"error": []}),
        KrakenUnknownOrderError({"error": [{}]}),
    ],
)
def test_native_exception_class_alone_does_not_prove_refusal(error: Exception) -> None:
    """Keep uncertainty if the SDK exception fails the complete-response check.

    Given: A typed SDK exception with unusable details or details that disagree with its type.
    When: The native cancellation wrapper interprets the exception.
    Then: The exception is treated as an unknown outcome.
    """
    trade = Trade(key="key", secret=base64.b64encode(b"secret").decode())
    with pytest.raises(AmbiguousOrderCancelError) as observed:
        run_bounded_spot_sdk_cancel(trade, MagicMock(side_effect=error))
    assert observed.value.__cause__ is error


@pytest.mark.parametrize(
    ("status", "body"),
    [
        (200, b'{"error":[],"result":'),
        (200, b'{"error":[],"result":[]}'),
        (200, b'{"error":[],"result":{"count":"unknown"}}'),
        (200, b'{"error":["EOrder:Unknown order"],"result":{"count":1}}'),
        (429, b"gateway throttle"),
        (418, b"gateway protection"),
        (520, b'{"error":["EAPI:Rate limit exceeded"]}'),
    ],
)
async def test_real_ccxt_cancel_does_not_retry_an_ambiguous_http_response(
    monkeypatch: pytest.MonkeyPatch, status: int, body: bytes
) -> None:
    """Keep the original attempt unresolved for malformed or unproven HTTP responses.

    Given: The real CCXT Kraken client receives a synthetic HTTP reply.
    When: Snapper sends CancelOrder.
    Then: The mutation is attempted once and its uncertain response is not read back inline.
    """
    response = requests.Response()
    response.status_code = status
    response.reason = "synthetic reply"
    response._content = body
    request = MagicMock(return_value=response)
    monkeypatch.setattr(requests.Session, "request", request)
    client = KrakenExchangeClient(
        api_key="key", api_secret=base64.b64encode(b"secret").decode(), enable_rate_limit=False
    )
    sdk = client.get_ccxt_client()
    monkeypatch.setattr(sdk, "load_markets", MagicMock(return_value={}))
    try:
        with pytest.raises(AmbiguousOrderCancelError, match="outcome unknown"):
            await client.cancel_order("O-1")
        request.assert_called_once()
    finally:
        await client.disconnect()


def test_redirected_native_cancel_connect_timeout_is_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep a connect failure after the original request distinct from a pre-send failure.

    Given: The original request gets a redirect and the new connection times out.
    When: The requests redirect path propagates the transport failure to the SDK.
    Then: The native cancel stays unknown.
    """
    response = requests.Response()
    response.status_code = 307
    response.headers["Location"] = "/redirected"
    response.url = "https://example.invalid/original"
    response.request = requests.Request("POST", response.url).prepare()
    response._content = b""
    response._content_consumed = True
    send = MagicMock(
        side_effect=[response, requests.exceptions.ConnectTimeout("redirect connection timed out")]
    )
    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", send)
    trade = Trade(key="key", secret=base64.b64encode(b"secret").decode())
    with pytest.raises(AmbiguousOrderCancelError) as observed:
        run_bounded_spot_sdk_cancel(trade, lambda: trade.cancel_order(txid="O-1"))
    assert isinstance(observed.value.__cause__, requests.exceptions.ConnectTimeout)
    assert send.call_count == 2


@pytest.mark.parametrize(
    ("failure", "expected"),
    [
        (UnicodeError("malformed transport response"), AmbiguousOrderCancelError),
        (
            requests.exceptions.ConnectTimeout("connection not opened"),
            requests.exceptions.ConnectTimeout,
        ),
    ],
)
def test_ccxt_cancel_checks_failures_outside_its_error_hierarchy(
    monkeypatch: pytest.MonkeyPatch, failure: Exception, expected: type[Exception]
) -> None:
    """Keep arbitrary SDK failures unknown unless connection setup is proven to have failed.

    Given: The CCXT call raises an exception outside CCXT's own hierarchy.
    When: Snapper invokes the bounded cancel method.
    Then: The connection failure is preserved and the unproven failure is kept unknown.
    """
    client = ccxt.kraken()
    monkeypatch.setattr(client, "cancel_order", MagicMock(side_effect=failure))
    try:
        with pytest.raises(expected):
            bounded_ccxt_cancel_method(client, "cancel_order")("O-1", None)
    finally:
        client.session.close()


async def test_kraken_cancel_order_uses_short_ccxt_and_native_timeouts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify KrakenExchangeClient.cancel_order scopes 5 s on real CCXT and native clients.

    Given: A ``KrakenExchangeClient`` with real ``ccxt.kraken`` and native ``Trade`` clients.
    When: ``cancel_order`` executes via CCXT and via the native unmapped-symbol fallback.
    Then: Both paths run under the 5 s cancel bound and restore their default timeouts afterwards.
    """
    secret = base64.b64encode(b"secret").decode()
    client = KrakenExchangeClient(api_key="key", api_secret=secret, enable_rate_limit=False)
    observed_ccxt_timeouts: list[int] = []
    try:

        def fake_cancel(order_id: str, symbol: str | None) -> dict[str, object]:
            assert order_id == "O-CCXT"
            assert symbol == "BTC/EUR"
            observed_ccxt_timeouts.append(client._ccxt_client.timeout)
            return {"info": {"result": {"count": 1}}}

        def fake_fetch(order_id: str, symbol: str | None) -> dict[str, object]:
            assert order_id == "O-CCXT"
            assert symbol == "BTC/EUR"
            observed_ccxt_timeouts.append(client._ccxt_client.timeout)
            return {
                "id": "O-CCXT",
                "symbol": "BTC/EUR",
                "type": "limit",
                "side": "buy",
                "amount": 0.1,
                "price": 80_000.0,
                "status": "canceled",
                "timestamp": 1_700_000_000_000,
                "fee": None,
                "filled": 0.0,
                "remaining": 0.1,
                "clientOrderId": "cid-1",
            }

        monkeypatch.setattr(client._ccxt_client, "cancel_order", fake_cancel)
        monkeypatch.setattr(client._ccxt_client, "fetch_order", fake_fetch)

        snap = await client.cancel_order("O-CCXT", "BTC-EUR")
        assert snap.status == ExchangeOrderStatusEnum.CANCELED
        assert observed_ccxt_timeouts == [KRAKEN_CANCEL_TIMEOUT_MS, KRAKEN_CANCEL_TIMEOUT_MS]
        assert client._ccxt_client.timeout == 30_000

        trade = client._get_trade_client()
        observed_sdk_timeouts: list[int] = []

        def fake_native_cancel(*, txid: str) -> dict[str, int]:
            assert txid == "O-NATIVE"
            observed_sdk_timeouts.append(trade.TIMEOUT)
            return {"count": 1}

        user = client._get_user_client()

        def fake_native_read(order_id: str) -> dict[str, object]:
            assert order_id == "O-NATIVE"
            observed_sdk_timeouts.append(user.TIMEOUT)
            return {
                "O-NATIVE": {
                    "status": "canceled",
                    "opentm": 1_700_000_000.0,
                    "vol": "1.0",
                    "vol_exec": "0.0",
                    "descr": {
                        "pair": "XXBTZEUR",
                        "type": "buy",
                        "ordertype": "limit",
                        "price": "200.0",
                    },
                }
            }

        monkeypatch.setattr(trade, "cancel_order", fake_native_cancel)
        monkeypatch.setattr(user, "get_orders_info", fake_native_read)
        with patch(
            "snapper.infrastructure.exchanges.implementations.kraken.native_to_ccxt",
            side_effect=ValueError("Unknown native symbol"),
        ):
            got = await client.cancel_order("O-NATIVE", "BTC-EUR")
        assert (got.id, got.status) == ("O-NATIVE", ExchangeOrderStatusEnum.CANCELED)
        assert observed_sdk_timeouts == [KRAKEN_CANCEL_TIMEOUT_S, KRAKEN_CANCEL_TIMEOUT_S]
        assert (trade.TIMEOUT, user.TIMEOUT) == (10, 10)
    finally:
        await client.disconnect()


async def test_read_after_a_cancel_is_sent_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """Don't repeat the check of a cancel while an exit can wait behind it.

    Given: A gateway that refuses every read because of too many requests.
    When: The client reads an order after its cancel, and then reads it in the ordinary way.
    Then: The read after the cancel fails at the first refusal. The ordinary one is repeated.
    """
    client = KrakenExchangeClient(api_key="key", api_secret="secret", enable_rate_limit=False)
    refuse = MagicMock(side_effect=ccxt.RateLimitExceeded("kraken 429 Too Many Requests"))
    monkeypatch.setattr(client._ccxt_client, "fetch_order", lambda *_: refuse())
    monkeypatch.setattr(kraken_module, "_retry_sleep", AsyncMock())
    try:
        with pytest.raises(ccxt.RateLimitExceeded):
            await client.get_order_after_cancel("O-1", "BTC-EUR")
        refuse.assert_called_once()
        with pytest.raises(ccxt.RateLimitExceeded):
            await client.get_order("O-1", "BTC-EUR")
        assert refuse.call_count == 4
    finally:
        await client.disconnect()


async def test_read_after_a_cancel_ends_at_its_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    """Give the executor back in time when Kraken doesn't answer.

    Given: Kraken accepts a cancel and then doesn't answer the read of its order.
    When: The time for that read is over.
    Then: The cancel ends with an unknown outcome. The connection is free again as soon as
        the request that is under way has ended.
    """
    client = KrakenExchangeClient(api_key="key", api_secret="secret", enable_rate_limit=False)
    answer = threading.Event()
    monkeypatch.setattr(kraken_module, "KRAKEN_CANCEL_READ_BACK_S", 0.05)
    monkeypatch.setattr(client._ccxt_client, "cancel_order", AsyncMock(return_value={"count": 1}))
    monkeypatch.setattr(client._ccxt_client, "fetch_order", lambda *_: answer.wait(10))
    try:
        with pytest.raises(AmbiguousOrderCancelError, match="could not be verified") as raised:
            await asyncio.wait_for(client.cancel_order("O-1", "BTC-EUR"), timeout=5)
        assert isinstance(raised.value.__cause__, TimeoutError)
        answer.set()
        await asyncio.wait_for(client._private_rest_lock.acquire(), timeout=5)
        client._private_rest_lock.release()
    finally:
        answer.set()
        await client.disconnect()


async def test_hanging_cancel_socket_times_out_at_cancel_bound_instead_of_30s(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Prove a silent TCP peer on CancelOrder aborts at the short cancel bound.

    Given: A local silent TCP server and ``KRAKEN_CANCEL_TIMEOUT_MS`` narrowed to 150 ms.
    When: ``KrakenExchangeClient.cancel_order`` sends ``CancelOrder`` to the silent socket.
    Then: An ambiguous cancel is raised well under 2 s and ``timeout`` restores to 30000 ms.
    """
    monkeypatch.setattr(kraken_cancel_client, "KRAKEN_CANCEL_TIMEOUT_MS", 150)
    secret = base64.b64encode(b"secret").decode()
    client = KrakenExchangeClient(api_key="key", api_secret=secret, enable_rate_limit=False)
    try:
        with _blackhole_tcp_server() as (host, port):
            client._ccxt_client.markets = {"BTC/EUR": {"id": "XXBTZEUR", "symbol": "BTC/EUR"}}
            client._ccxt_client.markets_by_id = {
                "XXBTZEUR": [{"id": "XXBTZEUR", "symbol": "BTC/EUR"}]
            }
            monkeypatch.setattr(
                client._ccxt_client,
                "load_markets",
                lambda *_: client._ccxt_client.markets,
            )
            client._ccxt_client.urls["api"]["private"] = f"http://{host}:{port}"
            started = time.monotonic()
            with pytest.raises(AmbiguousOrderCancelError) as raised:
                await client.cancel_order("O-HANG", "BTC-EUR")
            elapsed = time.monotonic() - started
        assert isinstance(raised.value.__cause__, ccxt.RequestTimeout)
        assert elapsed < 2.0
        assert client._ccxt_client.timeout == 30_000
    finally:
        await client.disconnect()


@pytest.mark.parametrize(
    "error", [ccxt.OrderNotFound("order unavailable"), ValueError("Unknown native symbol")]
)
async def test_failed_lookup_after_cancel_reply_leaves_outcome_unknown(
    monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    """Keep the outcome unresolved when the lookup after a cancel answer fails.

    Given: A successful CancelOrder and a failed order lookup.
    When: The adapter reads the order back after cancelling.
    Then: It preserves the lookup error and does not issue a second cancel.
    """
    client = KrakenExchangeClient(api_key="key", api_secret="secret", enable_rate_limit=False)
    cancel = AsyncMock(return_value={"count": 1})
    lookup = AsyncMock(side_effect=error)
    monkeypatch.setattr(client._ccxt_client, "cancel_order", cancel)
    monkeypatch.setattr(client._ccxt_client, "fetch_order", lookup)
    try:
        with pytest.raises(
            AmbiguousOrderCancelError, match="order could not be verified"
        ) as raised:
            await client.cancel_order("O-ACK", "BTC-EUR")
        assert raised.value.__cause__ is error
        cancel.assert_awaited_once_with("O-ACK", "BTC/EUR")
        lookup.assert_awaited_once_with("O-ACK", "BTC/EUR")
    finally:
        await client.disconnect()
