"""Unit tests for Kraken Spot 5-second cancel timeout scoping and error classification."""

import base64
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
from kraken.spot import Trade

from snapper.infrastructure.exchanges import kraken_cancel_client
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.errors import AmbiguousOrderCancelError
from snapper.infrastructure.exchanges.errors import RestPoolDispatchError
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.kraken_cancel_client import KRAKEN_CANCEL_TIMEOUT_MS
from snapper.infrastructure.exchanges.kraken_cancel_client import KRAKEN_CANCEL_TIMEOUT_S
from snapper.infrastructure.exchanges.kraken_cancel_client import bounded_ccxt_cancel_method
from snapper.infrastructure.exchanges.kraken_cancel_client import interpret_spot_cancel_send
from snapper.infrastructure.exchanges.kraken_cancel_client import run_bounded_ccxt_call
from snapper.infrastructure.exchanges.kraken_cancel_client import run_bounded_spot_sdk_cancel
from snapper.infrastructure.exchanges.kraken_cancel_client import scoped_ccxt_cancel_timeout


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


def test_scoped_ccxt_cancel_timeout_overrides_and_restores_real_ccxt_client() -> None:
    """Temporarily set 5000 ms on a real CCXT client and restore 30000 ms afterwards.

    Given: A real ``ccxt.kraken`` client configured with a 30000 ms timeout.
    When: ``run_bounded_ccxt_call`` and ``scoped_ccxt_cancel_timeout`` run normally and raise.
    Then: The client observes ``KRAKEN_CANCEL_TIMEOUT_MS`` during execution and restores 30000 ms.
    """
    exchange = ccxt.kraken({"timeout": 30_000})
    observed: list[int] = []

    def capture_ccxt_timeout() -> str:
        """Record the active CCXT timeout during the bounded call."""
        observed.append(exchange.timeout)
        return "ok"

    try:
        result = run_bounded_ccxt_call(exchange, capture_ccxt_timeout)
        assert result == "ok"
        assert observed == [KRAKEN_CANCEL_TIMEOUT_MS]
        assert exchange.timeout == 30_000

        with pytest.raises(RuntimeError, match="boom"), scoped_ccxt_cancel_timeout(exchange):
            assert exchange.timeout == KRAKEN_CANCEL_TIMEOUT_MS
            raise RuntimeError("boom")
        assert exchange.timeout == 30_000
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
        """Raise ValueError to verify timeout restoration on failure."""
        raise ValueError("bad")

    answer = run_bounded_spot_sdk_cancel(trade, capture_sdk_timeout)
    assert answer == {"count": 1}
    assert seen == [KRAKEN_CANCEL_TIMEOUT_S]
    assert trade.TIMEOUT == 10

    with pytest.raises(ValueError, match="bad"):
        run_bounded_spot_sdk_cancel(trade, raise_bad_sdk_call)
    assert trade.TIMEOUT == 10

    mock_trade = MagicMock()
    mock_trade.cancel_order.return_value = {"count": 1}
    assert run_bounded_spot_sdk_cancel(mock_trade, lambda: mock_trade.cancel_order(txid="X")) == {
        "count": 1
    }


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (TimeoutError("socket timed out"), True),
        (ccxt.RequestTimeout("kraken POST CancelOrder"), True),
        (ccxt.NetworkError("connection reset"), True),
        (ccxt.ExchangeNotAvailable("502 gateway"), True),
        (requests.exceptions.ReadTimeout("native cancel timeout"), True),
        (requests.exceptions.ConnectTimeout("connection never opened"), False),
        (requests.exceptions.HTTPError("HTTP refusal"), False),
        (RestPoolDispatchError("kraken", "cancel_order", "pool full"), True),
        (ccxt.RateLimitExceeded("EAPI:Rate limit exceeded"), False),
        (ccxt.OrderNotFound("EOrder:Unknown order"), False),
        (ccxt.InvalidOrder("EOrder:Cancel pending"), False),
        (ccxt.ExchangeError("EGeneral:Invalid arguments"), False),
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

        monkeypatch.setattr(trade, "cancel_order", fake_native_cancel)
        native_snap = ExchangeOrderSnapshot(
            id="O-NATIVE",
            client_order_id="cid-native",
            symbol="AAPLx-USD",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=1.0,
            price=200.0,
            status=ExchangeOrderStatusEnum.CANCELED,
            filled=0.0,
            remaining=1.0,
            timestamp=1_700_000_000.0,
        )
        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken.native_to_ccxt",
                side_effect=ValueError("Unknown native symbol"),
            ),
            patch.object(client, "_get_order_native", AsyncMock(return_value=native_snap)),
        ):
            got = await client.cancel_order("O-NATIVE", "AAPLx-USD")
        assert got.id == "O-NATIVE"
        assert observed_sdk_timeouts == [KRAKEN_CANCEL_TIMEOUT_S]
        assert trade.TIMEOUT == 10
    finally:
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
