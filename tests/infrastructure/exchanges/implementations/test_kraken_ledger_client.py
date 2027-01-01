"""Tests for Kraken ledger reads on the executor's private client."""

import asyncio
import time
from collections.abc import Callable
from contextlib import nullcontext
from datetime import UTC
from datetime import datetime
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import ccxt
import pytest

from snapper.infrastructure.exchanges.errors import CircuitBreakerOpenError
from snapper.infrastructure.exchanges.implementations import kraken as kr
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.implementations.kraken import PrivateRestBusyError
from snapper.infrastructure.exchanges.implementations.kraken import _optional_position_text
from snapper.infrastructure.exchanges.implementations.kraken import _parse_native_position_entry
from snapper.infrastructure.exchanges.kraken_call_counter import STARTER
from snapper.infrastructure.exchanges.kraken_call_counter import KrakenCallCounter
from snapper.infrastructure.exchanges.kraken_ledger import KrakenAccountReply
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerPermissionMissingError
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerRequestTimeoutError
from snapper.infrastructure.exchanges.kraken_rest_egress import RestProxyTarget


class _Ccxt:
    """Stand-in for the one ccxt client owned by a Kraken exchange client."""

    def __init__(self, ledgers: object, trade_balance: object) -> None:
        self.nonce = self._nonce
        self.ledgers_body = ledgers
        self.trade_body = trade_balance
        self.ledger_params: list[dict[str, object]] = []
        self.trade_params: list[dict[str, object]] = []
        self.constructor_kwargs: dict[str, object] = {}
        self.proxies: dict[str, str] = {}

    def _nonce(self) -> int:
        return 11

    async def privatePostLedgers(self, params: dict[str, object]) -> object:
        self.ledger_params.append(params)
        if isinstance(self.ledgers_body, Exception):
            raise self.ledgers_body
        return self.ledgers_body

    async def privatePostTradeBalance(self, params: dict[str, object]) -> object:
        self.trade_params.append(params)
        if isinstance(self.trade_body, Exception):
            raise self.trade_body
        return self.trade_body


class _Retry:
    """Record the private call and invoke it the way _with_retry does."""

    def __init__(self, client: _Ccxt) -> None:
        self.client = client
        self.functions: list[object] = []
        self.kwargs: list[dict[str, object]] = []

    async def __call__(self, func: object, *args: object, **kwargs: object) -> object:
        self.functions.append(func)
        self.kwargs.append(kwargs)
        if not callable(func):
            raise TypeError("private call is not callable")
        return await func(*args)


def _client(ledgers: object, trade_balance: object) -> tuple[KrakenExchangeClient, _Ccxt, _Retry]:
    """Build a client that reuses one ccxt instance and records private calls."""
    ccxt_client = _Ccxt(ledgers, trade_balance)
    main_client = _Ccxt(ledgers, trade_balance)
    client = KrakenExchangeClient.__new__(KrakenExchangeClient)
    client.api_key = "key"
    client.api_secret = "secret"
    client._ccxt_client = main_client
    client._ledger_ccxt_client = ccxt_client
    retry = _Retry(ccxt_client)
    client._with_retry = retry
    return client, ccxt_client, retry


def _real_ledger_client(ledgers: object) -> KrakenExchangeClient:
    """Build a real retry client with an isolated CCXT ledger endpoint double."""
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    client._ledger_ccxt_client = _Ccxt(ledgers, _trade_body())
    return client


async def _until_private_rest_waiter(client: KrakenExchangeClient) -> None:
    """Yield until one private call is queued, tolerating local REST-slot backoff."""
    while client._private_rest_waiters < 1:
        await asyncio.sleep(0.01)


def _ledger_body() -> dict[str, object]:
    """Return one valid one-row Ledgers envelope."""
    return {
        "error": [],
        "result": {
            "ledger": {
                "LID1": {
                    "refid": "RID",
                    "time": "1700000000.0",
                    "type": "margin",
                    "subtype": "",
                    "aclass": "currency",
                    "asset": "ZEUR",
                    "amount": "1.25",
                    "fee": "0.01",
                    "balance": "9.00",
                }
            },
            "count": 1,
        },
    }


def _trade_body() -> dict[str, object]:
    """Return one valid TradeBalance envelope."""
    return {
        "error": [],
        "result": {"eb": "1", "tb": "1", "m": "0", "n": "1", "c": "0", "v": "0", "ml": "2"},
    }


def _info(**overrides: object) -> dict[str, object]:
    """Return one unclosed Kraken position payload."""
    info: dict[str, object] = {
        "pair": "XXBTZEUR",
        "type": "sell",
        "vol": "0.01000000",
        "vol_closed": "0.00000000",
        "cost": "500.00000",
        "value": "510.00000",
        "net": "-10.00000",
        "fee": "0.13000",
        "rollovertm": "1785585600",
    }
    info.update(overrides)
    return info


def test_ledger_client_mirrors_constructor_nonce_and_proxy_configuration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep ledger-specific parsing, timing and the shared egress metadata.

    Given a CCXT constructor double that keeps pauses and a connected main-client nonce,
    When the ledger client is built twice,
    Then one cached client receives the scoped decoder, a 10-second timeout,
        no pauses of its own, the shared nonce, and the same proxy-target configuration
        without load_markets.
    """
    constructed: list[_Ccxt] = []

    def build(kwargs: dict[str, object]) -> _Ccxt:
        client = _Ccxt(_ledger_body(), _trade_body())
        client.constructor_kwargs = dict(kwargs)
        constructed.append(client)
        return client

    monkeypatch.setattr(kr.ccxt, "kraken", build)
    client = KrakenExchangeClient(
        api_key="key",
        api_secret="secret",
        enable_rate_limit=True,
    )
    try:
        main = client._ccxt_client
        main.nonce = kr._kraken_time_nonce
        ledger = client._get_ledger_ccxt_client()
        assert client._get_ledger_ccxt_client() is ledger
        assert len(constructed) == 2
        assert main.constructor_kwargs["timeout"] == 30000
        assert ledger.constructor_kwargs == {
            **main.constructor_kwargs,
            "timeout": kr._LEDGER_READ_TIMEOUT_MS,
            "enableRateLimit": False,
            "on_json_response": KrakenExchangeClient._decode_ledger_json,
        }
        assert main.constructor_kwargs["enableRateLimit"] is True
        assert ledger.constructor_kwargs["timeout"] == 10000
        assert ledger.nonce is main.nonce
        with patch.object(kr.time, "time", return_value=1700000000.25):
            assert ledger.nonce() == main.nonce() == 170000000025000000
        main_target = kr.ccxt_proxy_target(main)
        ledger_target = kr.ccxt_proxy_target(ledger)
        assert main_target.client is main
        assert ledger_target.client is ledger
        assert (
            ledger_target.session_attr,
            ledger_target.proxy_attr,
            ledger_target.proxy_attr_shape,
        ) == (
            main_target.session_attr,
            main_target.proxy_attr,
            main_target.proxy_attr_shape,
        )
        assert ledger.proxies == main.proxies
    finally:
        client._shutdown_rest_pool()


@pytest.mark.asyncio
async def test_ledger_reads_use_the_dedicated_private_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ledger reads use only the dedicated client and its own egress target.

    Given separate main and ledger CCXT instances,
    When Ledgers and TradeBalance are read,
    Then both calls use the ledger instance and leave the main client untouched.
    """
    client, ccxt_client, retry = _client(_ledger_body(), _trade_body())
    nonce = ccxt_client.nonce

    def _reject_user(*args: object, **kwargs: object) -> object:
        raise AssertionError(args or kwargs)

    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.kraken.User",
        _reject_user,
    )
    page = await client.read_venue_ledger_page(10, 20, 5)
    balance = await client.read_trade_balance()
    assert page.count == 1
    assert page.entries[0].venue_ledger_id == "LID1"
    assert balance.eb == "1"
    assert getattr(retry.functions[0], "__self__", None) is ccxt_client
    assert getattr(retry.functions[1], "__self__", None) is ccxt_client
    assert getattr(retry.functions[0], "__func__", None) is _Ccxt.privatePostLedgers
    assert getattr(retry.functions[1], "__func__", None) is _Ccxt.privatePostTradeBalance
    assert ccxt_client.ledger_params == [{"start": 10, "end": 20, "ofs": 5}]
    assert ccxt_client.trade_params == [{}]
    assert client._ledger_ccxt_client is ccxt_client
    assert client._ccxt_client.ledger_params == []
    assert client._ccxt_client.trade_params == []
    assert ccxt_client.nonce is nonce
    assert ccxt_client.nonce() == 11
    ledger_kwargs, trade_kwargs = retry.kwargs
    assert ledger_kwargs["egress_kind"] == "private_idempotent_read"
    assert ledger_kwargs["egress_operation"] == "privatePostLedgers"
    assert ledger_kwargs["retry_network_errors"] is False
    assert ledger_kwargs["retry_rate_limit_errors"] is False
    assert trade_kwargs["retry_rate_limit_errors"] is False
    assert trade_kwargs["egress_operation"] == "privatePostTradeBalance"
    assert isinstance(ledger_kwargs["egress_target"], RestProxyTarget)
    target = ledger_kwargs["egress_target"]
    assert isinstance(target, RestProxyTarget)
    assert target.client is ccxt_client


@pytest.mark.asyncio
async def test_cursor_ledger_requests_keep_bounds_and_use_private_read_policy() -> None:
    """Keep the original bounds and pass the native continuation unchanged.

    Given a dedicated Ledger endpoint that returns a cursor then a terminal page,
    When the client reads both pages with the original bounds,
    Then each request uses cursor mode and the existing private read policy.
    """
    token = "opaque+/=token"
    client, ccxt_client, retry = _client(
        {"error": [], "result": {"ledger": {}, "count": None, "cursor": {"next": token}}},
        _trade_body(),
    )
    first = await client.read_venue_ledger_cursor_page(10, 20)
    ccxt_client.ledgers_body = {"error": [], "result": {"ledger": {}, "count": None}}
    second = await client.read_venue_ledger_cursor_page(10, 20, first.next_cursor)

    assert first.next_cursor == token
    assert second.next_cursor is None
    assert ccxt_client.ledger_params == [
        {"start": 10, "end": 20, "with_cursor": "true"},
        {"start": 10, "end": 20, "with_cursor": "true", "cursor": token},
    ]
    assert [kr.ccxt.kraken.urlencode_nested(params) for params in ccxt_client.ledger_params] == [
        "start=10&end=20&with_cursor=true",
        "start=10&end=20&with_cursor=true&cursor=opaque%2B%2F%3Dtoken",
    ]
    assert client._ccxt_client.ledger_params == []
    assert retry.functions == [ccxt_client.privatePostLedgers] * 2
    for kwargs in retry.kwargs:
        assert kwargs["egress_kind"] == "private_idempotent_read"
        assert kwargs["egress_operation"] == "privatePostLedgers"
        assert kwargs["retry_network_errors"] is False
        assert kwargs["retry_rate_limit_errors"] is False
        target = kwargs["egress_target"]
        assert isinstance(target, RestProxyTarget)
        assert target.client is ccxt_client


@pytest.mark.asyncio
@pytest.mark.parametrize("cursor", ["", "  "])
async def test_cursor_ledger_request_rejects_blank_tokens_before_io(cursor: str) -> None:
    """A blank token must not silently restart pagination.

    Given a blank explicit cursor,
    When the client receives a continuation request,
    Then no private call is sent.
    """
    client, ccxt_client, retry = _client(_ledger_body(), _trade_body())
    with pytest.raises(ValueError, match="cursor"):
        await client.read_venue_ledger_cursor_page(10, 20, cursor)
    assert ccxt_client.ledger_params == []
    assert retry.functions == []


@pytest.mark.asyncio
async def test_ledger_reads_require_credentials_on_the_same_client() -> None:
    """Missing credentials fail before a private call.

    Given a client with no key and a client with a key but no secret,
    When a ledger page is requested,
    Then both raise the ledger credential error and do not call ccxt.
    """
    missing_key, ccxt_client, retry = _client(_ledger_body(), _trade_body())
    missing_key.api_key = None
    missing_secret, _, _ = _client(_ledger_body(), _trade_body())
    missing_secret.api_secret = None
    with pytest.raises(RuntimeError, match="API credentials required for ledger"):
        await missing_key.read_venue_ledger_page(1, 2, 0)
    with pytest.raises(RuntimeError, match="API credentials required for ledger"):
        await missing_secret.read_trade_balance()
    assert ccxt_client.ledger_params == []
    assert retry.functions == []


@pytest.mark.asyncio
async def test_ledger_read_skips_held_lock_and_trading_still_waits() -> None:
    """A skipped ledger read neither invokes CCXT nor leaks its skip context.

    Given a held private lock and a ledger read that skips atomically,
    When a trading invocation follows,
    Then it waits for the lock normally and executes after release.
    """
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    ledger_client = _Ccxt(_ledger_body(), _trade_body())
    client._ledger_ccxt_client = ledger_client
    endpoint = AsyncMock()
    trading_calls: list[str] = []

    async def trading() -> str:
        trading_calls.append("trading")
        return "filled"

    await client._private_rest_lock.acquire()
    released = False
    trading_task: asyncio.Task[str] | None = None
    try:
        with (
            patch.object(ledger_client, "privatePostLedgers", endpoint),
            pytest.raises(PrivateRestBusyError),
        ):
            await client.read_venue_ledger_page(1, 2, 0)
        endpoint.assert_not_awaited()
        assert kr._BUDGETED_LEDGER_READ.get() is False
        assert client._circuit_failures == 0
        trading_task = asyncio.create_task(client._with_retry(trading))
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert client._private_rest_waiters == 1
        assert not trading_task.done()
        assert trading_calls == []
        client._private_rest_lock.release()
        released = True
        assert await trading_task == "filled"
        assert trading_calls == ["trading"]
    finally:
        if not released:
            client._private_rest_lock.release()
        if trading_task is not None:
            await trading_task
        await asyncio.sleep(0)
        client._shutdown_rest_pool()


@pytest.mark.asyncio
async def test_ledger_read_skips_an_unlocked_lock_with_a_waiter() -> None:
    """A released lock with a queued trader is still busy for ledger reads.

    Given a trader queued on a lock that has just been released but not resumed,
    When a ledger read attempts atomic acquisition,
    Then it raises PrivateRestBusyError without invoking the endpoint.
    """
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    ledger_client = _Ccxt(_ledger_body(), _trade_body())
    client._ledger_ccxt_client = ledger_client
    endpoint = AsyncMock()

    async def waiting_trade() -> str:
        return "waited"

    await client._private_rest_lock.acquire()
    released = False
    turn = client._private_turn("waiting_trade")
    waiter = asyncio.create_task(client._run_private_rest(waiting_trade, turn=turn))
    try:
        await asyncio.sleep(0)
        assert client._private_rest_waiters == 1
        client._private_rest_lock.release()
        released = True
        assert not client._private_rest_lock.locked()
        assert client.private_rest_busy()
        with (
            patch.object(ledger_client, "privatePostLedgers", endpoint),
            pytest.raises(PrivateRestBusyError),
        ):
            await client.read_venue_ledger_page(1, 2, 0)
        endpoint.assert_not_awaited()
        assert kr._BUDGETED_LEDGER_READ.get() is False
        assert await waiter == "waited"
    finally:
        if not released:
            client._private_rest_lock.release()
        await waiter
        await asyncio.sleep(0)
        client._shutdown_rest_pool()


async def test_account_read_behind_an_order_queues_while_the_sampler_stands_back() -> None:
    """Only a background read gives up on a busy connection.

    Given: A private call in flight and an order that waits for its account read.
    When: The account read queues and the loss sampler then asks for balances.
    Then: The sampler gives up at once, the account read runs after the call
        ends, and neither read leaves its marks behind.
    """
    client = _real_ledger_client(_ledger_body())
    orders = AsyncMock(return_value={"error": [], "result": {"open": {}}})
    balances = AsyncMock()
    ledger = client._get_ledger_ccxt_client()
    await client._private_rest_lock.acquire()
    with (
        patch.object(ledger, "privatePostOpenOrders", orders, create=True),
        patch.object(ledger, "privatePostBalance", balances, create=True),
    ):
        read = asyncio.create_task(client.read_wallet_open_orders())
        try:
            await _until_private_rest_waiter(client)
            with pytest.raises(PrivateRestBusyError):
                await client.read_account_balances()
            orders.assert_not_awaited()
        finally:
            client._private_rest_lock.release()
        assert await read == ()
    orders.assert_awaited_once_with({})
    balances.assert_not_awaited()
    assert not client.private_rest_busy()
    assert kr._BUDGETED_LEDGER_READ.get() is False
    assert kr._QUEUED_LEDGER_READ.get() is False
    client._shutdown_rest_pool()


@pytest.mark.parametrize("reply", ["BalanceEx", "OpenPositions", "OpenOrders"])
async def test_account_reply_comes_back_as_kraken_sent_it(reply: KrakenAccountReply) -> None:
    """Read an account reply from its own endpoint without converting anything.

    Given: An endpoint that CCXT knows and a text that a float would shorten.
    When: The background read runs.
    Then: The result object is unchanged and the endpoint was called once.
    """
    client = _real_ledger_client(_ledger_body())
    rows = {"XXBT": {"balance": "0.1234567890", "hold_trade": "0.0000000000"}}
    endpoint = AsyncMock(return_value={"error": [], "result": rows})
    name = f"privatePost{reply}"
    assert callable(getattr(ccxt.kraken(), name))
    with patch.object(kr, "read_cut_payload", endpoint):
        assert await client.read_account_reply(reply) == rows
    endpoint.assert_awaited_once_with(
        client._get_ledger_ccxt_client(), reply, {}, started_at=client._private_rest_started
    )
    client._shutdown_rest_pool()


async def test_account_reply_never_queues_before_an_order() -> None:
    """Give up at once while another private call has the connection.

    Given: A private call in flight.
    When: The background read is asked for.
    Then: It stops without calling Kraken and leaves nobody waiting.
    """
    client = _real_ledger_client(_ledger_body())
    endpoint = AsyncMock()
    await client._private_rest_lock.acquire()
    with (
        patch.object(kr, "read_cut_payload", endpoint),
        pytest.raises(PrivateRestBusyError),
    ):
        await client.read_account_reply("BalanceEx")
    client._private_rest_lock.release()
    endpoint.assert_not_awaited()
    assert not client.private_rest_busy()
    client._shutdown_rest_pool()


async def test_failed_account_read_behind_an_order_leaves_the_trading_circuit_alone() -> None:
    """A read that queues like an order is still not counted as a trading call.

    Given: One earlier trading failure and an account read that cannot connect.
    When: The read fails and the next one succeeds.
    Then: The trading failure count is unchanged both times.
    """
    client = _real_ledger_client(_ledger_body())
    client._circuit_failures = 1
    orders = AsyncMock(
        side_effect=[
            ccxt.NetworkError("connection reset"),
            {"error": [], "result": {"open": {}}},
        ]
    )
    with patch.object(
        client._get_ledger_ccxt_client(), "privatePostOpenOrders", orders, create=True
    ):
        with pytest.raises(ccxt.NetworkError, match="connection reset"):
            await client.read_wallet_open_orders()
        assert client._circuit_failures == 1
        assert await client.read_wallet_open_orders() == ()
    assert client._circuit_failures == 1
    client._shutdown_rest_pool()


@pytest.mark.asyncio
async def test_permission_denied_becomes_ledger_permission_missing() -> None:
    """Permission failures become one typed error and other failures propagate.

    Given a PermissionDenied error, a permission message, a typed permission error,
        and an unrelated runtime error,
    When each is raised by the existing private method,
    Then permission cases raise KrakenLedgerPermissionMissingError and the other error
        stays a RuntimeError.
    """
    denied, _, _ = _client(ccxt.PermissionDenied("nope"), _trade_body())
    with pytest.raises(KrakenLedgerPermissionMissingError):
        await denied.read_venue_ledger_page(1, 2, 0)
    message, _, _ = _client(RuntimeError("EAPI:Invalid permissions"), _trade_body())
    with pytest.raises(KrakenLedgerPermissionMissingError, match="EAPI:Invalid permissions"):
        await message.read_venue_ledger_page(1, 2, 0)
    typed = KrakenLedgerPermissionMissingError("denied")
    explicit, _, _ = _client(typed, _trade_body())
    with pytest.raises(KrakenLedgerPermissionMissingError) as caught:
        await explicit.read_venue_ledger_page(1, 2, 0)
    assert caught.value is typed
    other, _, _ = _client(_ledger_body(), RuntimeError("network"))
    with pytest.raises(RuntimeError, match="network"):
        await other.read_trade_balance()
    envelope, _, _ = _client({"error": ["Invalid permissions"], "result": {}}, _trade_body())
    with pytest.raises(KrakenLedgerPermissionMissingError, match="Invalid permissions"):
        await envelope.read_venue_ledger_page(1, 2, 0)


@pytest.mark.asyncio
async def test_malformed_ledger_envelope_raises_value_error() -> None:
    """A malformed private envelope is a parse error.

    Given a Ledgers body without a ledger object,
    When the existing client reads it,
    Then ValueError is raised.
    """
    client, _, _ = _client({"error": [], "result": {}}, _trade_body())
    with pytest.raises(ValueError, match="malformed"):
        await client.read_venue_ledger_page(1, 2, 0)


def test_position_evidence_fields_are_retained_without_partial_close() -> None:
    """Keep vol_closed, fee, and rollovertm and still refuse a partial close.

    Given an unclosed row, a row with blank evidence, and a partially closed row,
    When each row is parsed,
    Then evidence is retained only when the venue sent it and the partial close raises.
    """
    observed_at = datetime(2026, 11, 23, 18, 0, tzinfo=UTC)
    parsed = _parse_native_position_entry(
        {"symbol": "BTC/EUR", "info": _info()},
        observed_at,
    )
    assert parsed.vol_closed == 0.0
    assert parsed.fee == "0.13000"
    assert parsed.rollovertm == "1785585600"
    blank = _parse_native_position_entry(
        {"symbol": "BTC/EUR", "info": _info(fee="  ", rollovertm=None)},
        observed_at,
    )
    assert blank.vol_closed == 0.0
    assert blank.fee is None
    assert blank.rollovertm is None
    assert _optional_position_text({"fee": "0.13000"}, "fee") == "0.13000"
    assert _optional_position_text({"fee": "  "}, "fee") is None
    assert _optional_position_text({"fee": 1}, "fee") == "1"
    assert _optional_position_text({}, "fee") is None
    with pytest.raises(ValueError, match="not faithfully interpretable"):
        _parse_native_position_entry(
            {"symbol": "BTC/EUR", "info": _info(vol_closed="0.00200000")},
            observed_at,
        )


@pytest.mark.asyncio
async def test_disconnect_closes_main_and_dedicated_ledger_sessions() -> None:
    """Disconnect closes both CCXT sessions without touching their identities.

    Given existing main and lazily built ledger clients with open sessions,
    When disconnect runs,
    Then both session close methods and the normal worker shutdown are called.
    """
    client, ledger, _ = _client(_ledger_body(), _trade_body())
    main = client._ccxt_client
    main.session = MagicMock()
    ledger.session = MagicMock()
    close_ws = AsyncMock()
    shutdown = MagicMock()
    with (
        patch.object(client, "_close_ws_client", close_ws),
        patch.object(client, "_shutdown_rest_pool", shutdown),
    ):
        await client.disconnect()
    close_ws.assert_awaited_once()
    main.session.close.assert_called_once_with()
    ledger.session.close.assert_called_once_with()
    shutdown.assert_called_once_with()
    assert client._ccxt_client is main
    assert client._ledger_ccxt_client is ledger


@pytest.mark.asyncio
async def test_six_ledger_timeouts_do_not_open_or_delay_trading_circuit() -> None:
    """Six observation timeouts leave trading circuit state untouched.

    Given six consecutive CCXT RequestTimeout failures from ledger reads,
    When a classified private trading call follows,
    Then no observation failure is recorded, the breaker stays closed, and trading runs.
    """
    client = _real_ledger_client(ccxt.RequestTimeout("ledger timeout"))

    async def trading() -> str:
        return "trading-ok"

    try:
        with patch.object(
            client,
            "_record_unretried_network_failure",
            wraps=client._record_unretried_network_failure,
        ) as record:
            for _ in range(6):
                with pytest.raises(TimeoutError, match="ledger timeout") as caught:
                    await client.read_venue_ledger_page(1, 2, 0)
                assert type(caught.value) is TimeoutError
            record.assert_not_called()
        assert client._circuit_failures == 0
        assert client._circuit_open_until == 0.0
        assert kr._BUDGETED_LEDGER_READ.get() is False
        result = await client._with_retry(
            trading,
            retry_network_errors=False,
            egress_kind="private_mutation",
            egress_operation="test_trading_after_ledger_timeouts",
            egress_target=kr.ccxt_proxy_target(client._ccxt_client),
        )
        assert result == "trading-ok"
    finally:
        client._shutdown_rest_pool()


@pytest.mark.asyncio
async def test_successful_ledger_read_preserves_trading_failure_count() -> None:
    """A successful observation cannot mask an existing trading outage.

    Given three trading circuit failures,
    When one ledger read succeeds,
    Then the failure count remains three.
    """
    client = _real_ledger_client(_ledger_body())
    client._circuit_failures = 3
    try:
        page = await client.read_venue_ledger_page(1, 2, 0)
        assert page.count == 1
        assert client._circuit_failures == 3
        assert client._circuit_open_until == 0.0
        assert kr._BUDGETED_LEDGER_READ.get() is False
    finally:
        client._shutdown_rest_pool()


@pytest.mark.asyncio
async def test_trading_network_failure_still_trips_circuit_breaker() -> None:
    """The budgeted-read exemption never changes trading failure accounting.

    Given a classified trading call one network failure from the threshold,
    When it fails without a retry,
    Then the trading breaker opens as before.
    """
    client = _real_ledger_client(_ledger_body())
    client._circuit_failures = client._max_failures - 1

    async def trading_failure() -> None:
        raise ccxt.NetworkError("trading offline")

    try:
        with pytest.raises(ccxt.NetworkError, match="trading offline"):
            await client._with_retry(
                trading_failure,
                retry_network_errors=False,
                egress_kind="private_mutation",
                egress_operation="test_trading_network_failure",
                egress_target=kr.ccxt_proxy_target(client._ccxt_client),
            )
        assert client._circuit_failures == client._max_failures
        assert client._circuit_open_until > time.time()
        assert kr._BUDGETED_LEDGER_READ.get() is False
    finally:
        client._shutdown_rest_pool()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("starting_failures", "trading_fails", "expected_failures"),
    [(0, True, 1), (2, False, 0)],
)
async def test_budgeted_marker_does_not_leak_into_concurrent_trading_call(
    starting_failures: int,
    trading_fails: bool,
    expected_failures: int,
) -> None:
    """A trading call in another task keeps normal circuit accounting.

    Given a ledger read in flight in one task, holding the private lock,
    When a classified trading call in a second task queues behind it and then
        fails with a network error or succeeds,
    Then the trading failure is counted or the count is reset as usual, because
        the budgeted-read marker is scoped to the ledger task only.
    """
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    ledger_client = _Ccxt(_ledger_body(), _trade_body())
    client._ledger_ccxt_client = ledger_client
    client._circuit_failures = starting_failures
    ledger_started = asyncio.Event()
    release_ledger = asyncio.Event()

    async def blocking_ledgers(params: dict[str, object]) -> object:
        ledger_client.ledger_params.append(params)
        ledger_started.set()
        await release_ledger.wait()
        return ledger_client.ledgers_body

    async def trading() -> str:
        if trading_fails:
            raise ccxt.RequestTimeout("trading timeout")
        return "trading-ok"

    async def run_trading() -> str | None:
        try:
            result: str = await client._with_retry(
                trading,
                retry_network_errors=False,
                egress_kind="private_mutation",
                egress_operation="test_concurrent_trading",
                egress_target=kr.ccxt_proxy_target(client._ccxt_client),
            )
        except ccxt.RequestTimeout:
            return None
        return result

    try:
        with patch.object(ledger_client, "privatePostLedgers", blocking_ledgers):
            ledger_task = asyncio.create_task(client.read_venue_ledger_page(1, 2, 0))
            await asyncio.wait_for(ledger_started.wait(), timeout=5)
            trading_task = asyncio.create_task(run_trading())
            await asyncio.wait_for(_until_private_rest_waiter(client), timeout=5)
            release_ledger.set()
            page = await asyncio.wait_for(ledger_task, timeout=5)
            trading_result = await asyncio.wait_for(trading_task, timeout=5)
        assert page.count == 1
        assert ledger_client.ledger_params == [{"start": 1, "end": 2, "ofs": 0}]
        assert trading_result == (None if trading_fails else "trading-ok")
        assert client._circuit_failures == expected_failures
        assert kr._BUDGETED_LEDGER_READ.get() is False
    finally:
        client._shutdown_rest_pool()


@pytest.mark.asyncio
async def test_open_trading_circuit_refuses_ledger_read_and_resets_marker() -> None:
    """An existing trading-open breaker still refuses reads before CCXT entry.

    Given an open trading circuit,
    When a ledger read is attempted and refused,
    Then no endpoint call occurs, trading state is preserved, and the marker resets.
    """
    client = _real_ledger_client(_ledger_body())
    client._circuit_failures = 3
    client._circuit_open_until = time.time() + 60.0
    try:
        with pytest.raises(CircuitBreakerOpenError, match="Circuit breaker open"):
            await client.read_venue_ledger_page(1, 2, 0)
        ledger = client._ledger_ccxt_client
        assert ledger is not None
        assert ledger.ledger_params == []
        assert client._circuit_failures == 3
        assert kr._BUDGETED_LEDGER_READ.get() is False
    finally:
        client._shutdown_rest_pool()


@pytest.mark.asyncio
async def test_budgeted_rate_limit_and_permission_errors_do_not_retry() -> None:
    """Budgeted private calls never hide extra counter spending.

    Given the real retry wrapper and a private endpoint rejecting a read,
    When ledger or TradeBalance observation calls it,
    Then only one attempt occurs for rate limits, missing permission, and network errors.
    """
    for error in (
        ccxt.RateLimitExceeded("slow down"),
        ccxt.PermissionDenied("permission missing"),
        ccxt.NetworkError("disconnected"),
        ccxt.RequestTimeout("timed out"),
        PrivateRestBusyError("busy"),
    ):
        client, _, _ = _client(_ledger_body(), _trade_body())
        client._circuit_open_until = 0.0
        client._circuit_failures = 0
        client._max_failures = 5
        client._with_retry = KrakenExchangeClient._with_retry.__get__(client)
        invoke = AsyncMock(side_effect=error)
        with (
            patch.object(client, "_invoke_with_retry_slot", invoke),
            patch.object(client, "_record_unretried_network_failure") as record,
        ):
            expected = type(error)
            if isinstance(error, ccxt.PermissionDenied):
                expected = KrakenLedgerPermissionMissingError
            if isinstance(error, ccxt.RequestTimeout):
                expected = TimeoutError
            with pytest.raises(expected):
                await client.read_venue_ledger_page(10, 20, 0)
        invoke.assert_awaited_once()
        assert client._circuit_failures == 0
        assert kr._BUDGETED_LEDGER_READ.get() is False
        record.assert_not_called()


@pytest.mark.parametrize("value", [1785585600, 1785585600.5, "1785585600"])
def test_numeric_position_evidence_is_retained(value: int | float | str) -> None:
    """Numeric venue evidence survives serialization.

    Given a numeric or textual rollover timestamp,
    When a position is parsed,
    Then its exact rendered value is retained without changing position arithmetic.
    """
    parsed = _parse_native_position_entry(
        {"symbol": "BTC/EUR", "info": _info(rollovertm=value)},
        datetime(2026, 11, 23, 18, 0, tzinfo=UTC),
    )
    assert parsed.rollovertm == str(value)


@pytest.mark.parametrize("value", [True, float("nan"), float("inf"), None])
def test_invalid_numeric_position_evidence_is_absent(value: object) -> None:
    """Invalid evidence does not masquerade as a venue timestamp.

    Given a boolean, nonfinite number, or absent timestamp,
    When the optional field is read,
    Then no evidence string is invented.
    """
    assert _optional_position_text({"rollovertm": value}, "rollovertm") is None


async def test_equity_uses_eur_on_the_private_ledger_client() -> None:
    """Request the entire equivalent balance in settlement currency.

    Given an isolated ledger client and a separate order client,
    When the sampler requests its equity evidence,
    Then the private ledger client sends ZEUR explicitly and keeps the margin result.
    """
    client, ledger, _ = _client(_ledger_body(), _trade_body())
    balance = await client.read_eur_trade_balance()
    assert ledger.trade_params == [{"asset": "ZEUR"}]
    assert balance.eb == "1"
    assert client._ccxt_client.trade_params == []


@pytest.mark.parametrize("liability", [None, "not-a-number", "0.001", "0"])
async def test_loss_sampler_keeps_its_existing_equity_contract(liability: object) -> None:
    """Isolate the loss sampler from optional evidence used by a cash cut.

    Given a valid EUR summary with an additional liability field,
    When the loss sampler requests equity,
    Then the original equity fields are available from the same single read.
    """
    payload = _trade_body()
    summary = payload["result"]
    assert isinstance(summary, dict)
    summary["cl"] = liability
    client, ledger, _ = _client(_ledger_body(), payload)
    balance = await client.read_eur_trade_balance()
    assert balance.eb == "1"
    assert balance.cl is None
    assert ledger.trade_params == [{"asset": "ZEUR"}]
    assert summary["cl"] == liability


async def test_loss_sampler_keeps_exchange_errors() -> None:
    """Discard only the unrelated field in the EUR response.

    Given a denied TradeBalance call,
    When the loss sampler reads the response,
    Then the error is propagated without a second call.
    """
    client, ledger, _ = _client(_ledger_body(), {"error": ["EGeneral:Permission denied"]})
    with pytest.raises(KrakenLedgerPermissionMissingError):
        await client.read_eur_trade_balance()
    assert ledger.trade_params == [{"asset": "ZEUR"}]


async def test_observer_bounds_all_ledger_calls_and_preserves_history_cost() -> None:
    """Bound each request after acquiring the nonce lock and charge the full history cost.

    Given a cold account ID, a trade summary and one ledger page,
    When the account observer reads each on the executor's client,
    Then all three take the cancellable transport and the page retains its normal counter cost.
    """
    client = _real_ledger_client(_ledger_body())
    identity = "AA00 0000 0000 0001"
    endpoint = AsyncMock(
        side_effect=[
            {"error": [], "result": {"iban": identity}},
            _trade_body(),
            {"error": [], "result": {"ledger": {}, "count": None}},
        ]
    )
    ticks = iter([0.0])
    client._call_counter = KrakenCallCounter(STARTER, lambda: next(ticks, 60.0))
    history = client._call_counter.limit.points("privatePostLedgers")
    try:
        with (
            patch.object(kr, "read_cut_payload", endpoint),
            kr.background_ledger_reads(lambda: False),
        ):
            assert await client.read_wallet_account_id(queue=False) == identity
            assert (await client.read_trade_balance()).eb == "1"
            page = await client.read_venue_ledger_cursor_page(10, 20, "opaque+/=")
            assert not page.entries
        assert [item.args[1] for item in endpoint.await_args_list] == [
            "GetApiKeyInfo",
            "TradeBalance",
            "Ledgers",
        ]
        endpoint.assert_awaited_with(
            client._get_ledger_ccxt_client(),
            "Ledgers",
            {"start": 10, "end": 20, "with_cursor": "true", "cursor": "opaque+/="},
            started_at=client._private_rest_started,
        )
        assert history > 1
        assert client._call_counter.level == 2 + history
        assert kr._OBSERVER_GUARD.get() is None
    finally:
        client._shutdown_rest_pool()


@pytest.mark.parametrize(
    ("transport_error", "expected_error"),
    [
        (ccxt.RequestTimeout("response deadline"), KrakenLedgerRequestTimeoutError),
        (TimeoutError("local deadline"), TimeoutError),
    ],
)
async def test_observer_cursor_distinguishes_venue_request_timeout(
    transport_error: Exception, expected_error: type[TimeoutError]
) -> None:
    """Preserve which timeout can be retried through the real private wrapper.

    Given a cursor request sent by the observer through the dedicated transport,
    When the request times out or a plain timeout escapes the transport,
    Then only the request timeout comes back with the retryable type.
    """
    client = _real_ledger_client(_ledger_body())
    endpoint = AsyncMock(side_effect=transport_error)
    try:
        with (
            patch.object(kr, "read_cut_payload", endpoint),
            kr.background_ledger_reads(lambda: False),
            pytest.raises(expected_error) as caught,
        ):
            await client.read_venue_ledger_cursor_page(10, 20, "continue")
        assert type(caught.value) is expected_error
        endpoint.assert_awaited_once_with(
            client._get_ledger_ccxt_client(),
            "Ledgers",
            {"start": 10, "end": 20, "with_cursor": "true", "cursor": "continue"},
            started_at=client._private_rest_started,
        )
        assert not client.private_rest_busy()
    finally:
        client._shutdown_rest_pool()


async def test_observer_waits_for_an_idle_slot_without_joining_private_queue() -> None:
    """A busy key at the start of a pass need not discard that pass.

    Given another task holding the private key,
    When it finishes while a ledger page is waiting,
    Then the page is sent once without ever waiting in front of an order.
    """
    client = _real_ledger_client(_ledger_body())
    endpoint = AsyncMock(return_value={"error": [], "result": {"ledger": {}, "count": None}})
    try:
        with (
            patch.object(kr, "read_cut_payload", endpoint),
            kr.background_ledger_reads(lambda: False),
        ):
            async with client._private_rest_lock:
                page = asyncio.create_task(client.read_venue_ledger_cursor_page(10, 20))
                await asyncio.sleep(0.02)
                assert not page.done()
                assert client._private_rest_waiters == 0
                endpoint.assert_not_awaited()
            assert (await page).next_cursor is None
        endpoint.assert_awaited_once()
        assert not client.private_rest_busy()
    finally:
        client._shutdown_rest_pool()


async def test_completed_order_during_pacing_still_prevents_dispatch() -> None:
    """Catch orders whose entire lifetime fits inside a background pacing wait.

    Given a private call held back for the REST counter,
    When an order starts and ends while that call is waiting,
    Then the next lock attempt notices the changed generation and sends nothing.
    """
    client = _real_ledger_client(_ledger_body())
    endpoint = AsyncMock()
    changed = False

    async def dispatch_order(delay: float) -> None:
        nonlocal changed
        assert delay > 0
        assert not client._private_rest_lock.locked()
        changed = True

    client._call_counter = KrakenCallCounter(STARTER, lambda: 0.0)
    client._call_counter.fill()
    try:
        with (
            patch.object(kr, "read_cut_payload", endpoint),
            patch.object(kr, "_turn_sleep", dispatch_order),
            kr.background_ledger_reads(lambda: changed),
            pytest.raises(PrivateRestBusyError, match="interrupted"),
        ):
            await client.read_venue_ledger_cursor_page(10, 20)
        endpoint.assert_not_awaited()
        assert changed
        assert kr._OBSERVER_GUARD.get() is None
        assert not client.private_rest_busy()
    finally:
        client._shutdown_rest_pool()


async def test_ledger_retry_expires_while_waiting_for_counter_room() -> None:
    """Stop an approved retry that expires during normal private pacing.

    Given a retry has more than three seconds left and its key needs counter room,
    When the first 250 millisecond sleep resumes after the cutoff,
    Then the retry never reaches transport and the counter records no request.
    """
    client = _real_ledger_client(_ledger_body())
    endpoint = AsyncMock()
    now = 0.0
    counter = KrakenCallCounter(STARTER, lambda: now)
    client._call_counter = counter
    now = 17.0
    cutoff = now + 4.0

    async def advance_clock(delay: float) -> None:
        """Resume the scheduler after both the cutoff and the counter wait."""
        nonlocal now
        assert delay == 0.25
        assert not client._private_rest_lock.locked()
        now = cutoff + delay

    sleep = AsyncMock(side_effect=advance_clock)
    try:
        with (
            patch.object(kr, "read_cut_payload", endpoint),
            patch.object(kr, "_turn_sleep", sleep),
            patch.object(counter, "add", wraps=counter.add) as debit,
            kr.background_ledger_reads(lambda: False),
            kr.ledger_retry_dispatch(lambda: now < cutoff),
            pytest.raises(PrivateRestBusyError),
        ):
            assert cutoff - now > 3.0
            await client.read_venue_ledger_cursor_page(10, 20, "continue")
        sleep.assert_awaited_once_with(0.25)
        endpoint.assert_not_awaited()
        debit.assert_not_called()
        assert not client.private_rest_busy()
    finally:
        client._shutdown_rest_pool()


async def test_ledger_retry_expires_after_nonce_lock_acquisition() -> None:
    """Release the acquired nonce lock when admission expires before scheduling.

    Given the retry is current and the call counter has room,
    When the real nonce lock acquisition returns after the cutoff,
    Then the caller releases the lock without starting or charging the request.
    """
    client = _real_ledger_client(_ledger_body())
    now = 0.0
    counter = KrakenCallCounter(STARTER, lambda: now)
    client._call_counter = counter
    now = 30.0
    cutoff = now + 4.0
    acquire = client._acquire_turn_lock
    endpoint = AsyncMock()

    async def acquire_after_cutoff(*, observer: bool) -> float:
        """Advance the cutoff clock after the real lock has been acquired."""
        nonlocal now
        waited = await acquire(observer=observer)
        assert client._private_rest_lock.locked()
        now = cutoff + 0.25
        return waited

    try:
        with (
            patch.object(kr, "read_cut_payload", endpoint),
            patch.object(client, "_acquire_turn_lock", acquire_after_cutoff),
            patch.object(counter, "add", wraps=counter.add) as debit,
            kr.background_ledger_reads(lambda: False),
            kr.ledger_retry_dispatch(lambda: now < cutoff),
            pytest.raises(PrivateRestBusyError),
        ):
            await client.read_venue_ledger_cursor_page(10, 20, "continue")
        assert now > cutoff
        endpoint.assert_not_awaited()
        debit.assert_not_called()
        assert not client.private_rest_busy()
    finally:
        client._shutdown_rest_pool()


@pytest.mark.parametrize("expires_before_send", [False, True])
async def test_ledger_retry_rechecks_cutoff_at_the_wire_boundary(expires_before_send: bool) -> None:
    """Charge the request at dispatch under the nonce lock.

    Given a retry acquires an idle private slot before its cutoff,
    When the transport checks permission immediately before sending,
    Then a current retry sends the frozen query once and an expired retry sends nothing.
    """
    client = _real_ledger_client(_ledger_body())
    now = 0.0
    counter = KrakenCallCounter(STARTER, lambda: now)
    client._call_counter = counter
    now = 30.0
    cutoff = now + 4.0
    wire = MagicMock()

    async def transport(
        signer: object,
        operation: str,
        params: dict[str, object],
        *,
        started_at: float,
        before_send: Callable[[], None] | None = None,
    ) -> dict[str, object]:
        """Hold the nonce lock until the last dispatch check has run."""
        nonlocal now
        assert signer is client._get_ledger_ccxt_client()
        assert started_at == client._private_rest_started
        assert client._private_rest_lock.locked()
        assert counter.level == 0
        if expires_before_send:
            now = cutoff + 0.25
        assert before_send is not None
        before_send()
        wire(operation, params)
        return {"error": [], "result": {"ledger": {}, "count": None}}

    endpoint = AsyncMock(side_effect=transport)
    expectation = pytest.raises(PrivateRestBusyError) if expires_before_send else nullcontext()
    try:
        with (
            patch.object(kr, "read_cut_payload", endpoint),
            patch.object(counter, "add", wraps=counter.add) as debit,
            kr.background_ledger_reads(lambda: False),
            kr.ledger_retry_dispatch(lambda: now < cutoff),
            expectation,
        ):
            assert (await client.read_venue_ledger_cursor_page(10, 20, "continue")).entries == ()
        endpoint.assert_awaited_once()
        if expires_before_send:
            wire.assert_not_called()
            debit.assert_not_called()
        else:
            wire.assert_called_once_with(
                "Ledgers", {"start": 10, "end": 20, "with_cursor": "true", "cursor": "continue"}
            )
            debit.assert_called_once_with(counter.limit.points("privatePostLedgers"))
        assert not client.private_rest_busy()
    finally:
        client._shutdown_rest_pool()


async def test_order_arriving_after_lock_acquisition_prevents_send() -> None:
    """Recheck the order generation inside the shielded invocation.

    Given an idle private slot when the request starts,
    When a new order arrives between lock acquisition and the scheduled send,
    Then no background request escapes and the nonce lock is released.
    """
    client = _real_ledger_client(_ledger_body())
    endpoint = AsyncMock()
    try:
        with (
            patch.object(kr, "read_cut_payload", endpoint),
            kr.background_ledger_reads(client._private_rest_lock.locked),
            pytest.raises(PrivateRestBusyError, match="interrupted"),
        ):
            await client.read_trade_balance()
        endpoint.assert_not_awaited()
        assert not client.private_rest_busy()
    finally:
        client._shutdown_rest_pool()
