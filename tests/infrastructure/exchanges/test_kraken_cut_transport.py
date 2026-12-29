"""Network boundary of a bounded Kraken account comparison."""

import asyncio
import base64
from collections.abc import AsyncIterator
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch
from urllib.parse import parse_qs

import ccxt
import httpx
import pytest

from snapper.infrastructure.exchanges import kraken_cut_transport as transport
from snapper.infrastructure.exchanges.implementations.kraken import PrivateRestBusyError
from snapper.infrastructure.exchanges.kraken_cut_transport import CutEndpoint
from snapper.infrastructure.exchanges.kraken_cut_transport import read_cut_payload
from snapper.infrastructure.network.egress_context import current_egress_identity
from snapper.infrastructure.network.egress_context import executor_egress_scope

_URL = "https://api.kraken.com/0/private/BalanceEx"
_LEDGERS_URL = "https://api.kraken.com/0/private/Ledgers"
_WINDOW: dict[str, object] = {"start": 0, "end": 7, "with_cursor": "true"}
_REPLY = {"error": [], "result": {"ZEUR": {"balance": "1.230000"}}}


@pytest.fixture
def signer() -> ccxt.kraken:
    """Use a real CCXT signer with synthetic credentials."""
    return ccxt.kraken({"apiKey": "test-key", "secret": base64.b64encode(b"test").decode()})


@pytest.fixture
def post(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    """Intercept each request before it leaves the test."""
    send = AsyncMock(
        return_value=httpx.Response(200, request=httpx.Request("POST", _URL), json=_REPLY)
    )
    monkeypatch.setattr(httpx.AsyncClient, "send", send)
    monkeypatch.setattr(transport, "get_egress_pool", lambda: None)
    monkeypatch.setattr(transport, "reserve_executor_vpn", lambda *_: None)
    return send


async def test_cut_signs_and_preserves_a_private_reply(
    signer: ccxt.kraken, post: AsyncMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Send only a signed read with the same clock used for pacing.

    Given: No egress pool and a new ledger client.
    When: A cut reads the balance.
    Then: The signer records the start, the decimal text survives and no proxy is inherited.
    """
    log = MagicMock()
    monkeypatch.setattr(transport, "logger", log)
    assert signer.lastRestRequestTimestamp == 0
    assert (
        await read_cut_payload(
            signer, "BalanceEx", {}, started_at=asyncio.get_running_loop().time()
        )
        == _REPLY
    )
    assert signer.lastRestRequestTimestamp > 0
    post.assert_awaited_once()
    request = post.await_args
    assert request is not None
    sent = request.kwargs["request"]
    assert sent.method == "POST"
    assert str(sent.url) == _URL
    assert sent.headers["API-Key"] == "test-key"
    assert sent.headers["API-Sign"]
    assert sent.headers["Accept-Encoding"] == "identity"
    assert sent.content.startswith(b"nonce=")
    assert current_egress_identity() is None
    log.info.assert_not_called()


@pytest.mark.parametrize("admitted", [True, False])
async def test_cut_applies_admission_after_signing_and_before_stream(
    signer: ccxt.kraken, post: AsyncMock, monkeypatch: pytest.MonkeyPatch, admitted: bool
) -> None:
    """Apply the final ledger admission check at the transport boundary.

    Given: A ledger page and an optional guard that admits or refuses dispatch.
    When: The client has finished signing the request.
    Then: The guard runs once before the stream, and only admission advances pacing.
    """
    previous_rest = 123
    signer.lastRestRequestTimestamp = previous_rest
    sign = MagicMock(wraps=signer.sign)
    monkeypatch.setattr(signer, "sign", sign)

    def admit() -> None:
        """Check the signed request before opening the stream or recording its send."""
        sign.assert_called_once_with("Ledgers", ["private"], "POST", _WINDOW)
        stream.assert_not_called()
        assert signer.lastRestRequestTimestamp == previous_rest
        if not admitted:
            raise PrivateRestBusyError("Slot taken before dispatch")

    async def send(**kwargs: object) -> httpx.Response:
        """Observe the pacing timestamp at HTTP dispatch."""
        del kwargs
        guard.assert_called_once_with()
        assert signer.lastRestRequestTimestamp > previous_rest
        return httpx.Response(200, request=httpx.Request("POST", _LEDGERS_URL), json=_REPLY)

    guard = MagicMock(side_effect=admit)
    post.side_effect = send
    with patch.object(
        httpx.AsyncClient, "stream", autospec=True, side_effect=httpx.AsyncClient.stream
    ) as stream:
        read = read_cut_payload(
            signer,
            "Ledgers",
            _WINDOW,
            started_at=asyncio.get_running_loop().time(),
            before_send=guard,
        )
        if admitted:
            assert await read == _REPLY
            stream.assert_called_once()
            post.assert_awaited_once()
        else:
            with pytest.raises(PrivateRestBusyError, match="Slot taken before dispatch"):
                await read
            stream.assert_not_called()
            post.assert_not_awaited()
            assert signer.lastRestRequestTimestamp == previous_rest
    guard.assert_called_once_with()


@pytest.mark.parametrize("vpn", [True, False])
async def test_cut_keeps_executor_route(
    signer: ccxt.kraken, post: AsyncMock, monkeypatch: pytest.MonkeyPatch, vpn: bool
) -> None:
    """Preserve the selected route throughout a cut.

    Given: An executor using the VPN pool or the private direct route.
    When: A request fails after dispatch.
    Then: The reservation is released without a second attempt or an identity leak.
    """
    pool = MagicMock()
    reservation = pool.reserve_private_direct.return_value
    reservation.proxy_url = "socks5h://localhost:1080" if vpn else None
    monkeypatch.setattr(transport, "get_egress_pool", lambda: pool)
    monkeypatch.setattr(transport, "reserve_executor_vpn", lambda *_: reservation if vpn else None)
    create = MagicMock(wraps=httpx.AsyncClient)
    monkeypatch.setattr(httpx, "AsyncClient", create)
    post.side_effect = httpx.ConnectError("unavailable")
    with executor_egress_scope(exchange="kraken", operation="observe", prefer_vpn=vpn):
        before = current_egress_identity()
        with pytest.raises(ccxt.NetworkError, match="comparison failed"):
            await read_cut_payload(
                signer, "BalanceEx", {}, started_at=asyncio.get_running_loop().time()
            )
        assert current_egress_identity() == before
    assert pool.reserve_private_direct.call_count == int(not vpn)
    assert reservation.quarantine.call_count == int(vpn)
    create.assert_called_once_with(
        proxy=reservation.proxy_url, trust_env=False, follow_redirects=False
    )
    post.assert_awaited_once()
    reservation.release.assert_called_once_with()


async def test_empty_pool_keeps_a_private_read_direct(
    signer: ccxt.kraken, post: AsyncMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Allow a configured but empty pool.

    Given: No routes.
    When: A cut runs.
    Then: No reservation is required.
    """
    pool = MagicMock()
    pool.size.return_value = 0
    monkeypatch.setattr(transport, "get_egress_pool", lambda: pool)
    assert (
        await read_cut_payload(
            signer, "BalanceEx", {}, started_at=asyncio.get_running_loop().time()
        )
        == _REPLY
    )
    pool.reserve_private_direct.assert_not_called()
    post.assert_awaited_once()


@pytest.mark.parametrize("cursor", [None, "opaque+/= token"])
async def test_cut_signs_only_the_requested_ledger_page(
    signer: ccxt.kraken, post: AsyncMock, monkeypatch: pytest.MonkeyPatch, cursor: str | None
) -> None:
    """Preserve the exact wire bounds and optional opaque token.

    Given: A first page or a continuation for the same ledger window.
    When: The caller's dictionary changes during route selection.
    Then: The signed form contains just the nonce and those exact parameters.
    """
    params = _WINDOW.copy()
    if cursor is not None:
        params["cursor"] = cursor
    expected = {key: [str(value)] for key, value in params.items()}

    def mutate(*args: object) -> None:
        """Simulate a late change to the caller's parameters after validation."""
        del args
        params["type"] = "trade"

    monkeypatch.setattr(transport, "reserve_executor_vpn", mutate)
    await read_cut_payload(signer, "Ledgers", params, started_at=asyncio.get_running_loop().time())
    post.assert_awaited_once()
    sent = post.await_args
    assert sent is not None
    request = sent.kwargs["request"]
    assert str(request.url) == _LEDGERS_URL
    assert request.headers["API-Sign"]
    fields = parse_qs(request.content.decode(), strict_parsing=True)
    assert fields.pop("nonce")[0].isdigit()
    assert params["type"] == "trade"
    assert fields == expected


@pytest.mark.parametrize(
    "params",
    [
        {},
        {"start": 0, "end": 7},
        {"start": 0, "with_cursor": "true"},
        {"end": 7, "with_cursor": "true"},
        {**_WINDOW, "start": -1},
        {**_WINDOW, "start": 8},
        {**_WINDOW, "start": False},
        {**_WINDOW, "end": True},
        {**_WINDOW, "end": 7.0},
        {**_WINDOW, "start": "0"},
        {**_WINDOW, "with_cursor": True},
        {**_WINDOW, "with_cursor": "True"},
        {**_WINDOW, "cursor": None},
        {**_WINDOW, "cursor": "  "},
        {**_WINDOW, "cursor": 2},
        {**_WINDOW, "ofs": 1},
        {**_WINDOW, "type": "trade"},
        {**_WINDOW, "cursor": "x", "nonce": "0"},
    ],
)
async def test_cut_rejects_an_ambiguous_ledger_query(
    signer: ccxt.kraken, post: AsyncMock, params: dict[str, object]
) -> None:
    """Reject malformed or filtered ledger windows before dispatch.

    Given: A ledger request that cannot establish an exact cursor window.
    When: The observer tries to read it.
    Then: No nonce is spent and no HTTP call leaves the client.
    """
    with pytest.raises(ValueError):
        await read_cut_payload(
            signer, "Ledgers", params, started_at=asyncio.get_running_loop().time()
        )
    assert signer.lastRestRequestTimestamp == 0
    post.assert_not_awaited()


@pytest.mark.parametrize("failed", [False, True])
async def test_ledger_timing_excludes_signing_and_cleanup(
    signer: ccxt.kraken, post: AsyncMock, monkeypatch: pytest.MonkeyPatch, failed: bool
) -> None:
    """Record only the interval between dispatch and the last body read.

    Given: A quarter second for signing and another for closing the stream.
    When: Headers arrive after half a second and the body takes an eighth of a second.
    Then: Only the HTTP duration and receipt flag are logged, even on failure.
    """
    loop = asyncio.get_running_loop()
    started = clock = loop.time()
    log = MagicMock()
    monkeypatch.setattr(transport, "logger", log)
    monkeypatch.setattr(loop, "time", lambda: clock)

    def sign(*args: object) -> dict[str, object]:
        """Advance the clock during signing."""
        nonlocal clock
        del args
        clock += 0.25
        return {"headers": {}, "url": _LEDGERS_URL, "body": "nonce=1"}

    class TimedStream(httpx.AsyncByteStream):
        """Model both body latency and the separate response teardown."""

        async def __aiter__(self) -> AsyncIterator[bytes]:
            nonlocal clock
            clock += 0.125
            if failed:
                raise httpx.ReadError("private data")
            yield b'{"error":[],"result":{"private":"data"}}'

        async def aclose(self) -> None:
            nonlocal clock
            clock += 0.25

    async def delayed_headers(**kwargs: object) -> httpx.Response:
        """Advance the clock while waiting for the response headers."""
        nonlocal clock
        del kwargs
        clock += 0.5
        return httpx.Response(
            200, request=httpx.Request("POST", _LEDGERS_URL), stream=TimedStream()
        )

    monkeypatch.setattr(signer, "sign", sign)
    post.side_effect = delayed_headers
    read = read_cut_payload(signer, "Ledgers", {**_WINDOW, "end": 0}, started_at=started)
    if failed:
        with pytest.raises(ccxt.NetworkError):
            await read
    else:
        await read
    assert clock - started == 1.125
    log.info.assert_called_once_with(
        "Kraken Ledgers HTTP duration_ms={duration_ms:.3f} body_received={body_received}",
        duration_ms=625.0,
        body_received=not failed,
    )


@pytest.mark.parametrize(("endpoint", "params"), [("AddOrder", {}), ("OpenOrders", {"id": 1})])
async def test_accept_only_whole_account_reads(
    signer: ccxt.kraken, post: AsyncMock, endpoint: str, params: dict[str, object]
) -> None:
    """Keep the other five reads limited to the whole account.

    Given: A mutation or a request for a subset of the account.
    When: The cut is attempted.
    Then: No HTTP call is made.
    """
    with pytest.raises(ValueError, match="request"):
        await read_cut_payload(
            signer,
            cast(CutEndpoint, endpoint),
            params,
            started_at=asyncio.get_running_loop().time(),
        )
    post.assert_not_awaited()


async def test_unexpected_api_origin_is_refused(signer: ccxt.kraken, post: AsyncMock) -> None:
    """Never send on a different route from the one being certified.

    Given: A signer set to another host.
    When: The signed request is checked.
    Then: It never reaches the transport.
    """
    signer.urls["api"]["private"] = "https://example.invalid"
    with pytest.raises(ValueError, match="destination"):
        await read_cut_payload(
            signer, "BalanceEx", {}, started_at=asyncio.get_running_loop().time()
        )
    post.assert_not_awaited()


@pytest.mark.parametrize(
    ("code", "payload", "failure"),
    [
        (429, {}, ccxt.RateLimitExceeded),
        (200, {"error": ["EAPI:Rate limit exceeded"]}, ccxt.RateLimitExceeded),
        (302, {}, ccxt.NetworkError),
        (503, {}, ccxt.NetworkError),
        (200, {}, ValueError),
        (200, [], ValueError),
    ],
)
async def test_cut_rejects_unsuccessful_responses(
    signer: ccxt.kraken, post: AsyncMock, code: int, payload: object, failure: type[Exception]
) -> None:
    """Fail closed on any rejected read.

    Given: A refusal, redirect or malformed reply.
    When: A cut reads balances.
    Then: The caller gets the appropriate error instead of evidence.
    """
    post.return_value = httpx.Response(code, request=httpx.Request("POST", _URL), json=payload)
    with pytest.raises(failure):
        await read_cut_payload(
            signer, "BalanceEx", {}, started_at=asyncio.get_running_loop().time()
        )
    post.assert_awaited_once()


async def test_deadline_ends_the_transport_before_releasing_its_route(
    signer: ccxt.kraken, post: AsyncMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """End the entire operation even if the transport never replies.

    Given: A transport waiting for an answer.
    When: Its own deadline passes.
    Then: The request has unwound by the time the caller learns of its timeout.
    """
    closed = asyncio.Event()
    route = MagicMock(proxy_url=None)

    async def hang(*args: object, **kwargs: object) -> None:
        """Wait for cancellation as a stalled connection would."""
        del args, kwargs
        try:
            await asyncio.Event().wait()
        finally:
            route.release.assert_not_called()
            closed.set()

    post.side_effect = hang
    monkeypatch.setattr(transport, "reserve_executor_vpn", lambda *_: route)
    assert 0 < transport._CUT_READ_SECONDS < 2
    monkeypatch.setattr(transport, "_CUT_READ_SECONDS", 0.05)
    with pytest.raises(ccxt.RequestTimeout):
        await read_cut_payload(
            signer, "BalanceEx", {}, started_at=asyncio.get_running_loop().time()
        )
    assert closed.is_set()
    route.release.assert_called_once_with()


@pytest.mark.parametrize("encoding", ["identity", "gzip"])
async def test_cut_refuses_unbounded_account_data(
    signer: ccxt.kraken, post: AsyncMock, encoding: str
) -> None:
    """Bound parsing before returning a comparison.

    Given: A compressed or oversized response.
    When: The cut reader inspects the body.
    Then: The entire comparison is discarded.
    """
    response = httpx.Response(
        200, request=httpx.Request("POST", _URL), content=b" " * (transport._MAX_BODY_BYTES + 1)
    )
    response.headers["content-encoding"] = encoding
    post.return_value = response
    with pytest.raises(ValueError, match="encoding|Oversized"):
        await read_cut_payload(
            signer, "BalanceEx", {}, started_at=asyncio.get_running_loop().time()
        )


async def test_no_dispatch_after_lock_budget_expires(signer: ccxt.kraken, post: AsyncMock) -> None:
    """The first turn of the private invocation may be late.

    Given: A client that acquired the lock two seconds ago.
    When: The cut task is first scheduled.
    Then: It releases the key without sending anything.
    """
    with pytest.raises(ccxt.RequestTimeout):
        await read_cut_payload(
            signer, "BalanceEx", {}, started_at=asyncio.get_running_loop().time() - 2
        )
    post.assert_not_awaited()


async def test_reject_late_response_after_synchronous_decode(
    signer: ccxt.kraken, post: AsyncMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A synchronous step can cross the deadline without yielding to a timer.

    Given: A valid reply whose processing consumes the rest of the budget.
    When: The cut reader finishes parsing.
    Then: It discards the stale result.
    """
    loop = asyncio.get_running_loop()
    started = loop.time()
    decode = transport._decode

    def late(body: bytearray) -> object:
        """Advance the clock without sleeping."""
        monkeypatch.setattr(loop, "time", lambda: started + 3)
        return decode(body)

    monkeypatch.setattr(transport, "_decode", late)
    with pytest.raises(ccxt.RequestTimeout):
        await read_cut_payload(signer, "BalanceEx", {}, started_at=started)
    post.assert_awaited_once()


async def test_signing_that_uses_the_remaining_budget_cannot_send(
    signer: ccxt.kraken, post: AsyncMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Check time again at dispatch after preparing the signed request.

    Given: The signer starts before the deadline.
    When: Preparing the request consumes the rest of the budget.
    Then: The client does not send even the first byte.
    """
    loop = asyncio.get_running_loop()
    started = loop.time()

    def late_signature(*args: object) -> dict[str, object]:
        """Simulate a scheduler pause during signing."""
        del args
        monkeypatch.setattr(loop, "time", lambda: started + 3)
        return {"headers": {}, "url": _URL, "body": "nonce=1"}

    monkeypatch.setattr(signer, "sign", late_signature)
    with pytest.raises(ccxt.RequestTimeout):
        await read_cut_payload(signer, "BalanceEx", {}, started_at=started)
    post.assert_not_awaited()
