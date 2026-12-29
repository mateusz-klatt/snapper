"""Network boundary of a bounded Kraken account comparison."""

import asyncio
import base64
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import ccxt
import httpx
import pytest

from snapper.infrastructure.exchanges import kraken_cut_transport as transport
from snapper.infrastructure.exchanges.kraken_cut_transport import CutEndpoint
from snapper.infrastructure.exchanges.kraken_cut_transport import read_cut_payload
from snapper.infrastructure.network.egress_context import current_egress_identity
from snapper.infrastructure.network.egress_context import executor_egress_scope

_URL = "https://api.kraken.com/0/private/BalanceEx"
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
    signer: ccxt.kraken, post: AsyncMock
) -> None:
    """Send only a signed read with the same clock used for pacing.

    Given: No egress pool and a new ledger client.
    When: A cut reads the balance.
    Then: The signer records the start, the decimal text survives and no proxy is inherited.
    """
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


@pytest.mark.parametrize(("endpoint", "params"), [("AddOrder", {}), ("OpenOrders", {"id": 1})])
async def test_accept_only_whole_account_reads(
    signer: ccxt.kraken, post: AsyncMock, endpoint: str, params: dict[str, object]
) -> None:
    """Constrain the helper to the five read calls.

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
