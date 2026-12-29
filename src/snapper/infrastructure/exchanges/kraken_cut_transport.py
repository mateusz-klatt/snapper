"""One cancellable read for a Kraken Spot cash comparison.

A socket timeout on a blocking worker bounds neither a whole reply nor the
worker's lifetime after cancellation. A cut has no reason to delay an order
that long. Sign with the ledger client under its usual nonce lock, but keep
the network operation inside the task that owns that lock. Never retry a cut
on a second route. A later observation can start the whole comparison again.
"""

import asyncio
import json
from collections.abc import Callable
from collections.abc import Iterator
from contextlib import AsyncExitStack
from contextlib import contextmanager
from contextlib import nullcontext
from typing import Final
from typing import Literal

import ccxt
import httpx
from loguru import logger

from snapper.infrastructure.exchanges.kraken_ledger import parse_ledger_cursor_token
from snapper.infrastructure.network.egress_context import current_egress_identity
from snapper.infrastructure.network.egress_context import egress_identity
from snapper.infrastructure.network.egress_pool import get_egress_pool
from snapper.infrastructure.network.egress_pool import reserve_executor_vpn
from snapper.infrastructure.network.egress_reservation import EgressReservation
from snapper.infrastructure.network.egress_reservation import QuarantineReason

type CutEndpoint = Literal[
    "GetApiKeyInfo", "BalanceEx", "TradeBalance", "OpenPositions", "OpenOrders", "Ledgers"
]

_CUT_READ_SECONDS: Final = 1.75
"""Leave a quarter second of the two-second allowance for dispatch and cleanup."""
_HOST: Final = "api.kraken.com"
_MAX_BODY_BYTES: Final = 512 * 1024
"""Larger account replies are inconclusive. Keep local parsing off the order path."""
_WHOLE_ACCOUNT_READS: Final = frozenset(
    {"GetApiKeyInfo", "BalanceEx", "TradeBalance", "OpenPositions", "OpenOrders"}
)


def _valid_read(endpoint: CutEndpoint, params: dict[str, object]) -> bool:
    """Allow only whole-account reads and unfiltered, fixed ledger windows."""
    if endpoint != "Ledgers":
        return endpoint in _WHOLE_ACCOUNT_READS and not params
    start, end = params.get("start"), params.get("end")
    return (
        params.keys() <= {"start", "end", "with_cursor", "cursor"}
        and type(start) is int
        and type(end) is int
        and 0 <= start <= end
        and params.get("with_cursor") == "true"
        and ("cursor" not in params or parse_ledger_cursor_token(params["cursor"]) is not None)
    )


def _reserve() -> EgressReservation | None:
    """Prefer the executor's opted-in VPN, otherwise reserve private direct."""
    vpn = reserve_executor_vpn("kraken", "http", _HOST)
    if vpn is not None:
        return vpn
    pool = get_egress_pool()
    if pool is None or pool.size() == 0:
        return None
    return pool.reserve_private_direct(
        exchange="kraken", purpose="http", target_host=_HOST, connection_kind="rest"
    )


@contextmanager
def _route(endpoint: CutEndpoint) -> Iterator[str | None]:
    """Retain the executor identity and release the route even if a read times out."""
    active = current_egress_identity()
    identity = (
        nullcontext()
        if active is not None and active.traffic_class == "private"
        else egress_identity(
            exchange="kraken", traffic_class="private", owner="kraken_rest", operation=endpoint
        )
    )
    with identity:
        reservation = _reserve()
        try:
            yield reservation.proxy_url if reservation is not None else None
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.ProxyError) as exc:
            if reservation is not None and reservation.proxy_url:
                reason: QuarantineReason = (
                    "http-proxy-error"
                    if isinstance(exc, httpx.ProxyError)
                    else "http-connect-error"
                )
                reservation.quarantine(60.0, reason=reason)
            raise
        finally:
            if reservation is not None:
                reservation.release()


def _check_deadline(deadline: float) -> None:
    """Reject late dispatch and synchronous work that finished after the deadline."""
    if asyncio.get_running_loop().time() >= deadline:
        raise TimeoutError


async def _body(response: httpx.Response) -> bytearray:
    """Bound the identity-encoded body and leave stream cleanup outside the timer.

    HTTPX closes a live response at the end of aiter_bytes. Read its stream
    directly so the stream context closes it after we have timed the body.
    """
    if response.status_code == 429:
        raise ccxt.RateLimitExceeded("EAPI:Rate limit exceeded")
    response.raise_for_status()
    if response.headers.get("content-encoding", "identity") != "identity":
        raise ValueError("Unexpected encoding in Kraken cash comparison")
    body = bytearray()
    chunks = (
        response.stream
        if isinstance(response.stream, httpx.AsyncByteStream) and not response.is_stream_consumed
        else response.aiter_bytes()
    )
    async for chunk in chunks:
        if len(body) + len(chunk) > _MAX_BODY_BYTES:
            raise ValueError("Oversized Kraken cash comparison reply")
        body.extend(chunk)
    return body


async def _post(
    client: ccxt.kraken,
    endpoint: CutEndpoint,
    params: dict[str, object],
    deadline: float,
    before_send: Callable[[], None] | None,
) -> bytearray:
    """Send exactly one read to the production API without redirects or ambient proxies."""
    async with AsyncExitStack() as contexts:
        proxy = contexts.enter_context(_route(endpoint))
        http = await contexts.enter_async_context(
            httpx.AsyncClient(proxy=proxy, trust_env=False, follow_redirects=False)
        )
        _check_deadline(deadline)
        if before_send is None:
            client.lastRestRequestTimestamp = client.milliseconds()
        request = client.sign(endpoint, ["private"], "POST", params)
        url = f"https://{_HOST}/0/private/{endpoint}"
        if request["url"] != url:
            raise ValueError("Unexpected Kraken cash comparison destination")
        headers = {**request["headers"], "Accept-Encoding": "identity"}
        loop = asyncio.get_running_loop()
        received = False
        _check_deadline(deadline)
        if before_send is not None:
            before_send()
            client.lastRestRequestTimestamp = client.milliseconds()
        started = loop.time()
        try:
            response = await contexts.enter_async_context(
                http.stream("POST", url, headers=headers, content=request["body"])
            )
            body = await _body(response)
            received = True
            return body
        finally:
            if endpoint == "Ledgers":
                logger.info(
                    "Kraken Ledgers HTTP duration_ms={duration_ms:.3f} body_received={body_received}",
                    duration_ms=(loop.time() - started) * 1000,
                    body_received=received,
                )


def _decode(body: bytearray) -> object:
    """Count rate refusals before releasing the nonce lock and leave parsing to the caller."""
    payload: object = json.loads(body)
    if not isinstance(payload, dict) or not isinstance(payload.get("error"), list):
        raise ValueError("Malformed Kraken cash comparison reply")
    if "EAPI:Rate limit exceeded" in payload["error"]:
        raise ccxt.RateLimitExceeded("EAPI:Rate limit exceeded")
    return payload


async def read_cut_payload(
    client: ccxt.kraken,
    endpoint: CutEndpoint,
    params: dict[str, object],
    *,
    started_at: float,
    before_send: Callable[[], None] | None = None,
) -> object:
    """Run a bounded read inside the ledger client's private invocation.

    Args:
        client: The same signer used by the order's account reads.
        endpoint: An account query or a native ledger page.
        params: Fixed ledger bounds with cursor paging, empty for all other reads.
        started_at: Event loop time when the client acquired the private lock.
        before_send: Optional admission check immediately before opening the HTTP stream.

    Returns:
        The original reply for the standard Kraken ledger parsers.

    Raises:
        ValueError: If the operation is not a cut read or the reply is invalid.
        ccxt.RequestTimeout: When the exchange does not answer in time.
        ccxt.NetworkError: When the exchange is unreachable.
    """
    query = params.copy()
    if not _valid_read(endpoint, query):
        raise ValueError("Unexpected Kraken cash comparison request")
    deadline = started_at + _CUT_READ_SECONDS
    try:
        async with asyncio.timeout_at(deadline):
            body = await _post(client, endpoint, query, deadline, before_send)
            payload = _decode(body)
            _check_deadline(deadline)
            return payload
    except (TimeoutError, httpx.TimeoutException) as exc:
        raise ccxt.RequestTimeout("Kraken cash comparison timed out") from exc
    except httpx.HTTPError as exc:
        raise ccxt.NetworkError("Kraken cash comparison failed") from exc
