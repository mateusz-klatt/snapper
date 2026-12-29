"""One cancellable read for a Kraken Spot cash comparison.

A socket timeout on a blocking worker bounds neither a whole reply nor the
worker's lifetime after cancellation. A cut has no reason to delay an order
that long. Sign with the ledger client under its usual nonce lock, but keep
the network operation inside the task that owns that lock. Never retry a cut
on a second route. A later observation can start the whole comparison again.
"""

import asyncio
import json
from collections.abc import Iterator
from contextlib import contextmanager
from contextlib import nullcontext
from typing import Final
from typing import Literal

import ccxt
import httpx

from snapper.infrastructure.network.egress_context import current_egress_identity
from snapper.infrastructure.network.egress_context import egress_identity
from snapper.infrastructure.network.egress_pool import get_egress_pool
from snapper.infrastructure.network.egress_pool import reserve_executor_vpn
from snapper.infrastructure.network.egress_reservation import EgressReservation
from snapper.infrastructure.network.egress_reservation import QuarantineReason

type CutEndpoint = Literal[
    "GetApiKeyInfo", "BalanceEx", "TradeBalance", "OpenPositions", "OpenOrders"
]

_CUT_READ_SECONDS: Final = 1.75
"""Leave a quarter second of the two-second allowance for dispatch and cleanup."""
_HOST: Final = "api.kraken.com"
_MAX_BODY_BYTES: Final = 512 * 1024
"""Larger account replies are inconclusive. Keep local parsing off the order path."""
_READS: Final = frozenset(
    {"GetApiKeyInfo", "BalanceEx", "TradeBalance", "OpenPositions", "OpenOrders"}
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
    """Bound the amount of data held and parsed while a trading call may be waiting."""
    if response.status_code == 429:
        raise ccxt.RateLimitExceeded("EAPI:Rate limit exceeded")
    response.raise_for_status()
    if response.headers.get("content-encoding", "identity") != "identity":
        raise ValueError("Unexpected encoding in Kraken cash comparison")
    body = bytearray()
    async for chunk in response.aiter_bytes():
        if len(body) + len(chunk) > _MAX_BODY_BYTES:
            raise ValueError("Oversized Kraken cash comparison reply")
        body.extend(chunk)
    return body


async def _post(
    client: ccxt.kraken, endpoint: CutEndpoint, proxy: str | None, deadline: float
) -> bytearray:
    """Send exactly one read to the production API without redirects or ambient proxies."""
    async with httpx.AsyncClient(proxy=proxy, trust_env=False, follow_redirects=False) as http:
        _check_deadline(deadline)
        client.lastRestRequestTimestamp = client.milliseconds()
        request = client.sign(endpoint, ["private"], "POST", {})
        url = f"https://{_HOST}/0/private/{endpoint}"
        if request["url"] != url:
            raise ValueError("Unexpected Kraken cash comparison destination")
        headers = {**request["headers"], "Accept-Encoding": "identity"}
        _check_deadline(deadline)
        async with http.stream("POST", url, headers=headers, content=request["body"]) as response:
            return await _body(response)


def _decode(body: bytearray) -> object:
    """Count rate refusals before releasing the nonce lock and leave parsing to the caller."""
    payload: object = json.loads(body)
    if not isinstance(payload, dict) or not isinstance(payload.get("error"), list):
        raise ValueError("Malformed Kraken cash comparison reply")
    if "EAPI:Rate limit exceeded" in payload["error"]:
        raise ccxt.RateLimitExceeded("EAPI:Rate limit exceeded")
    return payload


async def read_cut_payload(
    client: ccxt.kraken, endpoint: CutEndpoint, params: dict[str, object], *, started_at: float
) -> object:
    """Run a bounded read inside the ledger client's private invocation.

    Args:
        client: The same signer used by the order's account reads.
        endpoint: One of the five permitted account queries.
        params: Always empty. A cash comparison requests the entire account.
        started_at: Event loop time when the client acquired the private lock.

    Returns:
        The original reply for the standard Kraken ledger parsers.

    Raises:
        ValueError: If the operation is not a cut read or the reply is invalid.
        ccxt.RequestTimeout: When the exchange does not answer in time.
        ccxt.NetworkError: When the exchange is unreachable.
    """
    if endpoint not in _READS or params:
        raise ValueError("Unexpected Kraken cash comparison request")
    deadline = started_at + _CUT_READ_SECONDS
    try:
        async with asyncio.timeout_at(deadline):
            with _route(endpoint) as proxy:
                body = await _post(client, endpoint, proxy, deadline)
            payload = _decode(body)
            _check_deadline(deadline)
            return payload
    except (TimeoutError, httpx.TimeoutException) as exc:
        raise ccxt.RequestTimeout("Kraken cash comparison timed out") from exc
    except httpx.HTTPError as exc:
        raise ccxt.NetworkError("Kraken cash comparison failed") from exc
