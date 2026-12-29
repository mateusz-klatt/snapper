"""Short socket-timeout helpers for idempotent Kraken Spot order cancellations."""

import inspect
from collections.abc import Callable
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Final
from typing import Literal

import ccxt
import httpx
import requests
from ccxt.base.exchange import Exchange as CcxtExchange
from kraken.base_api import SpotClient

from snapper.infrastructure.exchanges.errors import RestPoolDispatchError

KRAKEN_CANCEL_TIMEOUT_S: Final[int] = 5
"""Per-socket-operation timeout in seconds for Kraken Spot cancel and post-cancel read-back."""

KRAKEN_CANCEL_TIMEOUT_MS: Final[int] = KRAKEN_CANCEL_TIMEOUT_S * 1000
"""CCXT millisecond timeout matching :data:`KRAKEN_CANCEL_TIMEOUT_S`."""


@contextmanager
def scoped_ccxt_cancel_timeout(client: object) -> Iterator[None]:
    """Temporarily apply :data:`KRAKEN_CANCEL_TIMEOUT_MS` to a real CCXT client.

    Callers execute inside ``route_kraken_rest_sync_call`` while holding the
    client's ``_rest_egress_proxy_lock``, keeping concurrent public reads on the
    same CCXT instance isolated from the temporary timeout override.

    Args:
        client: CCXT exchange client or test double.

    Yields:
        None.
    """
    if not isinstance(client, CcxtExchange):
        yield
        return
    previous = client.timeout
    client.timeout = KRAKEN_CANCEL_TIMEOUT_MS
    try:
        yield
    finally:
        client.timeout = previous


def run_bounded_ccxt_call[ResultT](client: object, call: Callable[[], ResultT]) -> ResultT:
    """Execute ``call`` with :data:`KRAKEN_CANCEL_TIMEOUT_MS` scoped on ``client``.

    Args:
        client: CCXT exchange client or test double.
        call: Synchronous CCXT method invocation.

    Returns:
        Result returned by ``call``.
    """
    with scoped_ccxt_cancel_timeout(client):
        return call()


def bounded_ccxt_cancel_method(
    client: object,
    method_name: Literal["cancel_order", "fetch_order"],
) -> Callable[[str, str | None], object]:
    """Wrap a synchronous CCXT cancel or post-cancel read-back method with a 5 s timeout.

    Coroutine test doubles are returned unchanged so async unit-test mocks
    continue through the coroutine branch of ``KrakenExchangeClient._invoke_func``.

    Args:
        client: CCXT exchange client or test double.
        method_name: ``"cancel_order"`` or ``"fetch_order"``.

    Returns:
        Callable accepting ``(order_id, ccxt_symbol)``.
    """
    method: Callable[[str, str | None], object] = getattr(client, method_name)
    if inspect.iscoroutinefunction(method):
        return method
    return lambda order_id, ccxt_symbol: run_bounded_ccxt_call(
        client, lambda: method(order_id, ccxt_symbol)
    )


def run_bounded_spot_sdk_cancel[ResultT](client: object, call: Callable[[], ResultT]) -> ResultT:
    """Execute a native Spot SDK cancel call with :data:`KRAKEN_CANCEL_TIMEOUT_S` scoped.

    Args:
        client: Native ``kraken.spot.Trade`` client or test double.
        call: Synchronous SDK cancel invocation.

    Returns:
        Result returned by ``call``.
    """
    if not isinstance(client, SpotClient):
        return call()
    previous = client.TIMEOUT
    client.TIMEOUT = KRAKEN_CANCEL_TIMEOUT_S
    try:
        return call()
    finally:
        client.TIMEOUT = previous


def is_unanswered_cancel_error(error: BaseException) -> bool:
    """Return whether a cancel failed without a venue refusal.

    When a cancel attempt times out or loses transport connectivity, the venue
    did not refuse the order as unknown or ended. Skipping the synchronous
    post-failure order read-back avoids stalling queued exit submissions behind
    a second hanging venue request while leaving the durable cancel command in
    flight for reconciliation.

    Args:
        error: Exception raised by ``cancel_order``.

    Returns:
        True for timeouts and transport failures, False for venue refusals.
    """
    return isinstance(
        error,
        TimeoutError
        | ccxt.NetworkError
        | ccxt.ExchangeNotAvailable
        | httpx.TimeoutException
        | httpx.TransportError
        | requests.exceptions.RequestException
        | RestPoolDispatchError,
    )
