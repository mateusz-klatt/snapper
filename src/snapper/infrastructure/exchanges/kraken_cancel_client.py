"""Socket limits and outcome classification for Kraken Spot cancellations."""

import inspect
from collections.abc import Callable
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Final
from typing import Literal

import ccxt
import requests
from ccxt.base.exchange import Exchange as CcxtExchange
from kraken.base_api import SpotClient

from snapper.infrastructure.exchanges.errors import AmbiguousOrderCancelError
from snapper.infrastructure.exchanges.errors import RestPoolDispatchError
from snapper.infrastructure.exchanges.kraken_rest_egress import is_provable_presend_connect_error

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


def _cancel_may_have_reached_kraken(error: Exception) -> bool:
    """Distinguish a missing mutation reply from a refusal or proven setup failure."""
    if isinstance(error, ccxt.RateLimitExceeded) or is_provable_presend_connect_error(error):
        return False
    return isinstance(
        error,
        TimeoutError
        | ccxt.NetworkError
        | requests.exceptions.Timeout
        | requests.exceptions.ConnectionError
        | requests.exceptions.ChunkedEncodingError
        | requests.exceptions.ContentDecodingError
        | RestPoolDispatchError,
    )


@contextmanager
def interpret_spot_cancel_send() -> Iterator[None]:
    """Keep a possibly sent cancel unresolved if the REST call failed without a reply.

    A pool dispatch error can follow enqueueing, so the worker may still send it.
    The outcome does not permit a retry of the mutation.

    Yields:
        None.
    """
    try:
        yield
    except Exception as exc:
        if _cancel_may_have_reached_kraken(exc):
            raise AmbiguousOrderCancelError("Kraken CancelOrder outcome unknown") from exc
        raise


@contextmanager
def verify_spot_cancel_reply() -> Iterator[None]:
    """Keep a cancel unresolved when its reply is followed by a failed order lookup.

    Yields:
        None.
    """
    try:
        yield
    except Exception as exc:
        raise AmbiguousOrderCancelError(
            "Kraken answered CancelOrder but its order could not be verified"
        ) from exc
