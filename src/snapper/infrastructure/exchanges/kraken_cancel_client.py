"""Socket limits and outcome classification for Kraken Spot cancellations."""

import ast
import inspect
import json
from collections.abc import Callable
from collections.abc import Iterator
from contextlib import contextmanager
from traceback import walk_tb
from typing import Final
from typing import Literal

import ccxt
import requests
from ccxt.base.exchange import Exchange as CcxtExchange
from kraken.base_api import SpotClient
from kraken.exceptions import EXCEPTION_ASSIGNMENT

from snapper.infrastructure.exchanges.errors import AmbiguousOrderCancelError
from snapper.infrastructure.exchanges.errors import RestPoolDispatchError
from snapper.infrastructure.exchanges.kraken_rest_egress import is_provable_presend_connect_error

KRAKEN_CANCEL_TIMEOUT_S: Final[int] = 5
"""Per-socket-operation timeout in seconds for Kraken Spot cancel and post-cancel read-back."""

KRAKEN_CANCEL_TIMEOUT_MS: Final[int] = KRAKEN_CANCEL_TIMEOUT_S * 1000
"""CCXT millisecond timeout matching :data:`KRAKEN_CANCEL_TIMEOUT_S`."""

KRAKEN_CANCEL_READ_BACK_S: Final[float] = 8.0
"""Longest time in seconds for reading an order back after its cancel.

It leaves room for a slow answer and for the usual wait for Kraken's call counter, which
loses one point in three seconds at the lowest account level. The wait is longer after an
order has read the account, after Kraken has refused a read because of too many calls, and
behind other private requests. The read can then end without having been sent.
"""

_REFUSALS: Final = frozenset(
    {
        "EAPI:Bad request",
        "EAPI:Invalid key",
        "EAPI:Invalid nonce",
        "EAPI:Invalid signature",
        "EAPI:Rate limit exceeded",
        "EAuth:Failed",
        "EGeneral:Invalid arguments",
        "EGeneral:Invalid arguments:price",
        "EGeneral:Invalid arguments:volume",
        "EGeneral:Invalid arguments:viqc",
        "EGeneral:Permission denied",
        "EGeneral:Temporary lockout",
        "EGeneral:Too many requests",
        "EGeneral:Unknown method",
        "EOrder:Insufficient funds",
        "EOrder:Invalid order",
        "EOrder:Invalid price:Invalid price argument",
        "EOrder:Order minimum not met",
        "EOrder:Rate limit exceeded",
        "EOrder:Unknown order",
        "EQuery:Invalid asset pair",
        "EQuery:Unknown asset",
        "ESession:Invalid session",
        "ETrade:User Locked",
    }
)
_UNKNOWN: Final = "Kraken CancelOrder outcome unknown"
_MAX_ERROR_BODY: Final = 4096


def _refusal_codes(payload: object) -> tuple[str, ...]:
    """Prove the reply contains only known refusals and no execution result."""
    if not isinstance(payload, dict) or set(payload) != {"error"}:
        return ()
    errors = payload["error"]
    if not isinstance(errors, list) or not errors:
        return ()
    if not all(isinstance(code, str) and code in _REFUSALS for code in errors):
        return ()
    return tuple(errors)


def _ccxt_refused(error: ccxt.BaseError) -> bool:
    """Read the exact error envelope CCXT attached, without trusting the exception class."""
    message = str(error)
    if not message.startswith("kraken ") or len(message) > _MAX_ERROR_BODY:
        return False
    body = message.removeprefix("kraken ").removeprefix("cancelOrder() error ")
    try:
        return bool(_refusal_codes(json.loads(body)))
    except (ValueError, RecursionError):
        return False


def _native_refused(error: Exception) -> bool:
    """Verify the typed SDK refusal against the complete envelope in its Details field."""
    if type(error) not in EXCEPTION_ASSIGNMENT.values():
        return False
    _, _, details = str(error).partition("\nDetails: ")
    if len(details) > _MAX_ERROR_BODY:
        return False
    try:
        codes = _refusal_codes(ast.literal_eval(details))
    except (ValueError, SyntaxError, RecursionError):
        return False
    return any(EXCEPTION_ASSIGNMENT.get(code) is type(error) for code in codes)


def _cancel_connect_failed(error: Exception) -> bool:
    """Do not treat a connect failure on a redirected request as proof about the first send."""
    current: BaseException | None = error
    seen: set[int] = set()
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if any(
            frame.f_code is requests.Session.resolve_redirects.__code__
            for frame, _ in walk_tb(current.__traceback__)
        ):
            return False
        current = current.__cause__ or current.__context__
    return is_provable_presend_connect_error(error)


def _ccxt_cancel_acknowledged(result: object) -> bool:
    """Check that the unified CCXT order retained an actual cancel response."""
    if not isinstance(result, dict) or not isinstance(info := result.get("info"), dict):
        return False
    if info.get("error", []) != [] or not isinstance(reply := info.get("result"), dict):
        return False
    count = reply.get("count")
    return type(count) is int or (isinstance(count, str) and count.isdecimal())


def _run_ccxt_cancel[ResultT](client: CcxtExchange, call: Callable[[], ResultT]) -> ResultT:
    """Keep transient SDK state from an earlier request out of the cancel outcome."""
    client.last_http_response = None
    try:
        result = run_bounded_ccxt_call(client, call)
    except ccxt.BaseError:
        raise
    except Exception as exc:
        if _cancel_connect_failed(exc):
            raise
        raise AmbiguousOrderCancelError(_UNKNOWN) from exc
    if not _ccxt_cancel_acknowledged(result):
        raise AmbiguousOrderCancelError(_UNKNOWN)
    return result


@contextmanager
def scoped_ccxt_cancel_limits(client: object) -> Iterator[None]:
    """Temporarily apply :data:`KRAKEN_CANCEL_TIMEOUT_MS` to a real CCXT client, without pauses.

    CCXT sleeps up to three seconds between two private reads, and it would do so while
    the request holds the connection. Kraken's call counter already limits these reads.

    Callers execute inside ``route_kraken_rest_sync_call`` while holding the
    client's ``_rest_egress_proxy_lock``, keeping concurrent public reads on the
    same CCXT instance isolated from the temporary override.

    Args:
        client: CCXT exchange client or test double.

    Yields:
        None.
    """
    if not isinstance(client, CcxtExchange):
        yield
        return
    timeout, pauses = client.timeout, client.enableRateLimit
    client.timeout, client.enableRateLimit = KRAKEN_CANCEL_TIMEOUT_MS, False
    try:
        yield
    finally:
        client.timeout, client.enableRateLimit = timeout, pauses


def run_bounded_ccxt_call[ResultT](client: object, call: Callable[[], ResultT]) -> ResultT:
    """Execute ``call`` with the limits of :func:`scoped_ccxt_cancel_limits` on ``client``.

    Args:
        client: CCXT exchange client or test double.
        call: Synchronous CCXT method invocation.

    Returns:
        Result returned by ``call``.
    """
    with scoped_ccxt_cancel_limits(client):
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
    if method_name == "cancel_order" and isinstance(client, CcxtExchange):
        return lambda order_id, ccxt_symbol: _run_ccxt_cancel(
            client, lambda: method(order_id, ccxt_symbol)
        )
    return lambda order_id, ccxt_symbol: run_bounded_ccxt_call(
        client, lambda: method(order_id, ccxt_symbol)
    )


@contextmanager
def scoped_spot_sdk_cancel_timeout(client: SpotClient) -> Iterator[None]:
    """Temporarily apply :data:`KRAKEN_CANCEL_TIMEOUT_S` to a native SDK client.

    Args:
        client: Native Spot client, used under the same lock as in
            :func:`scoped_ccxt_cancel_limits`.

    Yields:
        None.
    """
    previous = client.TIMEOUT
    client.TIMEOUT = KRAKEN_CANCEL_TIMEOUT_S
    try:
        yield
    finally:
        client.TIMEOUT = previous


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
    with scoped_spot_sdk_cancel_timeout(client):
        return _run_native_cancel(call)


def bounded_spot_sdk_read_back[ResultT](
    client: object, method: Callable[[str], ResultT]
) -> Callable[[str], ResultT]:
    """Wrap a native Spot SDK order read with the socket limit of a cancel.

    Args:
        client: Native ``kraken.spot.User`` client or test double.
        method: Its method that reads one order.

    Returns:
        Callable accepting the order id.
    """
    if not isinstance(client, SpotClient):
        return method

    def read(order_id: str) -> ResultT:
        """Read one order with the short limit."""
        with scoped_spot_sdk_cancel_timeout(client):
            return method(order_id)

    return read


def _run_native_cancel[ResultT](call: Callable[[], ResultT]) -> ResultT:
    """Interpret results and exceptions from the SDK's actual CancelOrder call."""
    try:
        result = call()
    except Exception as exc:
        if _native_refused(exc) or _cancel_connect_failed(exc):
            raise
        raise AmbiguousOrderCancelError(_UNKNOWN) from exc
    codes = _refusal_codes(result)
    if codes:
        raise RuntimeError(f"Kraken refused CancelOrder: {', '.join(codes)}")
    if (
        not isinstance(result, dict)
        or result.get("error", []) != []
        or type(result.get("count")) is not int
    ):
        raise AmbiguousOrderCancelError(_UNKNOWN)
    return result


def _cancel_may_have_reached_kraken(error: Exception) -> bool:
    """Distinguish a missing mutation reply from a refusal or proven setup failure."""
    if _cancel_connect_failed(error):
        return False
    if isinstance(error, ccxt.BaseError):
        return not _ccxt_refused(error)
    return isinstance(
        error,
        TimeoutError | requests.exceptions.RequestException | RestPoolDispatchError,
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
            raise AmbiguousOrderCancelError(_UNKNOWN) from exc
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
