"""Strict egress routing helpers for Kraken REST calls."""

import contextlib
import errno
import socket
import sys
from collections.abc import Callable
from collections.abc import Iterable
from collections.abc import Iterator
from collections.abc import Mapping
from collections.abc import MutableMapping
from contextlib import AbstractContextManager
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Literal
from typing import cast
from urllib.parse import urlsplit

import requests
import urllib3.exceptions
from kraken.base_api import FuturesClient
from kraken.base_api import SpotClient
from urllib3.connectionpool import HTTPSConnectionPool

from snapper.infrastructure.exchanges.errors import PrivateReadError
from snapper.infrastructure.network.egress_context import TrafficClass
from snapper.infrastructure.network.egress_context import current_egress_identity
from snapper.infrastructure.network.egress_context import egress_identity
from snapper.infrastructure.network.egress_context import executor_prefers_vpn
from snapper.infrastructure.network.egress_pool import get_egress_pool
from snapper.infrastructure.network.egress_pool import normalize_egress_target_host
from snapper.infrastructure.network.egress_pool import public_egress_pool
from snapper.infrastructure.network.egress_pool import reserve_executor_vpn
from snapper.infrastructure.network.egress_pool import warn_executor_vpn_fallback
from snapper.infrastructure.network.egress_reservation import EgressReservation

KrakenRestOperationKind = Literal[
    "public_read", "private_idempotent_read", "private_direct_read", "private_mutation"
]
KrakenRestIdempotency = Literal["idempotent_read", "mutation"]

_KRAKEN_REST_CONNECT_ERROR_QUARANTINE_S = 60.0
_PRESEND_ERRNOS = frozenset(
    {
        errno.EADDRNOTAVAIL,
        errno.ECONNREFUSED,
        errno.EHOSTUNREACH,
        errno.ENETUNREACH,
        errno.ETIMEDOUT,
    }
)
_MISSING = object()
_REST_URL_ATTRS = ("url", "URL", "base_url", "baseUrl", "api_url", "apiUrl")
_REST_URL_MAPPING_KEYS = ("api", "public", "private", "rest", "spot", "futures")


@dataclass(frozen=True)
class KrakenRestOperationClassification:
    """Routing classification for one Kraken REST operation.

    Attributes:
        operation: Stable operation name used by call sites.
        traffic_class: Public market-data or private authenticated traffic.
        idempotency: Whether the call is an idempotent read or a mutation.
        private_fallback_allowed: Whether this private read may use pool fallback.
    """

    operation: str
    traffic_class: TrafficClass
    idempotency: KrakenRestIdempotency
    private_fallback_allowed: bool


@dataclass(frozen=True)
class RestProxyTarget:
    """Mutable proxy surface for a blocking REST SDK client.

    Attributes:
        client: External SDK client that owns the HTTP session.
        session_attr: Attribute containing the ``requests.Session``.
        proxy_attr: Optional SDK-level proxy attribute to keep in sync.
        proxy_attr_shape: ``"mapping"`` for CCXT, ``"url"`` for Kraken SDK.
    """

    client: object
    session_attr: str
    proxy_attr: str | None
    proxy_attr_shape: Literal["mapping", "url"]


@dataclass(frozen=True)
class _ClientProxyState:
    """Snapshot of an SDK client's proxy attribute."""

    value: object
    existed: bool


@dataclass(frozen=True)
class _SessionProxyState:
    """Snapshot of a ``requests.Session`` proxy state."""

    session: requests.Session
    proxies: MutableMapping[str, str]
    previous_proxies: dict[str, str]
    previous_trust_env: bool | None


_CLASSIFICATION_BY_KIND: dict[KrakenRestOperationKind, KrakenRestOperationClassification] = {
    "public_read": KrakenRestOperationClassification(
        operation="public_read",
        traffic_class="public",
        idempotency="idempotent_read",
        private_fallback_allowed=False,
    ),
    "private_idempotent_read": KrakenRestOperationClassification(
        operation="private_idempotent_read",
        traffic_class="private",
        idempotency="idempotent_read",
        private_fallback_allowed=True,
    ),
    "private_direct_read": KrakenRestOperationClassification(
        operation="private_direct_read",
        traffic_class="private",
        idempotency="idempotent_read",
        private_fallback_allowed=False,
    ),
    "private_mutation": KrakenRestOperationClassification(
        operation="private_mutation",
        traffic_class="private",
        idempotency="mutation",
        private_fallback_allowed=False,
    ),
}


def classify_kraken_rest_operation(
    kind: KrakenRestOperationKind,
    *,
    operation: str,
) -> KrakenRestOperationClassification:
    """Return the routing classification for a Kraken REST call site.

    Args:
        kind: Coarse operation kind assigned by the call site.
        operation: Stable call-site operation name to stamp into the
            returned classification.

    Returns:
        Classification with traffic class, idempotency, and fallback policy.
    """
    base = _CLASSIFICATION_BY_KIND[kind]
    return KrakenRestOperationClassification(
        operation=operation,
        traffic_class=base.traffic_class,
        idempotency=base.idempotency,
        private_fallback_allowed=base.private_fallback_allowed,
    )


def ccxt_proxy_target(client: object) -> RestProxyTarget:
    """Build a proxy target for a CCXT REST client.

    Args:
        client: CCXT exchange instance.

    Returns:
        Proxy target using ``client.session`` and ``client.proxies``.
    """
    return RestProxyTarget(
        client=client,
        session_attr="session",
        proxy_attr="proxies",
        proxy_attr_shape="mapping",
    )


def spot_sdk_proxy_target(client: object) -> RestProxyTarget:
    """Build a proxy target for a python-kraken-sdk Spot REST client.

    Args:
        client: Spot SDK ``Trade`` or ``User`` client.

    Returns:
        Proxy target for the Spot client's private proxy/session fields.
    """
    return RestProxyTarget(
        client=client,
        session_attr="_SpotClient__session",
        proxy_attr="_SpotClient__proxy",
        proxy_attr_shape="url",
    )


def futures_sdk_proxy_target(client: object) -> RestProxyTarget:
    """Build a proxy target for a python-kraken-sdk Futures REST client.

    Args:
        client: Futures SDK ``Market``, ``Trade``, or ``User`` client.

    Returns:
        Proxy target for the Futures client's private proxy/session fields.
    """
    return RestProxyTarget(
        client=client,
        session_attr="_FuturesClient__session",
        proxy_attr="_FuturesClient__proxy",
        proxy_attr_shape="url",
    )


def route_kraken_rest_sync_call[ResultT](
    *,
    exchange: str,
    operation: str,
    kind: KrakenRestOperationKind,
    target: RestProxyTarget,
    proxy_lock: AbstractContextManager[object],
    sync_call: Callable[[], ResultT],
) -> ResultT:
    """Route one blocking Kraken REST call according to its safety policy.

    Args:
        exchange: Venue tag used by the egress pool.
        operation: Stable operation name for egress identity and tests.
        kind: Call-site classification.
        target: External REST client whose proxy state should be scoped.
        proxy_lock: Per-client lock guarding mutable SDK/session proxy state.
        sync_call: Blocking SDK call to execute.

    Returns:
        The SDK call result.

    Raises:
        Exception: Any SDK exception not eligible for private read fallback,
            or the fallback attempt's exception.
    """
    active_identity = current_egress_identity()
    if active_identity is not None and active_identity.traffic_class == "private":
        return _route_under_active_private_identity(
            exchange=exchange,
            target=target,
            proxy_lock=proxy_lock,
            sync_call=sync_call,
            kind=kind,
        )
    classification = classify_kraken_rest_operation(kind, operation=operation)
    with egress_identity(
        exchange=exchange,
        traffic_class=classification.traffic_class,
        owner="kraken_rest",
        operation=operation,
    ):
        if kind == "public_read":
            return _run_public_read(
                exchange=exchange,
                target=target,
                proxy_lock=proxy_lock,
                sync_call=sync_call,
            )
        if kind == "private_idempotent_read":
            return _run_private_idempotent_read(
                exchange=exchange,
                target=target,
                proxy_lock=proxy_lock,
                sync_call=sync_call,
            )
        return _run_private_direct(
            exchange=exchange,
            target=target,
            proxy_lock=proxy_lock,
            sync_call=sync_call,
        )


def _route_under_active_private_identity[ResultT](
    *,
    exchange: str,
    target: RestProxyTarget,
    proxy_lock: AbstractContextManager[object],
    sync_call: Callable[[], ResultT],
    kind: KrakenRestOperationKind,
) -> ResultT:
    """Route a REST call while preserving an outer private identity.

    Args:
        exchange: Venue tag used by the egress pool.
        target: External REST client whose proxy state should be scoped.
        proxy_lock: Per-client lock guarding mutable SDK/session proxy state.
        sync_call: Blocking SDK call to execute.
        kind: Call-site classification.

    Returns:
        Result returned by the SDK call.
    """
    if executor_prefers_vpn():
        return _run_executor_vpn_rest(exchange, target, proxy_lock, sync_call)
    if kind == "public_read":
        return _run_private_direct_without_reservation(
            target=target,
            proxy_lock=proxy_lock,
            sync_call=sync_call,
        )
    if kind == "private_idempotent_read":
        return _run_private_idempotent_read(
            exchange=exchange,
            target=target,
            proxy_lock=proxy_lock,
            sync_call=sync_call,
        )
    return _run_private_direct(
        exchange=exchange,
        target=target,
        proxy_lock=proxy_lock,
        sync_call=sync_call,
    )


def _run_executor_vpn_rest[ResultT](
    exchange: str,
    target: RestProxyTarget,
    proxy_lock: AbstractContextManager[object],
    sync_call: Callable[[], ResultT],
) -> ResultT:
    """Fall back once to direct on VPN exhaustion or a proven setup failure."""
    vpn = reserve_executor_vpn(exchange, "http", _target_host_from_rest_target(target))
    if vpn is not None:
        try:
            return _run_vpn_rest(
                vpn, target, proxy_lock, sync_call, presend=_is_executor_vpn_presend_error
            )
        except Exception as exc:
            if not _is_executor_vpn_presend_error(exc):
                raise
            warn_executor_vpn_fallback(exchange, "pre-send-vpn-failure")
    return _run_private_direct_without_reservation(
        target=target, proxy_lock=proxy_lock, sync_call=sync_call
    )


def _is_executor_vpn_presend_error(error: BaseException) -> bool:
    """Require connection setup evidence and reject failures reached via redirects.

    A guarded private read keeps the evidence, but not the chain of causes.
    """
    if isinstance(error, PrivateReadError) and error.failure.vpn_setup_failed:
        return True
    current: BaseException | None = error
    seen: set[int] = set()
    setup_failed = False
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(
            current, requests.exceptions.ReadTimeout | urllib3.exceptions.ReadTimeoutError
        ):
            return False
        if isinstance(
            current, requests.exceptions.ConnectTimeout | urllib3.exceptions.ConnectTimeoutError
        ):
            setup_failed = True
        trace = current.__traceback__
        while trace is not None:
            code = trace.tb_frame.f_code
            if code is requests.Session.resolve_redirects.__code__:
                return False
            if code in (
                HTTPSConnectionPool._validate_conn.__code__,
                HTTPSConnectionPool._prepare_proxy.__code__,
            ):
                setup_failed = True
            trace = trace.tb_next
        current = current.__cause__ or current.__context__
    return setup_failed


def is_provable_presend_connect_error(error: BaseException) -> bool:
    """Return whether an exception proves failure before request bytes were sent.

    Args:
        error: Exception raised by CCXT, requests, urllib3, or the OS layer.

    Returns:
        True only for connect-timeout, DNS, connection-refused, and related
        setup failures found in the exception cause chain, or kept by a guarded
        private read that drops the chain. Generic connection errors, read
        timeouts, and SDK network wrappers without a specific pre-send cause
        return False.
    """
    if isinstance(error, PrivateReadError) and error.failure.never_sent:
        return True
    seen: set[int] = set()
    current: BaseException | None = error
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(
            current,
            requests.exceptions.ConnectTimeout
            | urllib3.exceptions.ConnectTimeoutError
            | urllib3.exceptions.NewConnectionError
            | socket.gaierror
            | ConnectionRefusedError,
        ):
            return True
        if isinstance(current, OSError) and current.errno in _PRESEND_ERRNOS:
            return True
        current = current.__cause__ or current.__context__
    return False


def _is_proxy_hop_error(error: BaseException) -> bool:
    """Return whether an exception chain indicates a proxy-hop failure.

    Args:
        error: Exception raised by CCXT, requests, urllib3, or the OS layer.

    Returns:
        True when ``requests.exceptions.ProxyError`` or
        ``urllib3.exceptions.ProxyError`` appears anywhere in the cause chain.
        Kept separate from ``is_provable_presend_connect_error`` because a proxy
        error does not prove request bytes never left the host for private-read
        fallback.
    """
    seen: set[int] = set()
    current: BaseException | None = error
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(
            current,
            requests.exceptions.ProxyError | urllib3.exceptions.ProxyError,
        ):
            return True
        current = current.__cause__ or current.__context__
    return False


def _run_public_read[ResultT](
    *,
    exchange: str,
    target: RestProxyTarget,
    proxy_lock: AbstractContextManager[object],
    sync_call: Callable[[], ResultT],
) -> ResultT:
    """Execute a public read, propagating a refusal before dispatch."""
    pool = public_egress_pool(get_egress_pool())
    target_host = _target_host_from_rest_target(target)
    reservation = pool.reserve(
        exchange=exchange,
        purpose="http",
        traffic_class="public",
        target_host=target_host,
        connection_kind="rest",
    )
    return _run_vpn_rest(reservation, target, proxy_lock, sync_call)


def _run_vpn_rest[ResultT](
    reservation: EgressReservation,
    target: RestProxyTarget,
    proxy_lock: AbstractContextManager[object],
    sync_call: Callable[[], ResultT],
    *,
    presend: Callable[[BaseException], bool] = is_provable_presend_connect_error,
) -> ResultT:
    """Dispatch once on the selected route and release it even when the SDK raises."""
    try:
        try:
            return _execute_with_proxy(
                target=target,
                proxy_lock=proxy_lock,
                proxy_url=reservation.proxy_url,
                sync_call=sync_call,
            )
        except Exception as exc:
            if presend(exc):
                reservation.quarantine(
                    _KRAKEN_REST_CONNECT_ERROR_QUARANTINE_S,
                    reason="http-connect-error",
                )
            elif _is_proxy_hop_error(exc):
                reservation.quarantine(
                    _KRAKEN_REST_CONNECT_ERROR_QUARANTINE_S,
                    reason="http-proxy-error",
                )
            raise
    finally:
        reservation.release()


def _run_private_idempotent_read[ResultT](
    *,
    exchange: str,
    target: RestProxyTarget,
    proxy_lock: AbstractContextManager[object],
    sync_call: Callable[[], ResultT],
) -> ResultT:
    """Execute a private read direct first, with one safe fallback attempt.

    The fallback runs after the first error has been handled. Otherwise that error would
    be in the chain of the second one, which would then look like a request that never
    left.
    """
    try:
        return _run_private_direct(
            exchange=exchange,
            target=target,
            proxy_lock=proxy_lock,
            sync_call=sync_call,
        )
    except Exception as exc:
        if not is_provable_presend_connect_error(exc):
            raise
        target_host = _target_host_from_rest_target(target)
        fallback = _reserve_private_fallback(exchange, target_host)
        if fallback is None:
            raise
    try:
        return _execute_with_proxy(
            target=target,
            proxy_lock=proxy_lock,
            proxy_url=fallback.proxy_url,
            sync_call=sync_call,
        )
    finally:
        fallback.release()


def _run_private_direct[ResultT](
    *,
    exchange: str,
    target: RestProxyTarget,
    proxy_lock: AbstractContextManager[object],
    sync_call: Callable[[], ResultT],
) -> ResultT:
    """Execute private traffic on the direct route only."""
    pool = get_egress_pool()
    reservation: EgressReservation | None = None
    target_host = _target_host_from_rest_target(target)
    if pool is not None and pool.size() > 0:
        reservation = pool.reserve_private_direct(
            exchange=exchange,
            purpose="http",
            target_host=target_host,
            connection_kind="rest",
        )
    try:
        return _execute_with_proxy(
            target=target,
            proxy_lock=proxy_lock,
            proxy_url=reservation.proxy_url if reservation is not None else None,
            sync_call=sync_call,
        )
    finally:
        if reservation is not None:
            reservation.release()


def _run_private_direct_without_reservation[ResultT](
    *,
    target: RestProxyTarget,
    proxy_lock: AbstractContextManager[object],
    sync_call: Callable[[], ResultT],
) -> ResultT:
    """Execute a private-scoped public read directly without pool reservation.

    Args:
        target: External REST client whose proxy state should be scoped.
        proxy_lock: Per-client lock guarding mutable SDK/session proxy state.
        sync_call: Blocking SDK call to execute.

    Returns:
        Result returned by the SDK call.
    """
    return _execute_with_proxy(
        target=target,
        proxy_lock=proxy_lock,
        proxy_url=None,
        sync_call=sync_call,
    )


def _reserve_private_fallback(exchange: str, target_host: str | None) -> EgressReservation | None:
    """Reserve the configured private fallback route when it is available."""
    pool = get_egress_pool()
    if pool is None or pool.size() == 0:
        return None
    return pool.reserve_private_fallback(
        exchange=exchange,
        target_host=target_host,
        connection_kind="rest",
    )


def _target_host_from_rest_target(target: RestProxyTarget) -> str | None:
    """Resolve the REST target host from an SDK or CCXT client.

    Args:
        target: REST proxy target carrying the external client.

    Returns:
        Lowercase hostname only, or ``None`` when the client exposes no
        parseable base URL.
    """
    for attr in _REST_URL_ATTRS:
        host = _target_host_from_url_candidate(getattr(target.client, attr, None))
        if host is not None:
            return host
    urls = getattr(target.client, "urls", None)
    return _target_host_from_url_candidate(urls)


def _target_host_from_url_candidate(candidate: object) -> str | None:
    """Resolve the first safe host from a URL string or nested mapping."""
    if isinstance(candidate, str):
        return _target_host_from_url_string(candidate)
    if isinstance(candidate, Mapping):
        return _target_host_from_url_mapping(candidate)
    return None


def _target_host_from_url_mapping(mapped: Mapping[object, object]) -> str | None:
    """Resolve the first safe host from a nested URL mapping."""
    priority_values = (mapped[key] for key in _REST_URL_MAPPING_KEYS if key in mapped)
    host = _first_target_host(priority_values)
    if host is not None:
        return host
    return _first_target_host(mapped.values())


def _first_target_host(candidates: Iterable[object]) -> str | None:
    """Resolve the first safe host from candidate URL values."""
    for candidate in candidates:
        host = _target_host_from_url_candidate(candidate)
        if host is not None:
            return host
    return None


def _target_host_from_url_string(value: str) -> str | None:
    """Parse a URL string to a sanitized hostname only."""
    parsed = urlsplit(value)
    hostname = parsed.hostname
    if hostname is None and "://" not in value:
        hostname = urlsplit(f"https://{value}").hostname
    return normalize_egress_target_host(hostname)


def _execute_with_proxy[ResultT](
    *,
    target: RestProxyTarget,
    proxy_lock: AbstractContextManager[object],
    proxy_url: str | None,
    sync_call: Callable[[], ResultT],
) -> ResultT:
    """Execute ``sync_call`` with the target client's proxy state scoped."""
    with proxy_lock, _kept_session(target.client), _scoped_proxy(target, proxy_url):
        return sync_call()


@contextmanager
def _kept_session(client: object) -> Iterator[None]:
    """Let the Kraken SDK replace an old session now, and none until the call has ended.

    The SDK replaces a session after five minutes, and it does so inside a request. The route
    is set on the old session by then, so the request would follow a proxy from the
    environment instead, if there is one.
    """
    if not isinstance(client, SpotClient | FuturesClient):
        yield
        return
    owner = "SpotClient" if isinstance(client, SpotClient) else "FuturesClient"
    getattr(client, f"_{owner}__check_renew_session", lambda: None)()
    age = client.MAX_SESSION_AGE
    client.MAX_SESSION_AGE = sys.maxsize
    try:
        yield
    finally:
        client.MAX_SESSION_AGE = age


@contextmanager
def _scoped_proxy(target: RestProxyTarget, proxy_url: str | None) -> Iterator[None]:
    """Temporarily apply a direct or SOCKS proxy to a REST client."""
    client_state = _capture_client_proxy_state(target)
    session_state = _capture_session_proxy_state(target)
    _apply_proxy(target, session_state, proxy_url)
    try:
        yield
    finally:
        _restore_proxy(target, client_state, session_state)


def _capture_client_proxy_state(target: RestProxyTarget) -> _ClientProxyState:
    """Capture the SDK-level proxy attribute before mutation."""
    if target.proxy_attr is None:
        return _ClientProxyState(value=_MISSING, existed=False)
    value = getattr(target.client, target.proxy_attr, _MISSING)
    return _ClientProxyState(value=value, existed=value is not _MISSING)


def _capture_session_proxy_state(target: RestProxyTarget) -> _SessionProxyState | None:
    """Capture mutable session proxy state when the SDK exposes it."""
    session = getattr(target.client, target.session_attr, None)
    if not isinstance(session, requests.Session):
        return None
    proxies = getattr(session, "proxies", None)
    if not isinstance(proxies, MutableMapping):
        return None
    trust_env = getattr(session, "trust_env", None)
    return _SessionProxyState(
        session=session,
        proxies=cast(MutableMapping[str, str], proxies),
        previous_proxies={str(key): str(value) for key, value in proxies.items()},
        previous_trust_env=trust_env if isinstance(trust_env, bool) else None,
    )


def _apply_proxy(
    target: RestProxyTarget,
    session_state: _SessionProxyState | None,
    proxy_url: str | None,
) -> None:
    """Apply proxy settings to the SDK client and requests session."""
    if target.proxy_attr is not None:
        setattr(target.client, target.proxy_attr, _client_proxy_value(target, proxy_url))
    if session_state is None:
        return
    session_state.proxies.clear()
    session_state.proxies.update(_session_proxy_mapping(proxy_url))
    if session_state.previous_trust_env is not None:
        session_state.session.trust_env = False


def _restore_proxy(
    target: RestProxyTarget,
    client_state: _ClientProxyState,
    session_state: _SessionProxyState | None,
) -> None:
    """Restore proxy state captured before a scoped call."""
    if target.proxy_attr is not None:
        if client_state.existed:
            setattr(target.client, target.proxy_attr, client_state.value)
        else:
            with contextlib.suppress(AttributeError):
                delattr(target.client, target.proxy_attr)
    if session_state is None:
        return
    session_state.proxies.clear()
    session_state.proxies.update(session_state.previous_proxies)
    if session_state.previous_trust_env is not None:
        session_state.session.trust_env = session_state.previous_trust_env


def _client_proxy_value(target: RestProxyTarget, proxy_url: str | None) -> object:
    """Return the SDK-level proxy value for the configured target shape."""
    if target.proxy_attr_shape == "url":
        return proxy_url
    return _session_proxy_mapping(proxy_url)


def _session_proxy_mapping(proxy_url: str | None) -> dict[str, str]:
    """Return the requests proxy mapping for a direct or proxied route."""
    if proxy_url is None:
        return {}
    return {"http": proxy_url, "https": proxy_url}
