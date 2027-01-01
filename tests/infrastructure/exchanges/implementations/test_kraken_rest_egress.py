"""Tests for Kraken REST egress routing and order-safety policy."""

import errno
import ssl
import threading
from collections.abc import Callable
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from io import BytesIO
from typing import Literal
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import ccxt
import pytest
import requests
import urllib3.exceptions
from kraken.futures import User as FuturesUser
from kraken.spot import User as SpotUser
from requests.adapters import HTTPAdapter

from snapper.infrastructure.exchanges.contracts import AccountBalance
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.errors import AmbiguousOrderSubmitError
from snapper.infrastructure.exchanges.errors import PrivateReadError
from snapper.infrastructure.exchanges.errors import PrivateReadFailure
from snapper.infrastructure.exchanges.implementations import kraken_futures as futures_module
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)
from snapper.infrastructure.exchanges.kraken_futures_key_identity import read_futures_key_identity
from snapper.infrastructure.exchanges.kraken_rest_egress import (
    _KRAKEN_REST_CONNECT_ERROR_QUARANTINE_S,
)
from snapper.infrastructure.exchanges.kraken_rest_egress import KrakenRestOperationKind
from snapper.infrastructure.exchanges.kraken_rest_egress import RestProxyTarget
from snapper.infrastructure.exchanges.kraken_rest_egress import _is_executor_vpn_presend_error
from snapper.infrastructure.exchanges.kraken_rest_egress import _is_proxy_hop_error
from snapper.infrastructure.exchanges.kraken_rest_egress import ccxt_proxy_target
from snapper.infrastructure.exchanges.kraken_rest_egress import classify_kraken_rest_operation
from snapper.infrastructure.exchanges.kraken_rest_egress import futures_sdk_proxy_target
from snapper.infrastructure.exchanges.kraken_rest_egress import is_provable_presend_connect_error
from snapper.infrastructure.exchanges.kraken_rest_egress import route_kraken_rest_sync_call
from snapper.infrastructure.exchanges.kraken_rest_egress import spot_sdk_proxy_target
from snapper.infrastructure.exchanges.kraken_sdk_patches import _reserve_ws_route
from snapper.infrastructure.network.egress_context import current_egress_identity
from snapper.infrastructure.network.egress_context import egress_identity
from snapper.infrastructure.network.egress_context import executor_egress_scope
from snapper.infrastructure.network.egress_exceptions import AllRoutesQuarantinedError
from snapper.infrastructure.network.egress_models import EgressPoolConfig
from snapper.infrastructure.network.egress_models import RouteConfig
from snapper.infrastructure.network.egress_pool import configure_egress_pool
from snapper.infrastructure.network.egress_pool import reset_egress_pool
from snapper.infrastructure.network.egress_reservation import EgressReservation
from snapper.infrastructure.network.egress_reservation import QuarantineReason
from tests.infrastructure.exchanges.test_kraken_futures_key_identity import (
    _ACCOUNT_UID as KEY_CHECK_ACCOUNT,
)
from tests.infrastructure.exchanges.test_kraken_futures_key_identity import (
    _Adapter as KeyCheckAdapter,
)
from tests.infrastructure.exchanges.test_kraken_futures_key_identity import (
    _client as key_check_client,
)
from tests.infrastructure.exchanges.test_kraken_futures_key_identity import (
    _selection as key_check_selection,
)


class _FakeCcxtClient:
    """Minimal CCXT-like client with mutable requests proxy state."""

    def __init__(self) -> None:
        self.session = requests.Session()
        self.proxies: dict[str, str] = {}
        self.urls: dict[str, object] = {"api": {"public": "https://api.kraken.com"}}
        self.load_markets: Callable[[], dict[str, object]] = lambda: {}
        self.fetch_ticker: Callable[[str], dict[str, object]] = lambda _symbol: {}
        self.fetch_balance: Callable[[], dict[str, object]] = lambda: {}
        self.create_order: Callable[..., dict[str, object]] = lambda *_args, **_kwargs: {}


class _FakeFuturesTradeClient:
    """Minimal Futures SDK-like trade client with private session fields."""

    def __init__(self) -> None:
        self._FuturesClient__session = requests.Session()
        self._FuturesClient__proxy = None
        self.URL = "https://futures.kraken.com"
        self.create_order: Callable[..., dict[str, object]] = lambda **_kwargs: {}


class _FakeSpotSdkClient:
    """Minimal Spot SDK-like client with private session fields."""

    def __init__(self) -> None:
        self._SpotClient__session = requests.Session()
        self._SpotClient__proxy = None
        self.URL = "https://api.kraken.com"


class _FakeClientWithoutProxyAttribute:
    """Minimal client whose SDK proxy attribute is absent until routing applies it."""

    def __init__(self) -> None:
        self.session = requests.Session()


class _FakeClientWithoutRequestsSession:
    """Minimal client whose session attribute is not a requests session."""

    def __init__(self) -> None:
        self.session = object()
        self.proxies: dict[str, str] = {}


@pytest.fixture(autouse=True)
def _reset_egress_pool() -> None:
    """Reset the egress pool around each Kraken REST egress test."""
    reset_egress_pool()
    yield
    reset_egress_pool()


def _private_fallback_config() -> EgressPoolConfig:
    """Build the production-shaped direct, public VPN, and PL fallback pool.

    Returns:
        EgressPoolConfig with direct plus IE and PL SOCKS routes.
    """
    return EgressPoolConfig(
        enabled=True,
        private_fallback_route_id="pl",
        routes=[
            RouteConfig(id="default", kind="direct", priority=100),
            RouteConfig(
                id="ie",
                kind="socks5",
                proxy_url="socks5h://ie:1081",
                priority=10,
            ),
            RouteConfig(
                id="pl",
                kind="socks5",
                proxy_url="socks5h://pl:1084",
                priority=5,
                allowed_exchanges=("walutomat",),
            ),
        ],
    )


@pytest.mark.parametrize("vpn_available", [True, False])
def test_executor_opt_in_routes_rest_and_ws_with_private_fallback(vpn_available: bool) -> None:
    """Keep the executor's REST and WebSocket routing in sync.

    Given: Executor VPN opt-in and a pool with a private route.
    When: The executor uses REST and acquires its execution socket route.
    Then: Reads and writes use the available VPN or fall back to private before dispatch.
    """
    config = _private_fallback_config().model_copy(update={"on_all_quarantined": "raise"})
    pool = configure_egress_pool(config, public_direct_allowed=True)
    assert pool is not None
    expected = "socks5h://ie:1081" if vpn_available else None
    if not vpn_available:
        reservation = pool.reserve(exchange="kraken", purpose="http")
        reservation.quarantine(30, reason="http-connect-error")
        reservation.release()
        for route in ("default", "pl"):
            pool._quarantine_route(
                route, datetime.now(UTC) + timedelta(seconds=30), "ws-connect-error"
            )
    client = _FakeCcxtClient()
    kinds: tuple[KrakenRestOperationKind, ...] = ("public_read", "private_mutation")
    with executor_egress_scope(exchange="kraken", operation="client_lifecycle", prefer_vpn=True):
        for kind in kinds:
            result = route_kraken_rest_sync_call(
                exchange="kraken",
                operation="test_operation",
                kind=kind,
                target=ccxt_proxy_target(client),
                proxy_lock=threading.Lock(),
                sync_call=lambda: client.session.proxies.get("https"),
            )
            assert result == expected
        ws = _reserve_ws_route(pool, "kraken", "private", "ws-auth.kraken.com")
        assert ws is not None
        assert ws.proxy_url == expected
        ws.release()
    assert not pool.is_waiting_for_public_vpn("kraken")


@pytest.mark.parametrize("failure", ["connect", "tls", "proxy", "read", "unproven-proxy"])
def test_executor_mutation_retry_requires_presend_failure(failure: str) -> None:
    """Retry a signed mutation once only when the VPN failed before sending.

    Given: An opted-in executor and an error on the VPN.
    When: A signed REST mutation runs.
    Then: Proven setup failures get one private attempt and ambiguous errors escape.
    """
    configure_egress_pool(_private_fallback_config())
    target = _FakeCcxtClient()
    routes: list[str | None] = []
    connection = MagicMock(is_closed=True, connect=MagicMock(side_effect=ssl.SSLError("handshake")))
    tls_pool = urllib3.HTTPSConnectionPool("api.kraken.com")
    read_timeout = requests.exceptions.ReadTimeout("response lost")
    read_timeout.__cause__ = OSError(errno.ETIMEDOUT, "socket timed out")
    failures = {
        "connect": requests.exceptions.ConnectTimeout("connect"),
        "read": read_timeout,
        "unproven-proxy": requests.exceptions.ProxyError("without setup evidence"),
    }

    def submit() -> str:
        """Simulate a mutation and record egress for each invocation."""
        routes.append(target.session.proxies.get("https"))
        if routes[-1] is not None:
            if failure == "tls":
                tls_pool._validate_conn(connection)
            elif failure == "proxy":
                tls_pool._prepare_proxy(connection)
            else:
                raise failures[failure]
        return "accepted"

    def run() -> str:
        """Route the simulated signed order."""
        return route_kraken_rest_sync_call(
            exchange="kraken",
            operation="create_order",
            kind="private_mutation",
            target=ccxt_proxy_target(target),
            proxy_lock=threading.Lock(),
            sync_call=submit,
        )

    with executor_egress_scope(exchange="kraken", operation="client_lifecycle", prefer_vpn=True):
        if failure in ("connect", "tls", "proxy"):
            assert run() == "accepted"
            assert routes == ["socks5h://ie:1081", None]
        else:
            with pytest.raises(type(failures[failure])):
                run()
            assert routes == ["socks5h://ie:1081"]


@pytest.mark.parametrize("prefer_vpn", [True, False], ids=["executor-vpn", "private-fallback"])
def test_guarded_key_check_changes_the_route_when_nothing_was_sent(prefer_vpn: bool) -> None:
    """Use the second route although the key check has dropped the original error.

    Given: An executor that prefers its VPN, or a private read with a fallback route, and a
        first route on which no connection comes about.
    When: The actual key check runs through the route selection.
    Then: The second route answers it.
    """
    used: list[str | None] = []

    class OneDeadRoute(KeyCheckAdapter):
        """Reach the venue on the second route only."""

        def send(
            self, request: requests.PreparedRequest, *args: object, **kwargs: object
        ) -> requests.Response:
            """Fail before the connection exists, or answer."""
            used.append(getattr(user, "_FuturesClient__session").proxies.get("https"))
            if len(used) == 1:
                raise requests.exceptions.ConnectTimeout("private text")
            return super().send(request, *args, **kwargs)

    configure_egress_pool(_private_fallback_config())
    with (
        key_check_client(OneDeadRoute()) as user,
        executor_egress_scope(
            exchange="kraken_futures", operation="client_lifecycle", prefer_vpn=prefer_vpn
        ),
    ):
        identity = route_kraken_rest_sync_call(
            exchange="kraken_futures",
            operation="prepare_native_private_key_identity",
            kind="private_idempotent_read",
            target=futures_sdk_proxy_target(user),
            proxy_lock=threading.Lock(),
            sync_call=lambda: read_futures_key_identity(user, key_check_selection()),
        )
    assert identity.account_uid == KEY_CHECK_ACCOUNT
    assert used == (["socks5h://ie:1081", None] if prefer_vpn else [None, "socks5h://pl:1084"])


@pytest.mark.parametrize("prefer_vpn", [True, False], ids=["executor-vpn", "private-fallback"])
def test_second_route_reports_only_its_own_failure(prefer_vpn: bool) -> None:
    """Don't say that nothing was sent when that is only true for the first route.

    Given: A first route on which no connection comes about, and a second one that takes the
        request but never answers.
    When: The actual key check runs through the route selection.
    Then: Its error says timeout. It doesn't claim that the request never left.
    """
    used: list[str | None] = []

    class NoAnswer(KeyCheckAdapter):
        """Refuse the first connection, and lose the answer on the second."""

        def send(
            self, request: requests.PreparedRequest, *args: object, **kwargs: object
        ) -> requests.Response:
            """Fail before the request on one route, and after it on the other."""
            used.append(getattr(user, "_FuturesClient__session").proxies.get("https"))
            if len(used) == 1:
                raise requests.exceptions.ConnectTimeout("private text")
            raise requests.exceptions.ReadTimeout("private text")

    configure_egress_pool(_private_fallback_config())
    with (
        key_check_client(NoAnswer()) as user,
        executor_egress_scope(
            exchange="kraken_futures", operation="client_lifecycle", prefer_vpn=prefer_vpn
        ),
        pytest.raises(PrivateReadError) as caught,
    ):
        route_kraken_rest_sync_call(
            exchange="kraken_futures",
            operation="prepare_native_private_key_identity",
            kind="private_idempotent_read",
            target=futures_sdk_proxy_target(user),
            proxy_lock=threading.Lock(),
            sync_call=lambda: read_futures_key_identity(user, key_check_selection()),
        )
    assert used == (["socks5h://ie:1081", None] if prefer_vpn else [None, "socks5h://pl:1084"])
    assert caught.value.failure == PrivateReadFailure(outage="timeout")
    assert not is_provable_presend_connect_error(caught.value)


def test_executor_does_not_retry_a_failure_while_following_redirect() -> None:
    """A later connection error cannot prove the original request was never sent.

    Given: Requests already entered redirect processing.
    When: The redirect path raises a connect timeout.
    Then: The executor refuses to classify the original request as replayable.
    """
    session = requests.Session()
    with (
        pytest.raises(requests.exceptions.ConnectTimeout) as exc,
        pytest.MonkeyPatch.context() as monkeypatch,
    ):
        monkeypatch.setattr(
            session,
            "get_redirect_target",
            MagicMock(side_effect=requests.exceptions.ConnectTimeout()),
        )
        next(session.resolve_redirects(requests.Response(), requests.PreparedRequest()))
    assert not _is_executor_vpn_presend_error(exc.value)


def test_executor_vpn_opt_in_without_pool_uses_direct() -> None:
    """Preserve direct dispatch when the process has no pool.

    Given: VPN opt-in in a process with no configured pool.
    When: A signed REST call is routed.
    Then: The client calls the venue with its private egress.
    """
    client = _FakeCcxtClient()
    with executor_egress_scope(exchange="kraken", operation="client_lifecycle", prefer_vpn=True):
        result = route_kraken_rest_sync_call(
            exchange="kraken",
            operation="test_order",
            kind="private_mutation",
            target=ccxt_proxy_target(client),
            proxy_lock=threading.Lock(),
            sync_call=lambda: dict(client.session.proxies),
        )
    assert result == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("error_type", [ccxt.NetworkError, ccxt.AuthenticationError])
async def test_futures_private_setup_error_after_catalog_propagates(
    monkeypatch: pytest.MonkeyPatch,
    error_type: type[ccxt.BaseError],
) -> None:
    """Keep failures outside the catalog operation under existing supervision.

    Given: The Futures catalog succeeds but subsequent client setup fails.
    When: The executor connects.
    Then: The exact setup error propagates without retrying the catalog.
    """
    client = KrakenFuturesExchangeClient()
    catalog = MagicMock(return_value={})
    setup_error = error_type("setup failed")
    monkeypatch.setattr(client._ccxt_client, "load_markets", catalog)
    monkeypatch.setattr(futures_module, "Market", MagicMock(side_effect=setup_error))
    with (
        executor_egress_scope(
            exchange="kraken_futures", operation="client_lifecycle", prefer_vpn=False
        ),
        pytest.raises(error_type) as error,
    ):
        await client.connect()
    assert error.value is setup_error
    catalog.assert_called_once()


@pytest.mark.asyncio
async def test_spot_retries_catalog_through_circuit_cooldown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep initial catalog discovery in process through transient failures.

    Given: Spot market discovery fails enough times to open its REST breaker.
    When: The executor retries through the breaker cooldown.
    Then: The client becomes ready when market discovery recovers.
    """
    client = KrakenExchangeClient()
    monkeypatch.setattr(client, "_max_failures", 1)
    monkeypatch.setattr(client, "_circuit_timeout", 300)
    network_failure = ccxt.NetworkError("catalog offline")
    catalog = MagicMock(side_effect=[network_failure, network_failure, network_failure, {}])
    monkeypatch.setattr(client._ccxt_client, "load_markets", catalog)
    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.kraken._retry_sleep", AsyncMock()
    )
    delays: list[float] = []

    async def cool_down(delay: float) -> None:
        """Close the breaker after observing one catalog retry while it is open."""
        delays.append(delay)
        if len(delays) == 2:
            client._circuit_open_until = 0

    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.catalog_retry._catalog_retry_sleep", cool_down
    )
    with executor_egress_scope(exchange="kraken", operation="client_lifecycle", prefer_vpn=False):
        async with client:
            assert catalog.call_count == 4
    assert delays == [5, 5]


def _wrapped_presend_error() -> RuntimeError:
    """Build a wrapped pre-send connect error.

    Returns:
        RuntimeError whose cause chain proves a connect timeout.
    """
    cause = requests.exceptions.ConnectTimeout("connect timeout")
    error = RuntimeError("sdk wrapper")
    error.__cause__ = cause
    return error


def _wrapped_ccxt_presend_error() -> ccxt.NetworkError:
    """Build a CCXT network wrapper around a pre-send connect error.

    Returns:
        ccxt.NetworkError whose cause chain proves a connect timeout.
    """
    cause = requests.exceptions.ConnectTimeout("connect timeout")
    error = ccxt.NetworkError("wrapped connect timeout")
    error.__cause__ = cause
    return error


def _proxy_snapshot(session: requests.Session) -> dict[str, str]:
    """Return the session proxy mapping as a plain dict.

    Args:
        session: requests session inspected during a routed call.

    Returns:
        Current proxy mapping.
    """
    return {str(key): str(value) for key, value in session.proxies.items()}


def _capture_quarantines(
    monkeypatch: pytest.MonkeyPatch,
) -> list[tuple[str, float, QuarantineReason]]:
    """Record ``EgressReservation.quarantine`` calls while still delegating.

    Args:
        monkeypatch: Pytest monkeypatch fixture used to wrap ``quarantine``.

    Returns:
        List receiving ``(route_id, retry_after_s, reason)`` tuples.
    """
    recorded: list[tuple[str, float, QuarantineReason]] = []
    original_quarantine = EgressReservation.quarantine

    def record_quarantine(
        self: EgressReservation,
        retry_after_s: float,
        *,
        reason: QuarantineReason,
    ) -> None:
        recorded.append((self.route_id, retry_after_s, reason))
        original_quarantine(self, retry_after_s, reason=reason)

    monkeypatch.setattr(EgressReservation, "quarantine", record_quarantine)
    return recorded


@pytest.mark.parametrize(
    ("kind", "traffic_class", "idempotency", "fallback_allowed"),
    [
        ("public_read", "public", "idempotent_read", False),
        ("private_idempotent_read", "private", "idempotent_read", True),
        ("private_mutation", "private", "mutation", False),
    ],
)
def test_classify_kraken_rest_operation_policy(
    kind: KrakenRestOperationKind,
    traffic_class: Literal["public", "private"],
    idempotency: Literal["idempotent_read", "mutation"],
    fallback_allowed: bool,
) -> None:
    """Spec — Kraken REST operation classes encode routing and safety policy.

    Given: each supported operation kind,
    When: it is classified,
    Then: public/private traffic class, idempotency, and fallback policy match.
    """
    result = classify_kraken_rest_operation(kind, operation=f"{kind}_call")

    assert result.operation == f"{kind}_call"
    assert result.traffic_class == traffic_class
    assert result.idempotency == idempotency
    assert result.private_fallback_allowed is fallback_allowed


def test_presend_detector_is_conservative() -> None:
    """Spec — only provable pre-send connect failures are fallback-eligible.

    Given: wrapped connect timeout, OS connect errno, generic connection error,
        and proxy-hop error,
    When: the pre-send detector evaluates them,
    Then: only errors that prove a failed connection setup are accepted.
    """
    assert is_provable_presend_connect_error(_wrapped_presend_error()) is True
    assert (
        is_provable_presend_connect_error(OSError(errno.ENETUNREACH, "network unreachable")) is True
    )
    assert (
        is_provable_presend_connect_error(
            requests.exceptions.ConnectionError("connection reset after send")
        )
        is False
    )
    assert is_provable_presend_connect_error(requests.exceptions.ProxyError("tunnel 407")) is False


def test_proxy_hop_error_detector_handles_cyclic_exception_chain() -> None:
    """Spec — proxy-hop detector terminates on cyclic exception chains.

    Given: two non-proxy exceptions forming a ``__context__`` cycle,
    When: ``_is_proxy_hop_error`` inspects the chain,
    Then: it returns False without hanging.
    """
    err_a = RuntimeError("first")
    err_b = RuntimeError("second")
    err_a.__context__ = err_b
    err_b.__context__ = err_a

    assert _is_proxy_hop_error(err_a) is False


def test_public_rest_routes_through_pool_vpn_and_restores_proxy_state() -> None:
    """Spec — public Kraken REST reads reserve the public VPN route.

    Given: IE is the lowest-priority public route,
    When: a public read is routed,
    Then: the call runs with the IE proxy and the session proxy state is restored.
    """
    configure_egress_pool(_private_fallback_config())
    client = _FakeCcxtClient()
    client.session.proxies.update({"http": "http://before", "https": "http://before"})
    client.session.trust_env = True
    seen_proxies: list[dict[str, str]] = []
    seen_identity: list[tuple[str, str]] = []

    def sync_call() -> str:
        identity = current_egress_identity()
        assert identity is not None
        seen_identity.append((identity.exchange, identity.traffic_class))
        seen_proxies.append(_proxy_snapshot(client.session))
        return "ok"

    result = route_kraken_rest_sync_call(
        exchange="kraken",
        operation="fetch_ticker",
        kind="public_read",
        target=ccxt_proxy_target(client),
        proxy_lock=threading.RLock(),
        sync_call=sync_call,
    )

    assert result == "ok"
    assert seen_identity == [("kraken", "public")]
    assert seen_proxies == [{"http": "socks5h://ie:1081", "https": "socks5h://ie:1081"}]
    assert client.session.proxies == {"http": "http://before", "https": "http://before"}
    assert client.session.trust_env is True


def test_public_rest_refusal_never_dispatches_a_direct_request() -> None:
    """A public REST read refuses before touching the request or proxy state.

    Given: A configured direct route and quarantined VPN routes,
    When: A public Kraken ticker request tries to reserve a route,
    Then: The request raises before dispatch, the proxy state stays empty,
        and the direct route stays unselected.
    """
    pool = configure_egress_pool(_private_fallback_config())
    assert pool is not None
    deadline = datetime.now(UTC) + timedelta(minutes=2)
    pool._quarantine_route("ie", deadline, "http-429")
    pool._quarantine_route("pl", deadline, "http-429")
    client = _FakeCcxtClient()
    sync_call = MagicMock()

    with pytest.raises(AllRoutesQuarantinedError, match="no public VPN route available"):
        route_kraken_rest_sync_call(
            exchange="kraken",
            operation="fetch_ticker",
            kind="public_read",
            target=ccxt_proxy_target(client),
            proxy_lock=threading.RLock(),
            sync_call=sync_call,
        )

    sync_call.assert_not_called()
    assert client.session.proxies == {}
    assert pool._states["default"].last_pick_at is None


def test_public_rest_records_ccxt_base_url_host_in_snapshot() -> None:
    """Spec — CCXT REST base URL host is recorded without path or query.

    Given a CCXT-like client whose API URL includes path and query data,
    When a public REST read is routed through the egress pool,
    Then the route snapshot records only the lowercase target hostname.
    """
    pool = configure_egress_pool(_private_fallback_config())
    assert pool is not None
    client = _FakeCcxtClient()
    client.urls = {"api": {"public": "https://API.KRAKEN.COM/0/public?txid=secret"}}

    result = route_kraken_rest_sync_call(
        exchange="kraken",
        operation="fetch_ticker",
        kind="public_read",
        target=ccxt_proxy_target(client),
        proxy_lock=threading.RLock(),
        sync_call=lambda: "ok",
    )

    assert result == "ok"
    connection = pool.status_snapshot().routes[1].connections[0]
    assert connection.host == "api.kraken.com"
    assert connection.kind == "rest"
    assert connection.count == 0
    assert connection.last_seen_at is not None


def test_public_rest_uses_fallback_mapping_host_without_scheme() -> None:
    """Spec — REST host resolver falls back through nested URL mappings.

    Given a CCXT-like client whose preferred API URL entry is absent
        but another mapping value carries a schemeless hostname,
    When a public REST read is routed,
    Then the route snapshot records the fallback hostname.
    """
    pool = configure_egress_pool(_private_fallback_config())
    assert pool is not None
    client = _FakeCcxtClient()
    client.urls = {"api": {"public": None}, "backup": "API.KRAKEN.COM"}

    route_kraken_rest_sync_call(
        exchange="kraken",
        operation="fetch_ticker",
        kind="public_read",
        target=ccxt_proxy_target(client),
        proxy_lock=threading.RLock(),
        sync_call=lambda: "ok",
    )

    connection = pool.status_snapshot().routes[1].connections[0]
    assert connection.host == "api.kraken.com"


def test_spot_rest_records_sdk_base_url_host_in_snapshot() -> None:
    """Spec — SDK REST base URL host is recorded for URL-shaped clients.

    Given a Spot SDK-like client with a URL attribute,
    When a private mutation runs on the direct route,
    Then the route snapshot records the SDK REST hostname only.
    """
    pool = configure_egress_pool(_private_fallback_config())
    assert pool is not None
    client = _FakeSpotSdkClient()

    result = route_kraken_rest_sync_call(
        exchange="kraken",
        operation="private_mutation",
        kind="private_mutation",
        target=spot_sdk_proxy_target(client),
        proxy_lock=threading.RLock(),
        sync_call=lambda: "ok",
    )

    assert result == "ok"
    connection = pool.status_snapshot().routes[0].connections[0]
    assert connection.host == "api.kraken.com"
    assert connection.kind == "rest"
    assert connection.exchange == "kraken"
    assert connection.traffic_class == "private"
    assert connection.count == 0


def test_private_identity_public_rest_read_runs_direct_without_pool_reservation() -> None:
    """Spec — executor-scoped public REST reads bypass the VPN pool.

    Given: a public REST call runs under an explicit private executor identity,
    When: the helper routes that public read,
    Then: the call runs direct and no egress route is reserved.
    """
    pool = configure_egress_pool(_private_fallback_config())
    assert pool is not None
    client = _FakeCcxtClient()
    seen_proxies: list[dict[str, str]] = []
    seen_identity: list[tuple[str, str, str]] = []

    def sync_call() -> str:
        identity = current_egress_identity()
        assert identity is not None
        seen_identity.append((identity.exchange, identity.traffic_class, identity.owner))
        seen_proxies.append(_proxy_snapshot(client.session))
        return "ok"

    with egress_identity(
        exchange="kraken",
        traffic_class="private",
        owner="executor",
        operation="client_lifecycle",
    ):
        result = route_kraken_rest_sync_call(
            exchange="kraken",
            operation="load_markets",
            kind="public_read",
            target=ccxt_proxy_target(client),
            proxy_lock=threading.RLock(),
            sync_call=sync_call,
        )

    assert result == "ok"
    assert seen_identity == [("kraken", "private", "executor")]
    assert seen_proxies == [{}]
    assert [
        (route.id, route.in_use_count, route.active_reservations)
        for route in pool.status_snapshot().routes
    ] == [
        ("default", 0, []),
        ("ie", 0, []),
        ("pl", 0, []),
    ]


def test_public_rest_without_pool_refuses_before_dispatch() -> None:
    """Unconfigured public REST stays closed and leaves the existing proxy state alone.

    Given: No installed pool and a client with existing session proxies,
    When: A public Kraken ticker request tries to reserve a route,
    Then: The request raises before dispatch and preserves the session proxies.
    """
    client = _FakeCcxtClient()
    sync_call = MagicMock()
    client.session.proxies.update({"http": "http://before", "https": "http://before"})
    with pytest.raises(AllRoutesQuarantinedError, match="no public VPN route available"):
        route_kraken_rest_sync_call(
            exchange="kraken",
            operation="fetch_ticker",
            kind="public_read",
            target=ccxt_proxy_target(client),
            proxy_lock=threading.RLock(),
            sync_call=sync_call,
        )
    sync_call.assert_not_called()
    assert client.session.proxies == {"http": "http://before", "https": "http://before"}


@pytest.mark.asyncio
async def test_spot_connect_load_markets_under_private_identity_never_reserves_pool() -> None:
    """Spec — executor-scoped Spot connect cannot depend on the VPN pool.

    Given: Kraken Spot ``connect`` is called under executor private identity,
    When: ``load_markets`` runs through the public-read classification,
    Then: the load runs direct, observes the executor identity, and leaves
        every pool route unreserved.
    """
    pool = configure_egress_pool(_private_fallback_config())
    assert pool is not None
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    fake_ccxt = _FakeCcxtClient()
    seen_proxies: list[dict[str, str]] = []
    seen_identity: list[tuple[str, str, str]] = []

    def load_markets() -> dict[str, object]:
        identity = current_egress_identity()
        assert identity is not None
        seen_identity.append((identity.exchange, identity.traffic_class, identity.owner))
        seen_proxies.append(_proxy_snapshot(fake_ccxt.session))
        return {}

    fake_ccxt.load_markets = MagicMock(side_effect=load_markets)
    client._ccxt_client = fake_ccxt
    try:
        with egress_identity(
            exchange="kraken",
            traffic_class="private",
            owner="executor",
            operation="client_lifecycle",
        ):
            await client.connect()
    finally:
        client._shutdown_rest_pool()

    assert seen_identity == [("kraken", "private", "executor")]
    assert seen_proxies == [{}]
    assert [
        (route.id, route.in_use_count, route.active_reservations)
        for route in pool.status_snapshot().routes
    ] == [
        ("default", 0, []),
        ("ie", 0, []),
        ("pl", 0, []),
    ]
    fake_ccxt.load_markets.assert_called_once_with()


def test_public_rest_presend_connect_error_quarantines_and_releases_route() -> None:
    """Spec — public REST connect failures quarantine only the selected route.

    Given: a public read selected the IE route,
    When: the blocking call proves a pre-send connect failure,
    Then: IE is briefly quarantined and the active reservation is released.
    """
    pool = configure_egress_pool(_private_fallback_config())
    assert pool is not None
    client = _FakeCcxtClient()

    def sync_call() -> str:
        raise _wrapped_presend_error()

    proxy_target = ccxt_proxy_target(client)
    proxy_lock = threading.RLock()
    with pytest.raises(RuntimeError, match="sdk wrapper"):
        route_kraken_rest_sync_call(
            exchange="kraken",
            operation="fetch_ticker",
            kind="public_read",
            target=proxy_target,
            proxy_lock=proxy_lock,
            sync_call=sync_call,
        )

    snapshot = pool.status_snapshot()
    assert snapshot.routes[1].id == "ie"
    assert snapshot.routes[1].quarantined is True
    assert snapshot.routes[1].in_use_count == 0
    assert snapshot.routes[1].active_reservations == []


def test_public_rest_ambiguous_error_releases_without_quarantine() -> None:
    """Spec — ambiguous public REST errors do not poison a VPN route.

    Given: a public read selected the IE route,
    When: the blocking call raises a generic connection error,
    Then: the route reservation is released without a connect quarantine.
    """
    pool = configure_egress_pool(_private_fallback_config())
    assert pool is not None
    client = _FakeCcxtClient()

    def sync_call() -> str:
        raise requests.exceptions.ConnectionError("connection reset after send")

    proxy_target = ccxt_proxy_target(client)
    proxy_lock = threading.RLock()
    with pytest.raises(requests.exceptions.ConnectionError):
        route_kraken_rest_sync_call(
            exchange="kraken",
            operation="fetch_ticker",
            kind="public_read",
            target=proxy_target,
            proxy_lock=proxy_lock,
            sync_call=sync_call,
        )

    snapshot = pool.status_snapshot()
    assert snapshot.routes[1].id == "ie"
    assert snapshot.routes[1].quarantined is False
    assert snapshot.routes[1].in_use_count == 0
    assert snapshot.routes[1].active_reservations == []


def test_public_rest_requests_proxy_error_quarantines_and_releases_route(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Spec — public REST requests.ProxyError quarantines the selected route.

    Given: a public read selected the IE route,
    When: the blocking call raises a bare requests ProxyError,
    Then: IE is quarantined with reason ``http-proxy-error`` and released.
    """
    pool = configure_egress_pool(_private_fallback_config())
    assert pool is not None
    recorded_quarantines = _capture_quarantines(monkeypatch)
    client = _FakeCcxtClient()

    def sync_call() -> str:
        raise requests.exceptions.ProxyError("Unable to connect to proxy")

    proxy_target = ccxt_proxy_target(client)
    proxy_lock = threading.RLock()
    with pytest.raises(requests.exceptions.ProxyError, match="Unable to connect to proxy"):
        route_kraken_rest_sync_call(
            exchange="kraken",
            operation="fetch_ticker",
            kind="public_read",
            target=proxy_target,
            proxy_lock=proxy_lock,
            sync_call=sync_call,
        )

    assert recorded_quarantines == [
        ("ie", _KRAKEN_REST_CONNECT_ERROR_QUARANTINE_S, "http-proxy-error")
    ]
    snapshot = pool.status_snapshot()
    assert snapshot.routes[1].id == "ie"
    assert snapshot.routes[1].quarantined is True
    assert snapshot.routes[1].in_use_count == 0
    assert snapshot.routes[1].active_reservations == []


def test_public_rest_wrapped_urllib3_proxy_error_quarantines_route(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Spec — wrapped urllib3.ProxyError quarantines public REST routes as proxy errors.

    Given: a public read selected the IE route,
    When: the blocking call raises a CCXT NetworkError caused by a urllib3 ProxyError,
    Then: IE is quarantined with reason ``http-proxy-error`` and released.
    """
    pool = configure_egress_pool(_private_fallback_config())
    assert pool is not None
    recorded_quarantines = _capture_quarantines(monkeypatch)
    client = _FakeCcxtClient()

    def sync_call() -> str:
        cause = urllib3.exceptions.ProxyError("Unable to connect to proxy", OSError("x"))
        error = ccxt.NetworkError("wrapped proxy error")
        error.__cause__ = cause
        raise error

    proxy_target = ccxt_proxy_target(client)
    proxy_lock = threading.RLock()
    with pytest.raises(ccxt.NetworkError, match="wrapped proxy error"):
        route_kraken_rest_sync_call(
            exchange="kraken",
            operation="fetch_ticker",
            kind="public_read",
            target=proxy_target,
            proxy_lock=proxy_lock,
            sync_call=sync_call,
        )

    assert recorded_quarantines == [
        ("ie", _KRAKEN_REST_CONNECT_ERROR_QUARANTINE_S, "http-proxy-error")
    ]
    snapshot = pool.status_snapshot()
    assert snapshot.routes[1].id == "ie"
    assert snapshot.routes[1].quarantined is True
    assert snapshot.routes[1].in_use_count == 0
    assert snapshot.routes[1].active_reservations == []


def test_public_rest_presend_takes_precedence_over_proxy_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Spec — pre-send connect cause wins over outer ProxyError on public reads.

    Given: a public read selected the IE route,
    When: the call raises a ProxyError caused by a ConnectTimeout,
    Then: IE is quarantined exactly once with reason ``http-connect-error``
        and released.
    """
    pool = configure_egress_pool(_private_fallback_config())
    assert pool is not None
    recorded_quarantines = _capture_quarantines(monkeypatch)
    client = _FakeCcxtClient()

    def sync_call() -> str:
        error = requests.exceptions.ProxyError("Unable to connect to proxy")
        error.__cause__ = requests.exceptions.ConnectTimeout("connect timeout")
        raise error

    proxy_target = ccxt_proxy_target(client)
    proxy_lock = threading.RLock()
    with pytest.raises(requests.exceptions.ProxyError, match="Unable to connect to proxy"):
        route_kraken_rest_sync_call(
            exchange="kraken",
            operation="fetch_ticker",
            kind="public_read",
            target=proxy_target,
            proxy_lock=proxy_lock,
            sync_call=sync_call,
        )

    assert recorded_quarantines == [
        ("ie", _KRAKEN_REST_CONNECT_ERROR_QUARANTINE_S, "http-connect-error")
    ]
    snapshot = pool.status_snapshot()
    assert snapshot.routes[1].id == "ie"
    assert snapshot.routes[1].quarantined is True
    assert snapshot.routes[1].in_use_count == 0
    assert snapshot.routes[1].active_reservations == []


def test_private_idempotent_read_falls_back_once_after_presend_connect_error() -> None:
    """Spec — private reads use direct first and PL only after a proven pre-send error.

    Given: direct then PL private routes,
    When: the direct read raises a wrapped connect timeout,
    Then: exactly one fallback attempt runs through PL.
    """
    configure_egress_pool(_private_fallback_config())
    client = _FakeCcxtClient()
    seen_proxies: list[dict[str, str]] = []

    def sync_call() -> str:
        seen_proxies.append(_proxy_snapshot(client.session))
        if len(seen_proxies) == 1:
            raise _wrapped_presend_error()
        return "read-ok"

    result = route_kraken_rest_sync_call(
        exchange="kraken",
        operation="fetch_balance",
        kind="private_idempotent_read",
        target=ccxt_proxy_target(client),
        proxy_lock=threading.RLock(),
        sync_call=sync_call,
    )

    assert result == "read-ok"
    assert seen_proxies == [
        {},
        {"http": "socks5h://pl:1084", "https": "socks5h://pl:1084"},
    ]


def test_private_identity_private_read_preserves_executor_identity() -> None:
    """Spec — private read routing preserves the active executor identity.

    Given: a private idempotent read runs under executor private identity,
    When: the helper routes the call,
    Then: the call remains direct and sees the executor identity.
    """
    configure_egress_pool(_private_fallback_config())
    client = _FakeCcxtClient()
    seen_identity: list[tuple[str, str, str]] = []
    seen_proxies: list[dict[str, str]] = []

    def sync_call() -> str:
        identity = current_egress_identity()
        assert identity is not None
        seen_identity.append((identity.exchange, identity.traffic_class, identity.owner))
        seen_proxies.append(_proxy_snapshot(client.session))
        return "read-ok"

    with egress_identity(
        exchange="kraken",
        traffic_class="private",
        owner="executor",
        operation="client_lifecycle",
    ):
        result = route_kraken_rest_sync_call(
            exchange="kraken",
            operation="fetch_balance",
            kind="private_idempotent_read",
            target=ccxt_proxy_target(client),
            proxy_lock=threading.RLock(),
            sync_call=sync_call,
        )

    assert result == "read-ok"
    assert seen_identity == [("kraken", "private", "executor")]
    assert seen_proxies == [{}]


def test_private_idempotent_read_ambiguous_error_does_not_fallback() -> None:
    """Spec — private read fallback is denied for ambiguous transport errors.

    Given: PL fallback is configured,
    When: the direct read raises a generic connection error,
    Then: the error is re-raised after one direct attempt with no fallback.
    """
    configure_egress_pool(_private_fallback_config())
    client = _FakeCcxtClient()
    seen_proxies: list[dict[str, str]] = []

    def sync_call() -> str:
        seen_proxies.append(_proxy_snapshot(client.session))
        raise requests.exceptions.ConnectionError("connection reset after send")

    proxy_target = ccxt_proxy_target(client)
    proxy_lock = threading.RLock()
    with pytest.raises(requests.exceptions.ConnectionError):
        route_kraken_rest_sync_call(
            exchange="kraken",
            operation="fetch_balance",
            kind="private_idempotent_read",
            target=proxy_target,
            proxy_lock=proxy_lock,
            sync_call=sync_call,
        )

    assert seen_proxies == [{}]


def test_private_idempotent_read_proxy_error_does_not_fallback_or_quarantine(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Spec — private read proxy errors neither fall back nor quarantine routes.

    Given: direct then PL fallback routes are configured,
    When: the direct private read raises a requests ProxyError,
    Then: the error is re-raised after one direct attempt with no fallback and
        no route quarantine.
    """
    pool = configure_egress_pool(_private_fallback_config())
    assert pool is not None
    recorded_quarantines = _capture_quarantines(monkeypatch)
    client = _FakeCcxtClient()
    seen_proxies: list[dict[str, str]] = []

    def sync_call() -> str:
        seen_proxies.append(_proxy_snapshot(client.session))
        raise requests.exceptions.ProxyError("tunnel 407")

    proxy_target = ccxt_proxy_target(client)
    proxy_lock = threading.RLock()
    with pytest.raises(requests.exceptions.ProxyError, match="tunnel 407"):
        route_kraken_rest_sync_call(
            exchange="kraken",
            operation="fetch_balance",
            kind="private_idempotent_read",
            target=proxy_target,
            proxy_lock=proxy_lock,
            sync_call=sync_call,
        )

    assert seen_proxies == [{}]
    assert recorded_quarantines == []
    assert all(not route.quarantined for route in pool.status_snapshot().routes)


def test_private_idempotent_read_presend_error_without_pool_has_no_fallback() -> None:
    """Spec — private read fallback is not invented when no pool is configured.

    Given: the egress pool singleton is absent,
    When: a private read raises a pre-send connect error,
    Then: the original direct failure is re-raised after a single attempt.
    """
    client = _FakeCcxtClient()
    seen_proxies: list[dict[str, str]] = []

    def sync_call() -> str:
        seen_proxies.append(_proxy_snapshot(client.session))
        raise _wrapped_presend_error()

    proxy_target = ccxt_proxy_target(client)
    proxy_lock = threading.RLock()
    with pytest.raises(RuntimeError, match="sdk wrapper"):
        route_kraken_rest_sync_call(
            exchange="kraken",
            operation="fetch_balance",
            kind="private_idempotent_read",
            target=proxy_target,
            proxy_lock=proxy_lock,
            sync_call=sync_call,
        )

    assert seen_proxies == [{}]


def test_private_mutation_presend_error_is_not_retried_or_rerouted() -> None:
    """Spec — private mutations do not use fallback even for pre-send errors.

    Given: PL is configured as private fallback,
    When: a mutation raises a wrapped connect timeout,
    Then: the mutation is attempted once on direct and the error propagates.
    """
    configure_egress_pool(_private_fallback_config())
    client = _FakeCcxtClient()
    seen_proxies: list[dict[str, str]] = []

    def sync_call() -> str:
        seen_proxies.append(_proxy_snapshot(client.session))
        raise _wrapped_presend_error()

    proxy_target = ccxt_proxy_target(client)
    proxy_lock = threading.RLock()
    with pytest.raises(RuntimeError, match="sdk wrapper"):
        route_kraken_rest_sync_call(
            exchange="kraken",
            operation="create_order",
            kind="private_mutation",
            target=proxy_target,
            proxy_lock=proxy_lock,
            sync_call=sync_call,
        )

    assert seen_proxies == [{}]


def test_private_identity_mutation_preserves_no_retry_safety() -> None:
    """Spec — executor-scoped mutations remain direct single-attempt failures.

    Given: a private mutation runs under executor private identity,
    When: the mutation raises a pre-send connect error,
    Then: the error propagates after one direct attempt with no fallback.
    """
    configure_egress_pool(_private_fallback_config())
    client = _FakeCcxtClient()
    seen_identity: list[tuple[str, str, str]] = []
    seen_proxies: list[dict[str, str]] = []

    def sync_call() -> str:
        identity = current_egress_identity()
        assert identity is not None
        seen_identity.append((identity.exchange, identity.traffic_class, identity.owner))
        seen_proxies.append(_proxy_snapshot(client.session))
        raise _wrapped_presend_error()

    proxy_target = ccxt_proxy_target(client)
    proxy_lock = threading.RLock()
    with (
        egress_identity(
            exchange="kraken",
            traffic_class="private",
            owner="executor",
            operation="client_lifecycle",
        ),
        pytest.raises(RuntimeError, match="sdk wrapper"),
    ):
        route_kraken_rest_sync_call(
            exchange="kraken",
            operation="create_order",
            kind="private_mutation",
            target=proxy_target,
            proxy_lock=proxy_lock,
            sync_call=sync_call,
        )

    assert seen_identity == [("kraken", "private", "executor")]
    assert seen_proxies == [{}]


def test_private_mutation_ambiguous_connection_error_is_not_retried_or_rerouted() -> None:
    """Spec — ambiguous mutation network errors remain single-attempt direct failures.

    Given: a mutation raises a generic connection error,
    When: the helper routes it,
    Then: no PL fallback is attempted because the send may have happened.
    """
    configure_egress_pool(_private_fallback_config())
    client = _FakeCcxtClient()
    seen_proxies: list[dict[str, str]] = []

    def sync_call() -> str:
        seen_proxies.append(_proxy_snapshot(client.session))
        raise requests.exceptions.ConnectionError("connection reset after send")

    proxy_target = ccxt_proxy_target(client)
    proxy_lock = threading.RLock()
    with pytest.raises(requests.exceptions.ConnectionError):
        route_kraken_rest_sync_call(
            exchange="kraken",
            operation="cancel_order",
            kind="private_mutation",
            target=proxy_target,
            proxy_lock=proxy_lock,
            sync_call=sync_call,
        )

    assert seen_proxies == [{}]


def test_proxy_target_without_sdk_proxy_attr_restores_session_state() -> None:
    """Spec — clients without an SDK proxy attr still route through session state.

    Given: a target exposes only a requests session and a non-bool trust_env value,
    When: a public read is routed through the VPN,
    Then: session proxies are scoped and the original trust_env value is preserved.
    """
    configure_egress_pool(_private_fallback_config())
    client = _FakeCcxtClient()
    client.session.proxies.update({"http": "http://before"})
    object.__setattr__(client.session, "trust_env", "manual")
    target = RestProxyTarget(
        client=client,
        session_attr="session",
        proxy_attr=None,
        proxy_attr_shape="mapping",
    )
    seen_proxies: list[dict[str, str]] = []
    seen_trust_env: list[object] = []

    def sync_call() -> str:
        seen_proxies.append(_proxy_snapshot(client.session))
        seen_trust_env.append(getattr(client.session, "trust_env"))
        return "ok"

    result = route_kraken_rest_sync_call(
        exchange="kraken",
        operation="fetch_ticker",
        kind="public_read",
        target=target,
        proxy_lock=threading.RLock(),
        sync_call=sync_call,
    )

    assert result == "ok"
    assert seen_proxies == [{"http": "socks5h://ie:1081", "https": "socks5h://ie:1081"}]
    assert seen_trust_env == ["manual"]
    assert client.session.proxies == {"http": "http://before"}
    assert getattr(client.session, "trust_env") == "manual"


def test_proxy_target_with_non_mapping_session_proxies_uses_sdk_proxy_only() -> None:
    """Spec — malformed session proxy state cannot block SDK-level proxy scoping.

    Given: a client session exposes a non-mapping proxies attribute,
    When: a public read is routed through the VPN,
    Then: the SDK proxy attribute is scoped and restored without touching the session.
    """
    configure_egress_pool(_private_fallback_config())
    client = _FakeCcxtClient()
    object.__setattr__(client.session, "proxies", ())
    seen_sdk_proxies: list[dict[str, str]] = []
    seen_session_proxies: list[object] = []

    def sync_call() -> str:
        seen_sdk_proxies.append(dict(client.proxies))
        seen_session_proxies.append(getattr(client.session, "proxies"))
        return "ok"

    result = route_kraken_rest_sync_call(
        exchange="kraken",
        operation="fetch_ticker",
        kind="public_read",
        target=ccxt_proxy_target(client),
        proxy_lock=threading.RLock(),
        sync_call=sync_call,
    )

    assert result == "ok"
    assert seen_sdk_proxies == [{"http": "socks5h://ie:1081", "https": "socks5h://ie:1081"}]
    assert seen_session_proxies == [()]
    assert client.proxies == {}
    assert getattr(client.session, "proxies") == ()


def test_proxy_target_restores_absent_sdk_proxy_attribute() -> None:
    """Spec — routing does not leave new proxy attributes on SDK clients.

    Given: a client had no SDK-level proxy attribute before routing,
    When: a direct private mutation is scoped,
    Then: the temporary proxy attribute is removed after the call.
    """
    client = _FakeClientWithoutProxyAttribute()
    target = RestProxyTarget(
        client=client,
        session_attr="session",
        proxy_attr="proxies",
        proxy_attr_shape="mapping",
    )
    had_proxy_attr_during_call: list[bool] = []

    def sync_call() -> str:
        had_proxy_attr_during_call.append(hasattr(client, "proxies"))
        return "ok"

    result = route_kraken_rest_sync_call(
        exchange="kraken",
        operation="create_order",
        kind="private_mutation",
        target=target,
        proxy_lock=threading.RLock(),
        sync_call=sync_call,
    )

    assert result == "ok"
    assert had_proxy_attr_during_call == [True]
    assert not hasattr(client, "proxies")


def test_spot_sdk_proxy_target_scopes_url_proxy_and_session_proxy() -> None:
    """Spec — Spot SDK clients receive URL-shaped SDK proxy values.

    Given: the Spot SDK uses a private URL proxy field and requests session,
    When: a public REST read is routed through the VPN,
    Then: both proxy surfaces are set for the call and restored afterward.
    """
    configure_egress_pool(_private_fallback_config())
    client = _FakeSpotSdkClient()
    session = getattr(client, "_SpotClient__session")
    assert isinstance(session, requests.Session)
    seen_sdk_proxy: list[object] = []
    seen_session_proxies: list[dict[str, str]] = []

    def sync_call() -> str:
        seen_sdk_proxy.append(getattr(client, "_SpotClient__proxy"))
        seen_session_proxies.append(_proxy_snapshot(session))
        return "ok"

    result = route_kraken_rest_sync_call(
        exchange="kraken",
        operation="get_orders_info",
        kind="public_read",
        target=spot_sdk_proxy_target(client),
        proxy_lock=threading.RLock(),
        sync_call=sync_call,
    )

    assert result == "ok"
    assert seen_sdk_proxy == ["socks5h://ie:1081"]
    assert seen_session_proxies == [{"http": "socks5h://ie:1081", "https": "socks5h://ie:1081"}]
    assert getattr(client, "_SpotClient__proxy") is None
    assert session.proxies == {}


@dataclass(frozen=True)
class _SdkUser:
    """A client of the real SDK, and one request that it can make."""

    client: SpotUser | FuturesUser
    target: RestProxyTarget
    request: Callable[[], object]

    @property
    def session(self) -> object:
        """Return the session that the next request would use."""
        return getattr(self.client, self.target.session_attr)

    def let_session_age(self) -> None:
        """Make the session older than the SDK allows."""
        setattr(self.client, f"{self.target.session_attr}_start_time", 0.0)

    def route(self, kind: KrakenRestOperationKind, call: Callable[[], object]) -> None:
        """Send a call through the router."""
        route_kraken_rest_sync_call(
            exchange="kraken",
            operation="session_age",
            kind=kind,
            target=self.target,
            proxy_lock=threading.RLock(),
            sync_call=call,
        )


@pytest.fixture(params=["spot", "futures"])
def sdk_user(request: pytest.FixtureRequest) -> _SdkUser:
    """Create a client of each kind."""
    if request.param == "spot":
        spot = SpotUser("key", "c2VjcmV0")
        return _SdkUser(spot, spot_sdk_proxy_target(spot), spot.get_account_balance)
    futures = FuturesUser("key", "c2VjcmV0")
    return _SdkUser(futures, futures_sdk_proxy_target(futures), futures.get_wallets)


@pytest.fixture
def used_proxies(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, str]]:
    """Name a proxy in the environment, and collect the proxies that requests really use."""
    used: list[dict[str, str]] = []

    def answer(
        _adapter: HTTPAdapter, _request: requests.PreparedRequest, **options: object
    ) -> requests.Response:
        proxies = options["proxies"]
        assert isinstance(proxies, Mapping)
        used.append({str(scheme): str(url) for scheme, url in proxies.items()})
        response = requests.Response()
        response.status_code = 200
        response.headers["Content-Type"] = "application/json"
        response.raw = BytesIO(b'{"result": "success", "error": []}')
        return response

    monkeypatch.setattr(HTTPAdapter, "send", answer)
    monkeypatch.setenv("HTTPS_PROXY", "http://environment.invalid:3128")
    monkeypatch.delenv("NO_PROXY", raising=False)
    monkeypatch.delenv("no_proxy", raising=False)
    return used


_VPN_PROXIES = {"http": "socks5h://ie:1081", "https": "socks5h://ie:1081"}


@pytest.mark.parametrize(
    ("kind", "expected"), [("private_mutation", {}), ("public_read", _VPN_PROXIES)]
)
def test_old_sdk_session_is_replaced_before_the_route_is_set(
    sdk_user: _SdkUser,
    used_proxies: list[dict[str, str]],
    kind: KrakenRestOperationKind,
    expected: dict[str, str],
) -> None:
    """The SDK replaces an old session, and its first request still follows our route.

    Given: A proxy in the environment, and a session that is too old for the SDK.
    When: Two requests are routed.
    Then: Both follow the route, on the same new session.
    """
    configure_egress_pool(_private_fallback_config())
    first = sdk_user.session
    sdk_user.let_session_age()

    sdk_user.route(kind, sdk_user.request)
    second = sdk_user.session
    sdk_user.route(kind, sdk_user.request)

    assert used_proxies == [expected] * 2
    assert second is not first
    assert sdk_user.session is second


def test_sdk_session_that_gets_too_old_during_a_call_stays(
    sdk_user: _SdkUser, used_proxies: list[dict[str, str]]
) -> None:
    """A call with several requests keeps its route until it ends.

    Given: A proxy in the environment, and a call that reads two pages.
    When: The session becomes too old between the pages.
    Then: Both pages follow the route. The next call gets a new session.
    """

    def read_two_pages() -> None:
        sdk_user.request()
        sdk_user.let_session_age()
        sdk_user.request()

    first = sdk_user.session

    sdk_user.route("private_mutation", read_two_pages)
    assert sdk_user.session is first
    sdk_user.route("private_mutation", sdk_user.request)

    assert sdk_user.session is not first
    assert used_proxies == [{}] * 3


def test_sdk_sessions_are_replaced_again_after_a_failed_call(
    sdk_user: _SdkUser, used_proxies: list[dict[str, str]]
) -> None:
    """A call that raises doesn't keep its session for ever.

    Given: A proxy in the environment, and a call that raises.
    When: The session gets too old after that, and another call is routed.
    Then: The other call follows the route on a new session.
    """

    def fail() -> None:
        raise RuntimeError("no reply")

    first = sdk_user.session

    with pytest.raises(RuntimeError, match="no reply"):
        sdk_user.route("private_mutation", fail)
    sdk_user.let_session_age()
    sdk_user.route("private_mutation", sdk_user.request)

    assert sdk_user.session is not first
    assert used_proxies == [{}]


def test_proxy_target_without_requests_session_scopes_sdk_proxy_only() -> None:
    """Spec — missing requests session does not block SDK proxy scoping.

    Given: a client exposes an SDK proxy field but no requests session,
    When: a public REST read is routed through the VPN,
    Then: the SDK proxy is scoped and restored without session mutation.
    """
    configure_egress_pool(_private_fallback_config())
    client = _FakeClientWithoutRequestsSession()
    seen_sdk_proxies: list[dict[str, str]] = []

    def sync_call() -> str:
        seen_sdk_proxies.append(dict(client.proxies))
        return "ok"

    result = route_kraken_rest_sync_call(
        exchange="kraken",
        operation="fetch_ticker",
        kind="public_read",
        target=ccxt_proxy_target(client),
        proxy_lock=threading.RLock(),
        sync_call=sync_call,
    )

    assert result == "ok"
    assert seen_sdk_proxies == [{"http": "socks5h://ie:1081", "https": "socks5h://ie:1081"}]
    assert client.proxies == {}


@pytest.mark.asyncio
async def test_spot_public_get_ticker_routes_via_public_pool_vpn() -> None:
    """Spec — Spot public ticker REST uses the public VPN selector.

    Given: a Spot client with a synchronous CCXT ticker method,
    When: get_ticker is called,
    Then: the CCXT call runs through the IE public proxy.
    """
    configure_egress_pool(_private_fallback_config())
    client = KrakenExchangeClient()
    fake_ccxt = _FakeCcxtClient()
    seen_proxies: list[dict[str, str]] = []

    def fetch_ticker(symbol: str) -> dict[str, object]:
        seen_proxies.append(_proxy_snapshot(fake_ccxt.session))
        return {
            "symbol": symbol,
            "bid": 1.0,
            "ask": 2.0,
            "last": 1.5,
            "timestamp": 1_000.0,
        }

    fake_ccxt.fetch_ticker = MagicMock(side_effect=fetch_ticker)
    client._ccxt_client = fake_ccxt
    try:
        ticker = await client.get_ticker("BTC-USD")
    finally:
        client._shutdown_rest_pool()

    assert ticker.symbol == "BTC-USD"
    assert seen_proxies == [{"http": "socks5h://ie:1081", "https": "socks5h://ie:1081"}]
    fake_ccxt.fetch_ticker.assert_called_once_with("BTC/USD")


@pytest.mark.asyncio
async def test_spot_private_balance_read_uses_direct_then_pl_presend_fallback() -> None:
    """Spec — Spot private balance read gets one PL fallback after direct pre-send failure.

    Given: fetch_balance fails once with a wrapped connect timeout,
    When: get_balance is called,
    Then: it attempts direct first and PL second.
    """
    configure_egress_pool(_private_fallback_config())
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    fake_ccxt = _FakeCcxtClient()
    seen_proxies: list[dict[str, str]] = []

    def fetch_balance() -> dict[str, object]:
        seen_proxies.append(_proxy_snapshot(fake_ccxt.session))
        if len(seen_proxies) == 1:
            raise _wrapped_ccxt_presend_error()
        return {"USD": {"free": 1.0, "used": 2.0, "total": 3.0}}

    fake_ccxt.fetch_balance = MagicMock(side_effect=fetch_balance)
    client._ccxt_client = fake_ccxt
    try:
        balances = await client.get_balance("USD")
    finally:
        client._shutdown_rest_pool()

    assert balances == {"USD": AccountBalance(currency="USD", free=1.0, used=2.0, total=3.0)}
    assert seen_proxies == [
        {},
        {"http": "socks5h://pl:1084", "https": "socks5h://pl:1084"},
    ]
    assert fake_ccxt.fetch_balance.call_count == 2


@pytest.mark.asyncio
async def test_spot_order_mutation_network_error_attempts_once_direct() -> None:
    """Spec — Spot create_order never retries or reroutes mutation network errors.

    Given: create_order raises a CCXT network error with a pre-send cause,
    When: create_order is called,
    Then: the existing ambiguous-order path receives one direct attempt only.
    """
    configure_egress_pool(_private_fallback_config())
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    fake_ccxt = _FakeCcxtClient()
    seen_proxies: list[dict[str, str]] = []

    def create_order(*_args: object, **_kwargs: object) -> dict[str, object]:
        seen_proxies.append(_proxy_snapshot(fake_ccxt.session))
        raise _wrapped_ccxt_presend_error()

    fake_ccxt.create_order = MagicMock(side_effect=create_order)
    client._ccxt_client = fake_ccxt
    request = ExchangeOrderRequest(
        symbol="BTC-USD",
        side=OrderSideEnum.BUY,
        type=ExchangeOrderTypeEnum.MARKET,
        amount=0.1,
        client_order_id="client-safe-1",
    )
    try:
        with pytest.raises(AmbiguousOrderSubmitError):
            await client.create_order(request)
    finally:
        client._shutdown_rest_pool()

    assert seen_proxies == [{}]
    assert fake_ccxt.create_order.call_count == 1


@pytest.mark.asyncio
async def test_futures_public_get_ticker_routes_via_public_pool_vpn() -> None:
    """Spec — Futures public ticker REST uses the public VPN selector.

    Given: a Futures client with a synchronous CCXT ticker method,
    When: get_ticker is called,
    Then: the CCXT call runs through the IE public proxy.
    """
    configure_egress_pool(_private_fallback_config())
    client = KrakenFuturesExchangeClient(sandbox=True)
    fake_ccxt = _FakeCcxtClient()
    seen_proxies: list[dict[str, str]] = []

    def fetch_ticker(symbol: str) -> dict[str, object]:
        seen_proxies.append(_proxy_snapshot(fake_ccxt.session))
        return {"symbol": symbol, "bid": 1.0, "ask": 2.0, "last": 1.5, "timestamp": 1_000.0}

    fake_ccxt.fetch_ticker = MagicMock(side_effect=fetch_ticker)
    client._ccxt_client = fake_ccxt
    try:
        ticker = await client.get_ticker("PF_XBTUSD")
    finally:
        client._shutdown_rest_pool()

    assert ticker.symbol == "PF_XBTUSD"
    assert seen_proxies == [{"http": "socks5h://ie:1081", "https": "socks5h://ie:1081"}]
    fake_ccxt.fetch_ticker.assert_called_once_with("PF_XBTUSD")


@pytest.mark.asyncio
async def test_futures_order_mutation_network_error_attempts_once_direct(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Spec — Futures create_order never retries or reroutes mutation network errors.

    Given: the native Futures trade client raises a transport error,
    When: create_order is called,
    Then: the existing ambiguous-order path receives one direct attempt only.
    """
    configure_egress_pool(_private_fallback_config())
    client = KrakenFuturesExchangeClient(
        sandbox=True,
        api_key="key",
        api_secret="secret",
    )
    trade_client = _FakeFuturesTradeClient()
    session = getattr(trade_client, "_FuturesClient__session")
    assert isinstance(session, requests.Session)
    seen_proxies: list[dict[str, str]] = []

    def create_order(**_kwargs: object) -> dict[str, object]:
        seen_proxies.append(_proxy_snapshot(session))
        raise requests.exceptions.ConnectionError("connection reset after send")

    trade_client.create_order = MagicMock(side_effect=create_order)
    client._trade_client = trade_client
    monkeypatch.setattr(
        futures_module,
        "native_to_kraken_futures_ws",
        lambda _symbol: "PF_XBTUSD",
    )
    request = ExchangeOrderRequest(
        symbol="BTC-USD-PERP",
        side=OrderSideEnum.BUY,
        type=ExchangeOrderTypeEnum.MARKET,
        amount=1.0,
        client_order_id="client-safe-fut-1",
    )
    try:
        with pytest.raises(AmbiguousOrderSubmitError):
            await client.create_order(request)
    finally:
        client._shutdown_rest_pool()

    assert seen_proxies == [{}]
    assert trade_client.create_order.call_count == 1
