"""snapper-egress sidecar orchestrator.

Ties together the per-tunnel pieces:

* ``Socks5Server`` — per-tunnel listener bound to the WG IP.
* ``wg_control.check_kernel_wireguard`` (runtime probe when
  tunnels are declared) and ``wg_control.bring_up`` / ``bring_down``
  (per-tunnel WireGuard interface + source-based routing).
* ``load_declared_tunnels(service)`` (settings → validated
  descriptors + decrypted keys).

The orchestrator exposes these HTTP endpoints on port 8081 for
operator + Compose healthcheck observability:

* ``GET /ready``   — 200 once bootstrap completes (Compose
  depends_on:service_healthy targets this; one failed tunnel must
  NOT block snapper-api startup).
* ``GET /tunnels`` — JSON ``{tunnel_id: {status, reason}}`` for the
  operator dashboard.
* ``GET /ready-public`` — 200 when a running tunnel's SOCKS port matches
  exactly one enabled public route and that peer has a recent handshake.
* ``GET /readyz``  — 200 only when EVERY declared tunnel is up; 503
  with a ``failed`` array otherwise. Available for stricter Compose
  configs that prefer hard-fail semantics.

Bootstrap order is fixed (settings load → optional kernel probe →
per-tunnel bring-up → start listeners → expose HTTP → wait for
signal). Per-tunnel failures are recorded in the tunnel state map
and surfaced on ``/tunnels``; they do NOT crash the orchestrator.
"""

import asyncio
import signal
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from dataclasses import field
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from types import MappingProxyType
from typing import Final

import zmq.asyncio
from aiohttp import web
from loguru import logger

from snapper.application.services.settings import SettingsService
from snapper.infrastructure.network import wg_control
from snapper.infrastructure.network.egress_models import RouteConfig
from snapper.infrastructure.network.egress_pool import _extract_proxy_host
from snapper.infrastructure.network.egress_pool import _extract_proxy_port
from snapper.infrastructure.network.egress_pool import load_egress_pool_config
from snapper.infrastructure.network.egress_transfer_observability import EgressTransferPublisher
from snapper.infrastructure.network.egress_transfer_stats import EgressTransferSampler
from snapper.infrastructure.network.egress_transfer_stats import EgressTransferTunnel
from snapper.infrastructure.network.egress_transfer_stats import read_wg_transfer_counters
from snapper.infrastructure.network.egress_tunnel_models import LoadedTunnel
from snapper.infrastructure.network.egress_tunnel_models import LoadResult
from snapper.infrastructure.network.egress_tunnel_models import TunnelLoadFailure
from snapper.infrastructure.network.egress_tunnel_models import load_declared_tunnels
from snapper.infrastructure.network.socks5_server import Socks5Server
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import build_audit_publisher
from snapper.messaging.infrastructure.publisher import shutdown_audit_publisher

_HEALTHCHECK_PORT: Final[int] = 8081
"""Port the orchestrator binds its readiness and tunnel status endpoints to."""

_HEALTHCHECK_HOST: Final[str] = "0.0.0.0"
"""Host the healthcheck app binds to.

Default is the Docker private network only (snapper-egress runs with
no host port mapping); Compose's healthcheck reaches it via the
in-network DNS.
"""

_STATE_KEY: Final[web.AppKey[_SidecarState]] = web.AppKey("snapper_egress_state")
"""Typed aiohttp app key for the orchestrator state.

The newer aiohttp ``web.AppKey`` API replaces string-keyed app
dictionaries with typed keys. Using it eliminates the
``NotAppKeyWarning`` and gives the handlers strict typing on
``request.app[_STATE_KEY]`` without an ``isinstance`` cast.
"""

_MIN_TRANSFER_INTERVAL_SECONDS: Final[float] = 0.001
"""Minimum transfer sample cadence in seconds."""


_PUBLIC_HANDSHAKE_MAX_AGE = timedelta(seconds=180)
"""Exclusive upper bound for a public WireGuard handshake age.

A handshake is fresh only while its age is strictly below this limit.
An age of exactly 180 seconds is not fresh.
"""

_NO_AMBIGUOUS_PORTS: Mapping[int, tuple[str, ...]] = MappingProxyType(dict[int, tuple[str, ...]]())
"""Ambiguous-port map used when no pool routes share a SOCKS port."""


@dataclass(frozen=True)
class _PublicSocksJoin:
    """SOCKS-port join from tunnel listeners to enabled public pool routes.

    A port is admitted when exactly one pool route claims it and that route
    is an enabled SOCKS5 route other than the private fallback. Ports claimed
    by two or more routes are ambiguous and are never admitted. Descriptor
    ids are not a join key. Production tunnel ids and pool route ids differ,
    and the health snapshot joins transfer samples by unambiguous SOCKS port.
    """

    admitted_ports: frozenset[int] = frozenset()
    ambiguous_ports: Mapping[int, tuple[str, ...]] = _NO_AMBIGUOUS_PORTS


@dataclass
class _RunningTunnel:
    """Per-tunnel bookkeeping for tunnels that came up cleanly."""

    loaded: LoadedTunnel
    server: Socks5Server
    tunnel_index: int


@dataclass
class _FailedTunnel:
    """Per-tunnel bookkeeping for tunnels that failed to start."""

    tunnel_id: str
    reason: str


@dataclass
class _SidecarState:
    """Mutable bookkeeping passed to the HTTP handlers.

    The orchestrator builds this once at startup and never reassigns
    its fields — handlers read it and produce JSON responses. The
    dataclass is mutable so the orchestrator can append to the
    lists during bootstrap; once the entrypoint stops accepting new
    work the lists become effectively read-only.
    """

    running: list[_RunningTunnel] = field(default_factory=list)
    failed: list[_FailedTunnel] = field(default_factory=list)
    public_socks_join: _PublicSocksJoin = field(default_factory=_PublicSocksJoin)


@dataclass
class _TransferPublisherResources:
    """Transfer publisher plus the ZMQ resources it owns."""

    transfer_publisher: EgressTransferPublisher
    publisher: MessagePublisher
    context: zmq.asyncio.Context


async def run_sidecar(
    settings_service: SettingsService,
    *,
    shutdown_event: asyncio.Event | None = None,
    healthcheck_port: int = _HEALTHCHECK_PORT,
    healthcheck_host: str = _HEALTHCHECK_HOST,
    zmq_broker_xsub: str | None = None,
    heartbeat_interval_ms: int = 1000,
) -> int:
    """Run the snapper-egress orchestrator until shutdown_event fires.

    Bootstrap:

    1. ``load_declared_tunnels(settings_service)`` enumerates
       declared tunnels + decrypts their keys. If at least one tunnel
       loads, the kernel WireGuard probe runs in a dedicated worker
       thread before the first bring-up. Empty default deployments skip
       the probe so CI and local smoke tests can expose ``/ready``
       without host WireGuard.
    2. For each successfully loaded tunnel (sorted by id):
         * ``wg_control.bring_up(...)`` — create wg interface,
           configure peer, source-based route.
         * ``Socks5Server.start()`` — bind on the Docker network.
       Per-tunnel failures are caught and turned into ``_FailedTunnel``
       entries on the shared state so the orchestrator stays alive.
    3. Start aiohttp app exposing /ready, /ready-public, /tunnels, /readyz.
    4. Wait for ``shutdown_event`` (set by the SIGTERM/SIGINT
       handlers wired in ``snapper.egress.__main__``).
    5. Reverse the bring-up: stop each Socks5Server, then bring
       down each WG interface.

    Args:
        settings_service: Initialised SettingsService with its cache
            populated. The caller is responsible for ``await
            service.initialize()`` first.
        shutdown_event: Optional event the caller sets to trigger
            graceful shutdown. Defaults to a fresh event the caller
            never sets, which means ``run_sidecar`` runs forever
            (used by the production entrypoint where a signal
            handler sets the event).
        healthcheck_port: Override the default port. Tests use ``0``
            to ask the kernel for any free port; production keeps
            ``8081``.
        healthcheck_host: Override the default host. Tests use
            ``127.0.0.1``; production stays on ``0.0.0.0`` so any
            container on the Docker network can reach it.
        zmq_broker_xsub: Optional broker XSUB endpoint used only for
            publishing sidecar transfer samples.
        heartbeat_interval_ms: Heartbeat cadence in milliseconds, reused
            for transfer sampling.

    Returns:
        ``0`` for a clean shutdown. A non-zero return is reserved
        for future fail-closed configurations.
    """
    state = _SidecarState(public_socks_join=_public_socks_join(settings_service))
    load_result = await _load_declared_tunnels_after_kernel_probe(settings_service)
    runner: web.AppRunner | None = None
    transfer_resources: _TransferPublisherResources | None = None
    try:
        await _bring_up_tunnels(load_result, state)
        transfer_resources = _start_transfer_publisher(
            state=state,
            zmq_broker_xsub=zmq_broker_xsub,
            interval_seconds=_egress_transfer_interval_seconds(heartbeat_interval_ms),
        )
        runner = await _start_healthcheck_app(state, healthcheck_host, healthcheck_port)
        await (shutdown_event or asyncio.Event()).wait()
    finally:
        if transfer_resources is not None:
            await _stop_transfer_publisher(transfer_resources)
        if runner is not None:
            await runner.cleanup()
        await _shutdown_tunnels(state)
    return 0


def _effective_pool_routes(routes: list[RouteConfig]) -> tuple[RouteConfig, ...]:
    """Keep the last row for each route id, matching ``EgressPool``.

    ``EgressPool`` builds ``route.id`` to state with a dict comprehension,
    so a later row replaces an earlier row with the same id before enabled
    state is read.

    Args:
        routes: Declared pool routes in setting order.

    Returns:
        One route per id, in first-seen order, using each id's last row.
    """
    by_id: dict[str, RouteConfig] = {}
    for route in routes:
        by_id[route.id] = route
    return tuple(by_id.values())


def _usable_socks_port(route: RouteConfig) -> int | None:
    """Return the listen port when the pool would keep the proxy URL.

    This mirrors the static half of SOCKS preflight: a route is unusable
    unless it is SOCKS5 and its proxy URL has both a host and a port. A
    hostless URL such as ``socks5h://:1081`` is auto-disabled by the pool.

    Args:
        route: One effective pool route.

    Returns:
        The listen port, or None when the pool would reject the URL.
    """
    if route.kind != "socks5":
        return None
    proxy_url = route.proxy_url
    if proxy_url is None:
        return None
    if _extract_proxy_host(proxy_url) is None:
        return None
    return _extract_proxy_port(proxy_url)


def _is_enabled_public_route(route: RouteConfig, private_fallback_route_id: str | None) -> bool:
    """Return whether one route may admit its SOCKS port.

    Args:
        route: Pool route being indexed.
        private_fallback_route_id: Route reserved for private traffic, if set.

    Returns:
        True when the route is enabled and is not the private fallback.
        The caller still requires the port to belong to exactly one route.
    """
    return route.enabled and route.id != private_fallback_route_id


def _public_socks_join(settings_service: SettingsService) -> _PublicSocksJoin:
    """Index pool routes by SOCKS port for public tunnel readiness.

    Rows are resolved like ``EgressPool``: the last row for an id wins,
    before enabled state is considered. A port is admitted only when exactly
    one resolved route has a host and port the pool would keep, and that
    route is an enabled public SOCKS route. Two such routes that share a
    port make it ambiguous. A disabled pool or a missing configuration
    admits nothing.

    Args:
        settings_service: Service holding the cached ``egress_pool`` setting.

    Returns:
        Admitted ports and ambiguous port claims. The claims name route ids
        and ports only.
    """
    config = load_egress_pool_config(settings_service)
    if config is None or not config.enabled:
        return _PublicSocksJoin()
    claims: dict[int, list[str]] = {}
    eligible: set[int] = set()
    for route in _effective_pool_routes(config.routes):
        port = _usable_socks_port(route)
        if port is None:
            continue
        claims.setdefault(port, []).append(route.id)
        if _is_enabled_public_route(route, config.private_fallback_route_id):
            eligible.add(port)
    admitted: set[int] = set()
    ambiguous: dict[int, tuple[str, ...]] = {}
    for port, route_ids in claims.items():
        if len(route_ids) != 1:
            ambiguous[port] = tuple(route_ids)
            continue
        if port in eligible:
            admitted.add(port)
    return _PublicSocksJoin(
        admitted_ports=frozenset(admitted),
        ambiguous_ports=MappingProxyType(ambiguous),
    )


_FAILURE_DETAIL_MAX_CHARS: Final[int] = 160
"""Maximum exception text stored or logged after secret redaction."""


def _loaded_secrets(loaded: LoadedTunnel) -> tuple[str, ...]:
    """Return key material that must not be written to a log or status line.

    Args:
        loaded: Tunnel whose secrets are in memory for bring-up.

    Returns:
        The private key, plus the preshared key when one is configured.
    """
    if loaded.preshared_key is None:
        return (loaded.private_key,)
    return (loaded.private_key, loaded.preshared_key)


def _state_secrets(state: _SidecarState) -> tuple[str, ...]:
    """Return key material held by tunnels the sidecar has already brought up.

    Args:
        state: Orchestrator state that may contain loaded tunnels.

    Returns:
        Private and preshared keys from every running tunnel.
    """
    secrets: list[str] = []
    for running in state.running:
        secrets.extend(_loaded_secrets(running.loaded))
    return tuple(secrets)


def _sanitized_failure_detail(exc: BaseException, secrets: tuple[str, ...]) -> str:
    """Return an exception type and a redacted one-line message.

    ``wg set`` and subprocess stderr can echo a private key. The text is
    redacted before it is truncated so a cutoff cannot leave a key prefix
    in the retained slice.

    Args:
        exc: Failure being recorded.
        secrets: Values replaced with ``[redacted]`` before truncation.

    Returns:
        ``TypeName: message`` no longer than the type prefix plus
        ``_FAILURE_DETAIL_MAX_CHARS``.
    """
    text = " ".join(str(exc).split())
    for secret in sorted(secrets, key=len, reverse=True):
        text = text.replace(secret, "[redacted]")
    if len(text) > _FAILURE_DETAIL_MAX_CHARS:
        text = text[:_FAILURE_DETAIL_MAX_CHARS]
    return f"{type(exc).__name__}: {text}"


def _log_sidecar_failure(
    message: str,
    *identifiers: str | int,
    exc: BaseException,
    secrets: tuple[str, ...] = (),
) -> str:
    """Log a sidecar failure without attaching the active exception.

    Loguru ``diagnose`` prints locals from every traceback frame, including
    WireGuard private keys held by the handler or its caller. The exception
    is not attached, so a sink with ``diagnose`` and ``backtrace`` enabled
    cannot dump those frames. ``message`` must end with a placeholder for
    the sanitized detail.

    Args:
        message: Loguru format string naming only non-secret identifiers.
        identifiers: Tunnel id, interface, or port values for ``message``.
        exc: Caught exception. Its text is redacted before logging.
        secrets: Key material stripped from the exception text.

    Returns:
        The same sanitized detail that was logged, for a status reason.
    """
    detail = _sanitized_failure_detail(exc, secrets)
    logger.opt(exception=False).error(message, *identifiers, detail)
    return detail


def _egress_transfer_interval_seconds(heartbeat_interval_ms: int) -> float:
    """Return the transfer publish cadence in seconds."""
    return max(heartbeat_interval_ms / 1000, _MIN_TRANSFER_INTERVAL_SECONDS)


def _start_transfer_publisher(
    *,
    state: _SidecarState,
    zmq_broker_xsub: str | None,
    interval_seconds: float,
) -> _TransferPublisherResources | None:
    """Start sidecar transfer publishing when tunnels and broker exist."""
    if not zmq_broker_xsub or not state.running:
        return None
    publisher: MessagePublisher | None = None
    context: zmq.asyncio.Context | None = None
    try:
        built_publisher, built_context = build_audit_publisher(zmq_broker_xsub)
        publisher = built_publisher
        context = built_context
        tunnels = [
            EgressTransferTunnel(
                interface=running.loaded.descriptor.interface,
                socks5_listen_port=running.loaded.descriptor.socks5_listen_port,
            )
            for running in state.running
        ]
        sampler = EgressTransferSampler(tunnels=tunnels)
        transfer_publisher = EgressTransferPublisher(
            sampler=sampler,
            publisher=publisher,
            interval_seconds=interval_seconds,
        )
        transfer_publisher.start()
        logger.info(
            "sidecar: transfer publisher started for {} tunnel(s)",
            len(tunnels),
        )
        return _TransferPublisherResources(
            transfer_publisher=transfer_publisher,
            publisher=built_publisher,
            context=built_context,
        )
    except Exception as exc:
        _log_sidecar_failure(
            "sidecar: transfer publisher startup failed: {}",
            exc=exc,
            secrets=_state_secrets(state),
        )
        shutdown_audit_publisher(publisher, context)
        return None


async def _stop_transfer_publisher(resources: _TransferPublisherResources) -> None:
    """Stop transfer publishing and close its PUB socket resources."""
    await resources.transfer_publisher.stop()
    shutdown_audit_publisher(resources.publisher, resources.context)


async def _load_declared_tunnels_after_kernel_probe(
    settings_service: SettingsService,
) -> LoadResult:
    """Load declared tunnels and gate real tunnel bring-up on the WG probe.

    Empty/default deployments have no kernel work to do, so they do
    not need WireGuard support just to make ``/ready`` available for
    Docker smoke tests. When at least one tunnel loads, the probe runs
    in a worker thread because pyroute2 0.9.x cannot safely construct
    ``IPRoute`` inside the active asyncio event-loop thread.
    """
    load_result = await load_declared_tunnels(settings_service)
    if not load_result.tunnels:
        return load_result
    failure_reason = await _probe_kernel_wireguard_for_loaded_tunnels()
    if failure_reason is None:
        return load_result
    probe_failures = [
        TunnelLoadFailure(tunnel_id=loaded.descriptor.id, reason=failure_reason)
        for loaded in load_result.tunnels
    ]
    return LoadResult(tunnels=[], failures=[*load_result.failures, *probe_failures])


async def _probe_kernel_wireguard_for_loaded_tunnels() -> str | None:
    """Return a failure reason when the active kernel WireGuard probe fails."""
    try:
        loop = asyncio.get_running_loop()
        with ThreadPoolExecutor(
            max_workers=1,
            thread_name_prefix="snapper-egress-wg-probe",
        ) as executor:
            failure_reason = await loop.run_in_executor(
                executor,
                wg_control.check_kernel_wireguard,
            )
    except Exception as exc:
        detail = _log_sidecar_failure(
            "sidecar: kernel WireGuard probe failed before tunnel bring-up: {}",
            exc=exc,
        )
        return f"kernel_probe: {detail}"
    if failure_reason is not None:
        logger.error(
            "sidecar: kernel WireGuard probe failed before tunnel bring-up: {}",
            failure_reason,
        )
        return f"kernel_probe: {failure_reason}"
    return None


async def _bring_up_tunnels(load_result: LoadResult, state: _SidecarState) -> None:
    """Bring up each loaded tunnel and record the outcome on ``state``.

    Each tunnel that survives the descriptor/key load is run through
    ``wg_control.bring_up`` and a matching ``Socks5Server``. Any
    exception (kernel error, port already in use, etc.) gets
    converted to a ``_FailedTunnel`` entry — the orchestrator does
    NOT abort, the operator sees the failure on ``/tunnels``.
    """
    for failure in load_result.failures:
        state.failed.append(_FailedTunnel(tunnel_id=failure.tunnel_id, reason=failure.reason))
    for index, loaded in enumerate(load_result.tunnels):
        await _bring_up_one(loaded, index, state)


async def _bring_up_one(loaded: LoadedTunnel, index: int, state: _SidecarState) -> None:
    """Bring up one tunnel — best-effort, all exceptions captured.

    The two-step bring-up (WG interface + SOCKS5 listener) is atomic
    from the operator's perspective: if the SOCKS5 listener fails to
    start we tear down the WG interface so the state is clean for
    the next sidecar restart.
    """
    descriptor = loaded.descriptor
    try:
        await wg_control.bring_up(
            interface=descriptor.interface,
            address=descriptor.address,
            prefix_length=descriptor.prefix_length,
            private_key=loaded.private_key,
            peer_pubkey=descriptor.peer_pubkey,
            peer_endpoint=descriptor.peer_endpoint,
            tunnel_index=index,
            preshared_key=loaded.preshared_key,
            allowed_ips=descriptor.allowed_ips,
        )
    except Exception as exc:
        detail = _log_sidecar_failure(
            "sidecar: tunnel {} interface {} port {} WG bring-up failed: {}",
            descriptor.id,
            descriptor.interface,
            descriptor.socks5_listen_port,
            exc=exc,
            secrets=_loaded_secrets(loaded),
        )
        state.failed.append(_FailedTunnel(tunnel_id=descriptor.id, reason=f"bring_up: {detail}"))
        return
    server = Socks5Server(
        bind_addr=descriptor.address,
        listen_port=descriptor.socks5_listen_port,
    )
    try:
        await server.start()
    except Exception as exc:
        detail = _log_sidecar_failure(
            "sidecar: tunnel {} interface {} port {} SOCKS5 listener failed to start: {}",
            descriptor.id,
            descriptor.interface,
            descriptor.socks5_listen_port,
            exc=exc,
            secrets=_loaded_secrets(loaded),
        )
        await _bring_down_safe(
            descriptor.interface,
            index,
            secrets=_loaded_secrets(loaded),
        )
        state.failed.append(
            _FailedTunnel(tunnel_id=descriptor.id, reason=f"socks5_start: {detail}"),
        )
        return
    state.running.append(_RunningTunnel(loaded=loaded, server=server, tunnel_index=index))
    logger.info(
        "sidecar: tunnel {} up — bound {}:{}",
        descriptor.id,
        descriptor.address,
        descriptor.socks5_listen_port,
    )


async def _shutdown_tunnels(state: _SidecarState) -> None:
    """Reverse the bring-up: stop listeners, then tear down WG interfaces."""
    for running in reversed(state.running):
        await _stop_server_safe(running)
        await _bring_down_safe(
            running.loaded.descriptor.interface,
            running.tunnel_index,
            secrets=_loaded_secrets(running.loaded),
        )


async def _stop_server_safe(running: _RunningTunnel) -> None:
    """Stop a Socks5Server — log + swallow exceptions during shutdown."""
    try:
        await running.server.stop()
    except Exception as exc:
        descriptor = running.loaded.descriptor
        _log_sidecar_failure(
            "sidecar: tunnel {} interface {} port {} server stop raised: {}",
            descriptor.id,
            descriptor.interface,
            descriptor.socks5_listen_port,
            exc=exc,
            secrets=_loaded_secrets(running.loaded),
        )


async def _bring_down_safe(
    interface: str,
    tunnel_index: int,
    *,
    secrets: tuple[str, ...] = (),
) -> None:
    """Bring a WG interface down — log + swallow exceptions during shutdown.

    Args:
        interface: WireGuard interface name.
        tunnel_index: Stable index passed to ``wg_control.bring_down``.
        secrets: Key material to strip from the exception text. Callers
            that still hold a loaded tunnel pass it so a stderr dump cannot
            keep the private key.
    """
    try:
        await wg_control.bring_down(interface=interface, tunnel_index=tunnel_index)
    except Exception as exc:
        _log_sidecar_failure(
            "sidecar: tunnel interface {} bring_down raised: {}",
            interface,
            exc=exc,
            secrets=secrets,
        )


async def _start_healthcheck_app(
    state: _SidecarState,
    host: str,
    port: int,
) -> web.AppRunner:
    """Start the aiohttp app with readiness and tunnel status routes.

    Returns the ``AppRunner`` so the caller can ``await
    runner.cleanup()`` on shutdown.
    """
    app = web.Application()
    app.router.add_get("/ready", _handle_ready)
    app.router.add_get("/ready-public", _handle_ready_public)
    app.router.add_get("/tunnels", _handle_tunnels)
    app.router.add_get("/readyz", _handle_readyz)
    app[_STATE_KEY] = state
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, host=host, port=port)
    try:
        await site.start()
    except BaseException:
        await runner.cleanup()
        raise
    logger.info("sidecar: healthcheck app listening on {}:{}", host, port)
    return runner


async def _handle_ready(request: web.Request) -> web.Response:
    """``/ready`` — 200 always once bootstrap completes.

    Compose's depends_on:service_healthy targets this endpoint so
    snapper-api can start when the sidecar container is alive,
    regardless of whether a single tunnel failed.
    """
    await asyncio.sleep(0)
    state = request.app[_STATE_KEY]
    return web.json_response(
        {
            "ready": True,
            "running_tunnels": [r.loaded.descriptor.id for r in state.running],
            "failed_tunnels": [f.tunnel_id for f in state.failed],
        },
        status=200,
    )


def _handshake_age_is_fresh(handshake_at: datetime, now: datetime) -> bool:
    """Return whether one handshake is strictly younger than the public limit.

    Args:
        handshake_at: Latest WireGuard handshake timestamp.
        now: Instant captured once for every tunnel in the request.

    Returns:
        True when ``now - handshake_at`` is strictly below
        ``_PUBLIC_HANDSHAKE_MAX_AGE``. An age of exactly 180 seconds is stale.
    """
    return now - handshake_at < _PUBLIC_HANDSHAKE_MAX_AGE


def _is_public_ready_candidate(running: _RunningTunnel, join: _PublicSocksJoin) -> bool:
    """Return whether a running tunnel may satisfy public readiness.

    The tunnel's SOCKS listen port must equal the proxy port of exactly one
    enabled public SOCKS route, and its listener must be running. An
    ambiguous port is logged and rejected. Matching the descriptor id to a
    pool route id is not enough.

    Args:
        running: A tunnel the sidecar brought up.
        join: Startup port join for the egress pool.

    Returns:
        True when the listener is up and its port is an unambiguous public
        SOCKS route.
    """
    descriptor = running.loaded.descriptor
    ambiguous = join.ambiguous_ports.get(descriptor.socks5_listen_port)
    if ambiguous is not None:
        logger.warning(
            "sidecar: tunnel {} interface {} port {} matches multiple pool routes: {}",
            descriptor.id,
            descriptor.interface,
            descriptor.socks5_listen_port,
            ",".join(ambiguous),
        )
        return False
    if not running.server.is_running():
        return False
    return descriptor.socks5_listen_port in join.admitted_ports


async def _handle_ready_public(request: web.Request) -> web.Response:
    """Report one public SOCKS listener with a recent WireGuard handshake.

    A running tunnel qualifies when its ``socks5_listen_port`` equals the
    proxy port of exactly one enabled public SOCKS route and that peer's
    handshake age is strictly below ``_PUBLIC_HANDSHAKE_MAX_AGE``. One
    ``now`` is captured for every tunnel. Pool route ids are not compared
    to descriptor ids. One tunnel that has never handshaked does not block
    another fresh public tunnel.

    Args:
        request: The incoming ``/ready-public`` request.

    Returns:
        HTTP 200 with the qualifying descriptor id, or HTTP 503 when no
        running public tunnel has a fresh handshake.
    """
    state = request.app[_STATE_KEY]
    now = datetime.now(UTC)
    for running in state.running:
        if not _is_public_ready_candidate(running, state.public_socks_join):
            continue
        descriptor = running.loaded.descriptor
        try:
            counters = await asyncio.to_thread(read_wg_transfer_counters, descriptor.interface)
        except OSError:
            logger.warning("sidecar: could not read public handshake for {}", descriptor.id)
            continue
        handshake = counters.latest_handshake_at if counters is not None else None
        if handshake is not None and _handshake_age_is_fresh(handshake, now):
            return web.json_response({"ready": True, "tunnel_id": descriptor.id})
    return web.json_response({"ready": False}, status=503)


async def _handle_tunnels(request: web.Request) -> web.Response:
    """``/tunnels`` — JSON status per declared tunnel.

    For operator dashboards. Returns 200 unconditionally; the
    operator interprets the per-tunnel statuses.
    """
    await asyncio.sleep(0)
    state = request.app[_STATE_KEY]
    payload: dict[str, dict[str, str | None]] = {}
    for running in state.running:
        payload[running.loaded.descriptor.id] = {
            "status": "up",
            "reason": None,
        }
    for failed in state.failed:
        payload[failed.tunnel_id] = {
            "status": "failed",
            "reason": failed.reason,
        }
    return web.json_response(payload, status=200)


async def _handle_readyz(request: web.Request) -> web.Response:
    """``/readyz`` — strict all-up endpoint.

    Returns 200 only when EVERY declared tunnel is running with no
    failures. 503 with a ``failed`` array otherwise. NOT what
    Compose's default healthcheck targets — provided for operators
    who want hard-fail semantics on their Compose configuration.
    """
    await asyncio.sleep(0)
    state = request.app[_STATE_KEY]
    if state.failed:
        return web.json_response(
            {
                "ready": False,
                "failed": [{"tunnel_id": f.tunnel_id, "reason": f.reason} for f in state.failed],
            },
            status=503,
        )
    return web.json_response({"ready": True}, status=200)


def install_signal_handlers(loop: asyncio.AbstractEventLoop, shutdown_event: asyncio.Event) -> None:
    """Wire SIGTERM + SIGINT to set ``shutdown_event``.

    ``loop.add_signal_handler`` is the only safe way to trigger an
    asyncio event from a signal context — direct ``signal.signal``
    callbacks cannot touch asyncio primitives.

    Args:
        loop: The running event loop.
        shutdown_event: The event that should be set when a signal
            arrives. The orchestrator awaits this event in its main
            loop.
    """
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, shutdown_event.set)
