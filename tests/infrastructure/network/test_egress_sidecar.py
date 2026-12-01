"""Unit tests for the snapper-egress orchestrator.

These tests verify the bootstrap order, per-tunnel best-effort
bring-up, healthcheck endpoint contracts, and the SIGTERM-driven
shutdown sequence. Heavy use of monkeypatching keeps the suite
hermetic — no real kernel WG calls, no real SOCKS5 listeners, no
real ip routes.
"""

import asyncio
import json
import signal
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from subprocess import CalledProcessError
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from aiohttp import web
from loguru import logger
from yarl import URL

from snapper.infrastructure.network import egress_sidecar
from snapper.infrastructure.network.egress_models import RouteConfig
from snapper.infrastructure.network.egress_sidecar import _bring_down_safe
from snapper.infrastructure.network.egress_sidecar import _bring_up_one
from snapper.infrastructure.network.egress_sidecar import _bring_up_tunnels
from snapper.infrastructure.network.egress_sidecar import _egress_transfer_interval_seconds
from snapper.infrastructure.network.egress_sidecar import _FailedTunnel
from snapper.infrastructure.network.egress_sidecar import _handle_ready
from snapper.infrastructure.network.egress_sidecar import _handle_readyz
from snapper.infrastructure.network.egress_sidecar import _handle_tunnels
from snapper.infrastructure.network.egress_sidecar import _RunningTunnel
from snapper.infrastructure.network.egress_sidecar import _shutdown_tunnels
from snapper.infrastructure.network.egress_sidecar import _SidecarState
from snapper.infrastructure.network.egress_sidecar import _start_transfer_publisher
from snapper.infrastructure.network.egress_sidecar import _stop_server_safe
from snapper.infrastructure.network.egress_sidecar import _stop_transfer_publisher
from snapper.infrastructure.network.egress_sidecar import install_signal_handlers
from snapper.infrastructure.network.egress_sidecar import run_sidecar
from snapper.infrastructure.network.egress_transfer_stats import WireGuardTransferCounters
from snapper.infrastructure.network.egress_tunnel_models import LoadedTunnel
from snapper.infrastructure.network.egress_tunnel_models import LoadResult
from snapper.infrastructure.network.egress_tunnel_models import TunnelDescriptor
from snapper.infrastructure.network.egress_tunnel_models import TunnelLoadFailure
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker


def _make_descriptor(
    tunnel_id: str = "wg-de-1",
    interface: str = "wg-uk-1",
    address: str = "10.64.12.34",
    socks5_listen_port: int = 1081,
) -> TunnelDescriptor:
    """Helper — build a minimal valid descriptor."""
    return TunnelDescriptor(
        id=tunnel_id,
        interface=interface,
        address=address,
        prefix_length=32,
        peer_pubkey="A" * 44,
        peer_endpoint="vpn.example.com:51820",
        socks5_listen_port=socks5_listen_port,
        priority=10,
    )


def _make_loaded(
    tunnel_id: str = "wg-de-1",
    *,
    socks5_listen_port: int = 1081,
    interface: str = "wg-uk-1",
) -> LoadedTunnel:
    """Helper — wrap a descriptor with placeholder secrets."""
    return LoadedTunnel(
        descriptor=_make_descriptor(
            tunnel_id=tunnel_id,
            interface=interface,
            socks5_listen_port=socks5_listen_port,
        ),
        private_key="PRIVKEY",
        preshared_key=None,
    )


def _direct_route() -> dict[str, object]:
    """Return the enabled direct route an enabled pool requires."""
    return {"id": "default", "kind": "direct", "enabled": True}


def _socks_route(route_id: str, port: int, *, enabled: bool = True) -> dict[str, object]:
    """Return one SOCKS pool route bound to ``port``."""
    return {
        "id": route_id,
        "kind": "socks5",
        "proxy_url": f"socks5h://snapper-egress:{port}",
        "enabled": enabled,
    }


def _pool_service(
    routes: list[dict[str, object]],
    *,
    enabled: bool = True,
    private_fallback_route_id: str | None = None,
) -> MagicMock:
    """Return a settings service whose cached pool is the given payload."""
    service = MagicMock()
    service.get_setting.return_value = {
        "enabled": enabled,
        "private_fallback_route_id": private_fallback_route_id,
        "routes": routes,
    }
    return service


def _running_tunnel(
    tunnel_id: str,
    port: int,
    *,
    server_running: bool = True,
    interface: str = "wg-uk-1",
) -> _RunningTunnel:
    """Return one brought-up tunnel listening on ``port``."""
    return _RunningTunnel(
        loaded=_make_loaded(
            tunnel_id,
            socks5_listen_port=port,
            interface=interface,
        ),
        server=MagicMock(is_running=MagicMock(return_value=server_running)),
        tunnel_index=0,
    )


def _make_request(state: _SidecarState) -> MagicMock:
    """Helper — minimal request mock exposing the typed AppKey state.

    Uses the production ``_STATE_KEY`` so the handlers see the same
    typed slot they'd see in a real aiohttp app.
    """
    request = MagicMock()
    request.app = {egress_sidecar._STATE_KEY: state}
    return request


async def _assert_tunnel_failure_responses(
    state: _SidecarState,
    tunnel_id: str,
    reason: str,
) -> None:
    """Verify both status endpoints expose only the expected failure."""
    request = _make_request(state)
    tunnels = await _handle_tunnels(request)
    readyz = await _handle_readyz(request)
    assert tunnels.status == 200
    assert json.loads(tunnels.text) == {tunnel_id: {"status": "failed", "reason": reason}}
    assert readyz.status == 503
    assert json.loads(readyz.text) == {
        "ready": False,
        "failed": [{"tunnel_id": tunnel_id, "reason": reason}],
    }


@pytest.mark.asyncio
class TestBringUpOne:
    """Per-tunnel best-effort bring-up logic."""

    async def test_happy_path_records_running_tunnel(self) -> None:
        """Spec — successful bring_up + server start → _RunningTunnel.

        Given wg_control.bring_up + Socks5Server.start both succeed,
        When _bring_up_one runs,
        Then state.running has one entry and state.failed is empty.
        """
        state = _SidecarState()
        loaded = _make_loaded()
        server_instance = MagicMock()
        server_instance.start = AsyncMock()
        with (
            patch.object(egress_sidecar.wg_control, "bring_up", new=AsyncMock()),
            patch.object(egress_sidecar, "Socks5Server", return_value=server_instance),
        ):
            await _bring_up_one(loaded, 0, state)
        assert len(state.running) == 1
        assert state.failed == []
        assert state.running[0].tunnel_index == 0

    async def test_bring_up_failure_records_failed_tunnel(self) -> None:
        """Spec — wg_control.bring_up raising → _FailedTunnel with reason.

        Given wg_control.bring_up raises RuntimeError,
        When _bring_up_one runs,
        Then state.failed has one entry tagged ``bring_up: ...``
        and the Socks5Server is NOT instantiated.
        """
        state = _SidecarState()
        loaded = _make_loaded()
        bring_up_mock = AsyncMock(side_effect=RuntimeError("kernel boom"))
        socks5_mock = MagicMock()
        with (
            patch.object(egress_sidecar.wg_control, "bring_up", new=bring_up_mock),
            patch.object(egress_sidecar, "Socks5Server", socks5_mock),
        ):
            await _bring_up_one(loaded, 0, state)
        assert state.running == []
        assert len(state.failed) == 1
        assert state.failed[0].reason.startswith("bring_up:")
        socks5_mock.assert_not_called()

    @pytest.mark.parametrize("subprocess_failure", [False, True])
    async def test_bring_up_failure_does_not_emit_key_material(
        self, *, subprocess_failure: bool
    ) -> None:
        """Bring-up errors must not expose keys in logs or health responses.

        Given a Loguru sink with diagnose and backtrace enabled, and a
            tunnel whose whitespace-padded keys are echoed by a command,
        When WireGuard bring-up fails,
        Then the logs and both status endpoints omit the command and stderr,
            keeping only the exception type and any subprocess exit code.
        """
        private_key = "WGKEY-sentinel-do-not-log-7f3c"
        preshared_key = "WGPSK-sentinel-do-not-log-91ab"
        padded_private_key = f" \t{private_key}\n"
        padded_preshared_key = f"\n {preshared_key}\t "
        loaded = LoadedTunnel(
            descriptor=_make_descriptor(
                tunnel_id="eset-ie1",
                interface="wg-ie1",
                socks5_listen_port=1081,
            ),
            private_key=padded_private_key,
            preshared_key=padded_preshared_key,
        )
        stderr = f"stderr-sentinel: {padded_private_key} {padded_preshared_key}"
        failure: Exception
        if subprocess_failure:
            failure = CalledProcessError(17, ["wg", "set", padded_private_key], stderr=stderr)
            detail = "CalledProcessError (exit code 17)"
        else:
            failure = RuntimeError(stderr)
            detail = "RuntimeError"
        captured: list[str] = []
        sink_id = logger.add(
            lambda message: captured.append(str(message)),
            level="ERROR",
            diagnose=True,
            backtrace=True,
            format="{message}\n{exception}",
        )
        try:
            with patch.object(
                egress_sidecar.wg_control,
                "bring_up",
                new=AsyncMock(side_effect=failure),
            ):
                state = _SidecarState()
                await _bring_up_one(loaded, 0, state)
        finally:
            logger.remove(sink_id)
        rendered = "\n".join(captured)
        assert (
            f"tunnel eset-ie1 interface wg-ie1 port 1081 WG bring-up failed: {detail}" in rendered
        )
        assert private_key not in rendered
        assert preshared_key not in rendered
        assert "stderr-sentinel" not in rendered
        await _assert_tunnel_failure_responses(state, "eset-ie1", f"bring_up: {detail}")

    async def test_server_start_failure_tears_down_wg(self) -> None:
        """Spec — Socks5Server.start raising → bring_down + _FailedTunnel.

        Given wg_control.bring_up succeeds but server.start raises,
        When _bring_up_one runs,
        Then state.failed has one entry tagged ``socks5_start: ...``
        AND wg_control.bring_down was called to clean the kernel state.
        """
        state = _SidecarState()
        loaded = _make_loaded()
        server_instance = MagicMock()
        server_instance.start = AsyncMock(side_effect=OSError("address in use"))
        bring_up_mock = AsyncMock()
        bring_down_mock = AsyncMock()
        with (
            patch.object(egress_sidecar.wg_control, "bring_up", new=bring_up_mock),
            patch.object(egress_sidecar.wg_control, "bring_down", new=bring_down_mock),
            patch.object(egress_sidecar, "Socks5Server", return_value=server_instance),
        ):
            await _bring_up_one(loaded, 0, state)
        assert state.running == []
        assert len(state.failed) == 1
        assert state.failed[0].reason.startswith("socks5_start:")
        bring_down_mock.assert_awaited_once()

    async def test_bring_up_forwards_descriptor_fields(self) -> None:
        """Spec — wg_control.bring_up receives the full descriptor payload.

        Given a descriptor with preshared_key="PSK" and a non-default
            allowed_ips tuple,
        When _bring_up_one runs,
        Then wg_control.bring_up is invoked with matching kwargs.
        """
        state = _SidecarState()
        descriptor = _make_descriptor()
        loaded = LoadedTunnel(
            descriptor=descriptor,
            private_key="PRIV",
            preshared_key="PSK",
        )
        server_instance = MagicMock()
        server_instance.start = AsyncMock()
        bring_up_mock = AsyncMock()
        with (
            patch.object(egress_sidecar.wg_control, "bring_up", new=bring_up_mock),
            patch.object(egress_sidecar, "Socks5Server", return_value=server_instance),
        ):
            await _bring_up_one(loaded, 3, state)
        bring_up_mock.assert_awaited_once()
        kw = bring_up_mock.call_args.kwargs
        assert kw["interface"] == descriptor.interface
        assert kw["address"] == descriptor.address
        assert kw["private_key"] == "PRIV"
        assert kw["peer_pubkey"] == descriptor.peer_pubkey
        assert kw["preshared_key"] == "PSK"
        assert kw["tunnel_index"] == 3
        assert kw["allowed_ips"] == descriptor.allowed_ips


@pytest.mark.asyncio
class TestBringUpTunnels:
    """Loader-failure → per-tunnel orchestration."""

    async def test_load_failures_propagate_to_state(self) -> None:
        """Spec — LoadResult.failures land on state.failed verbatim.

        Given a LoadResult with one failure + no successful tunnels,
        When _bring_up_tunnels runs,
        Then state.failed has the matching entry and state.running stays empty.
        """
        state = _SidecarState()
        load_result = LoadResult(
            tunnels=[],
            failures=[TunnelLoadFailure(tunnel_id="wg-de-1", reason="missing private_key")],
        )
        await _bring_up_tunnels(load_result, state)
        assert state.running == []
        assert len(state.failed) == 1
        assert state.failed[0].reason == "missing private_key"

    @pytest.mark.parametrize("as_json", [False, True])
    async def test_invalid_descriptor_does_not_emit_inline_keys(self, *, as_json: bool) -> None:
        """Rejected inline keys never appear in logs or health responses.

        Given an invalid descriptor with inline private and preshared keys,
        When the sidecar loads the descriptor without bringing up a tunnel,
        Then the log and both status endpoints expose only a safe failure.
        """
        private_key = "INLINE-PRIVATE-key-sentinel"
        preshared_key = "INLINE-PRESHARED-key-sentinel"
        descriptor = _make_descriptor().model_dump(exclude={"id"})
        descriptor.update(private_key=private_key, preshared_key=preshared_key)
        payload = json.dumps(descriptor) if as_json else descriptor
        service = MagicMock(
            get_all_settings=AsyncMock(return_value={"egress_tunnel_wg-de-1": payload})
        )
        state = _SidecarState()
        captured: list[str] = []
        sink_id = logger.add(captured.append, level="ERROR", diagnose=True, backtrace=True)
        try:
            load_result = await egress_sidecar._load_declared_tunnels_after_kernel_probe(service)
            await _bring_up_tunnels(load_result, state)
        finally:
            logger.remove(sink_id)
        assert state.running == []
        rendered = "\n".join(captured)
        reason = (
            "descriptor validation: private_key (extra_forbidden), preshared_key (extra_forbidden)"
        )
        assert reason in rendered
        assert private_key not in rendered
        assert preshared_key not in rendered
        await _assert_tunnel_failure_responses(state, "wg-de-1", reason)

    async def test_per_tunnel_index_increments(self) -> None:
        """Spec — tunnel_index reflects position in the loaded list.

        Given three loaded tunnels,
        When _bring_up_tunnels runs,
        Then bring_up is called with tunnel_index 0, 1, 2 in order.
        """
        state = _SidecarState()
        load_result = LoadResult(
            tunnels=[
                LoadedTunnel(
                    descriptor=_make_descriptor(
                        tunnel_id=f"t{i}",
                        interface=f"wg-t{i}",
                        address=f"10.0.0.{i + 1}",
                        socks5_listen_port=1080 + i,
                    ),
                    private_key="K",
                    preshared_key=None,
                )
                for i in range(3)
            ],
            failures=[],
        )
        server_mock = MagicMock()
        server_mock.start = AsyncMock()
        bring_up_mock = AsyncMock()
        with (
            patch.object(egress_sidecar.wg_control, "bring_up", new=bring_up_mock),
            patch.object(egress_sidecar, "Socks5Server", return_value=server_mock),
        ):
            await _bring_up_tunnels(load_result, state)
        indices = [c.kwargs["tunnel_index"] for c in bring_up_mock.call_args_list]
        assert indices == [0, 1, 2]


@pytest.mark.asyncio
class TestLoadDeclaredTunnelsAfterKernelProbe:
    """Settings load + optional kernel probe coordination."""

    async def test_skips_kernel_probe_when_no_tunnels_load(self) -> None:
        """Spec — empty/default settings do not require host WireGuard.

        Given load_declared_tunnels returns no loaded tunnels,
        When the sidecar runtime loader runs,
        Then check_kernel_wireguard is not called and the result is
            returned unchanged.
        """
        service = MagicMock()
        load_result = LoadResult(tunnels=[], failures=[])
        probe_mock = MagicMock(return_value=None)
        with (
            patch.object(
                egress_sidecar,
                "load_declared_tunnels",
                new=AsyncMock(return_value=load_result),
            ),
            patch.object(egress_sidecar.wg_control, "check_kernel_wireguard", new=probe_mock),
        ):
            result = await egress_sidecar._load_declared_tunnels_after_kernel_probe(service)
        assert result == load_result
        probe_mock.assert_not_called()

    async def test_keeps_loaded_tunnels_when_probe_succeeds(self) -> None:
        """Spec — a successful kernel probe preserves loaded tunnels.

        Given load_declared_tunnels returns one valid tunnel,
        When check_kernel_wireguard succeeds,
        Then the returned LoadResult still contains that tunnel.
        """
        service = MagicMock()
        loaded = _make_loaded("up-1")
        load_result = LoadResult(tunnels=[loaded], failures=[])
        probe_mock = MagicMock(return_value=None)
        with (
            patch.object(
                egress_sidecar,
                "load_declared_tunnels",
                new=AsyncMock(return_value=load_result),
            ),
            patch.object(egress_sidecar.wg_control, "check_kernel_wireguard", new=probe_mock),
        ):
            result = await egress_sidecar._load_declared_tunnels_after_kernel_probe(service)
        assert result == load_result
        probe_mock.assert_called_once()

    async def test_converts_probe_failure_reason_to_tunnel_failure(self) -> None:
        """Spec — kernel probe failure reason becomes a per-tunnel failure.

        Given a loaded tunnel but check_kernel_wireguard returns a
            failure reason,
        When the sidecar runtime loader runs,
        Then the tunnel is not brought up and /ready can still expose
            the failure through the normal failed_tunnels path.
        """
        service = MagicMock()
        loaded = _make_loaded("up-1")
        load_result = LoadResult(tunnels=[loaded], failures=[])
        with (
            patch.object(
                egress_sidecar,
                "load_declared_tunnels",
                new=AsyncMock(return_value=load_result),
            ),
            patch.object(
                egress_sidecar.wg_control,
                "check_kernel_wireguard",
                return_value="snapper-egress missing NET_ADMIN capability",
            ),
        ):
            result = await egress_sidecar._load_declared_tunnels_after_kernel_probe(service)
        assert result.tunnels == []
        assert len(result.failures) == 1
        assert result.failures[0].tunnel_id == "up-1"
        assert (
            result.failures[0].reason == "kernel_probe: snapper-egress missing NET_ADMIN capability"
        )

    async def test_converts_probe_exception_to_tunnel_failure(self) -> None:
        """Spec — unexpected probe exceptions become per-tunnel failures.

        Given a loaded tunnel but the active kernel probe raises,
        When the sidecar runtime loader runs,
        Then the returned LoadResult records the failed tunnel and
            suppresses bring-up for that boot cycle.
        """
        service = MagicMock()
        loaded = _make_loaded("up-1")
        load_result = LoadResult(tunnels=[loaded], failures=[])
        with (
            patch.object(
                egress_sidecar,
                "load_declared_tunnels",
                new=AsyncMock(return_value=load_result),
            ),
            patch.object(
                egress_sidecar.wg_control,
                "check_kernel_wireguard",
                side_effect=RuntimeError("netlink boom"),
            ),
        ):
            result = await egress_sidecar._load_declared_tunnels_after_kernel_probe(service)
        assert result.tunnels == []
        assert len(result.failures) == 1
        assert result.failures[0].tunnel_id == "up-1"
        assert result.failures[0].reason == "kernel_probe: RuntimeError"


@pytest.mark.asyncio
class TestShutdownTunnels:
    """Reverse-order shutdown semantics."""

    async def test_shutdown_calls_stop_then_bring_down(self) -> None:
        """Spec — each tunnel sees stop() then bring_down().

        Given two running tunnels,
        When _shutdown_tunnels runs,
        Then for each tunnel the server stop and bring_down are awaited.
        """
        state = _SidecarState()
        for i in range(2):
            srv = MagicMock()
            srv.stop = AsyncMock()
            state.running.append(
                _RunningTunnel(
                    loaded=LoadedTunnel(
                        descriptor=_make_descriptor(
                            tunnel_id=f"t{i}",
                            interface=f"wg-{i}",
                            address=f"10.0.0.{i + 1}",
                            socks5_listen_port=1080 + i,
                        ),
                        private_key="K",
                        preshared_key=None,
                    ),
                    server=srv,
                    tunnel_index=i,
                )
            )
        bring_down_mock = AsyncMock()
        with patch.object(egress_sidecar.wg_control, "bring_down", new=bring_down_mock):
            await _shutdown_tunnels(state)
        for running in state.running:
            running.server.stop.assert_awaited_once()
        assert bring_down_mock.await_count == 2

    async def test_stop_server_safe_swallows_exception(self) -> None:
        """Spec — server.stop raising during shutdown does not propagate.

        Given a server whose stop raises RuntimeError,
        When _stop_server_safe runs,
        Then no exception escapes.
        """
        server = MagicMock()
        server.stop = AsyncMock(side_effect=RuntimeError("boom"))
        running = _RunningTunnel(
            loaded=_make_loaded(),
            server=server,
            tunnel_index=0,
        )
        await _stop_server_safe(running)

    async def test_bring_down_safe_swallows_exception(self) -> None:
        """Spec — wg_control.bring_down raising does not propagate.

        Given wg_control.bring_down raises,
        When _bring_down_safe runs,
        Then no exception escapes.
        """
        with patch.object(
            egress_sidecar.wg_control,
            "bring_down",
            new=AsyncMock(side_effect=RuntimeError("kernel boom")),
        ):
            await _bring_down_safe("wg-uk-1", 0)


@pytest.mark.asyncio
class TestHealthcheckHandlers:
    """JSON shapes of ``/ready``, ``/tunnels``, ``/readyz``."""

    async def test_ready_returns_200_always(self) -> None:
        """Spec — /ready returns 200 even when some tunnels failed.

        Given state with one running + one failed tunnel,
        When _handle_ready runs,
        Then the response is 200 and lists both id arrays.
        """
        state = _SidecarState()
        state.running.append(
            _RunningTunnel(
                loaded=_make_loaded("up-1"),
                server=MagicMock(),
                tunnel_index=0,
            )
        )
        state.failed.append(_FailedTunnel(tunnel_id="bad-1", reason="x"))
        response = await _handle_ready(_make_request(state))
        assert response.status == 200
        body = response.body
        assert isinstance(body, bytes)
        assert b"up-1" in body
        assert b"bad-1" in body

    async def test_tunnels_returns_per_id_status(self) -> None:
        """Spec — /tunnels returns one entry per declared id.

        Given a mix of running + failed tunnels,
        When _handle_tunnels runs,
        Then each tunnel id maps to a status + reason.
        """
        state = _SidecarState()
        state.running.append(
            _RunningTunnel(
                loaded=_make_loaded("up-1"),
                server=MagicMock(),
                tunnel_index=0,
            )
        )
        state.failed.append(_FailedTunnel(tunnel_id="bad-1", reason="kernel boom"))
        response = await _handle_tunnels(_make_request(state))
        assert response.status == 200
        raw_body = response.body
        assert isinstance(raw_body, bytes)
        body = raw_body.decode("utf-8")
        assert "up-1" in body
        assert "bad-1" in body
        assert "kernel boom" in body

    async def test_readyz_returns_200_when_no_failures(self) -> None:
        """Spec — /readyz is 200 only when every tunnel is up.

        Given state with running tunnels and no failures,
        When _handle_readyz runs,
        Then 200 is returned.
        """
        state = _SidecarState()
        state.running.append(
            _RunningTunnel(
                loaded=_make_loaded(),
                server=MagicMock(),
                tunnel_index=0,
            )
        )
        response = await _handle_readyz(_make_request(state))
        assert response.status == 200

    async def test_readyz_returns_503_when_any_failed(self) -> None:
        """Spec — /readyz returns 503 with the failed array when any tunnel failed.

        Given state with one failure,
        When _handle_readyz runs,
        Then 503 + JSON failed array.
        """
        state = _SidecarState()
        state.failed.append(_FailedTunnel(tunnel_id="bad-1", reason="x"))
        response = await _handle_readyz(_make_request(state))
        assert response.status == 503
        body = response.body
        assert isinstance(body, bytes)
        assert b"bad-1" in body


@pytest.mark.asyncio
class TestRunSidecar:
    """End-to-end orchestrator flow with all subsystems mocked."""

    async def test_run_sidecar_bootstrap_then_shutdown(self) -> None:
        """Spec — run_sidecar probes kernel, loads tunnels, starts server, exits 0.

        Given a SettingsService mocked to return one valid tunnel,
        When run_sidecar runs with a pre-set shutdown_event,
        Then it returns 0 AND the tunnel was brought up + torn down.
        """
        service = MagicMock()
        loaded = _make_loaded()
        load_result = LoadResult(tunnels=[loaded], failures=[])
        shutdown_event = asyncio.Event()
        shutdown_event.set()
        server_instance = MagicMock()
        server_instance.start = AsyncMock()
        server_instance.stop = AsyncMock()
        runner = MagicMock()
        runner.cleanup = AsyncMock()
        with (
            patch.object(
                egress_sidecar.wg_control,
                "check_kernel_wireguard",
                return_value=None,
            ),
            patch.object(egress_sidecar.wg_control, "bring_up", new=AsyncMock()),
            patch.object(egress_sidecar.wg_control, "bring_down", new=AsyncMock()),
            patch.object(
                egress_sidecar,
                "load_declared_tunnels",
                new=AsyncMock(return_value=load_result),
            ),
            patch.object(egress_sidecar, "Socks5Server", return_value=server_instance),
            patch.object(
                egress_sidecar,
                "_start_healthcheck_app",
                new=AsyncMock(return_value=runner),
            ),
        ):
            result = await run_sidecar(
                service,
                shutdown_event=shutdown_event,
                healthcheck_port=0,
                healthcheck_host="127.0.0.1",
            )
        assert result == 0
        server_instance.start.assert_awaited_once()
        server_instance.stop.assert_awaited_once()
        runner.cleanup.assert_awaited_once()

    async def test_run_sidecar_cleans_tunnels_on_healthcheck_bind_failure(
        self,
    ) -> None:
        """Spec — healthcheck bind failure still runs tunnel shutdown.

        Given tunnel bring-up succeeds but _start_healthcheck_app
            raises (e.g. port 8081 already in use),
        When run_sidecar runs,
        Then the exception propagates AND _shutdown_tunnels still
            runs so the kernel state is clean for the next sidecar
            restart.
        """
        service = MagicMock()
        loaded = _make_loaded()
        load_result = LoadResult(tunnels=[loaded], failures=[])
        server_instance = MagicMock()
        server_instance.start = AsyncMock()
        server_instance.stop = AsyncMock()
        bring_down_mock = AsyncMock()
        with (
            patch.object(
                egress_sidecar.wg_control,
                "check_kernel_wireguard",
                return_value=None,
            ),
            patch.object(egress_sidecar.wg_control, "bring_up", new=AsyncMock()),
            patch.object(egress_sidecar.wg_control, "bring_down", new=bring_down_mock),
            patch.object(
                egress_sidecar,
                "load_declared_tunnels",
                new=AsyncMock(return_value=load_result),
            ),
            patch.object(egress_sidecar, "Socks5Server", return_value=server_instance),
            patch.object(
                egress_sidecar,
                "_start_healthcheck_app",
                new=AsyncMock(side_effect=OSError("address in use")),
            ),
            pytest.raises(OSError, match="address in use"),
        ):
            await run_sidecar(
                service,
                healthcheck_port=0,
                healthcheck_host="127.0.0.1",
            )
        server_instance.stop.assert_awaited_once()
        bring_down_mock.assert_awaited_once()

    async def test_run_sidecar_stops_transfer_publisher_on_shutdown(self) -> None:
        """Spec — run_sidecar stops transfer resources during graceful shutdown.

        Given the transfer publisher helper returns resources,
        When run_sidecar exits through its shutdown event,
        Then the matching stop helper is awaited before tunnel cleanup completes.
        """
        service = MagicMock()
        load_result = LoadResult(tunnels=[], failures=[])
        shutdown_event = asyncio.Event()
        shutdown_event.set()
        runner = MagicMock()
        runner.cleanup = AsyncMock()
        transfer_resources = MagicMock()
        stop_transfer = AsyncMock()
        with (
            patch.object(
                egress_sidecar,
                "load_declared_tunnels",
                new=AsyncMock(return_value=load_result),
            ),
            patch.object(
                egress_sidecar,
                "_start_healthcheck_app",
                new=AsyncMock(return_value=runner),
            ),
            patch.object(
                egress_sidecar,
                "_start_transfer_publisher",
                return_value=transfer_resources,
            ),
            patch.object(
                egress_sidecar,
                "_stop_transfer_publisher",
                new=stop_transfer,
            ),
        ):
            result = await run_sidecar(
                service,
                shutdown_event=shutdown_event,
                zmq_broker_xsub="tcp://broker:7500",
            )

        assert result == 0
        stop_transfer.assert_awaited_once_with(transfer_resources)
        runner.cleanup.assert_awaited_once()

    async def test_start_healthcheck_app_cleans_runner_on_site_start_failure(
        self,
    ) -> None:
        """Spec — _start_healthcheck_app cleans up AppRunner if TCPSite.start fails.

        Given runner.setup succeeds but site.start raises,
        When _start_healthcheck_app runs,
        Then runner.cleanup is awaited (no leak of the aiohttp
        runner) AND the exception propagates.
        """
        state = _SidecarState()
        runner_instance = MagicMock()
        runner_instance.setup = AsyncMock()
        runner_instance.cleanup = AsyncMock()
        site_instance = MagicMock()
        site_instance.start = AsyncMock(side_effect=OSError("address in use"))
        with (
            patch.object(egress_sidecar.web, "AppRunner", return_value=runner_instance),
            patch.object(egress_sidecar.web, "TCPSite", return_value=site_instance),
            pytest.raises(OSError, match="address in use"),
        ):
            await egress_sidecar._start_healthcheck_app(state, "127.0.0.1", 0)
        runner_instance.cleanup.assert_awaited_once()

    async def test_start_healthcheck_app_returns_runner_on_success(self) -> None:
        """Spec — _start_healthcheck_app returns the configured runner.

        Given aiohttp runner and site start successfully,
        When the helper runs,
        Then the app is wired and the runner is returned for later cleanup.
        """
        state = _SidecarState()
        runner_instance = MagicMock()
        runner_instance.setup = AsyncMock()
        runner_instance.cleanup = AsyncMock()
        site_instance = MagicMock()
        site_instance.start = AsyncMock()
        with (
            patch.object(egress_sidecar.web, "AppRunner", return_value=runner_instance),
            patch.object(egress_sidecar.web, "TCPSite", return_value=site_instance),
        ):
            runner = await egress_sidecar._start_healthcheck_app(state, "127.0.0.1", 8081)

        assert runner is runner_instance
        runner_instance.setup.assert_awaited_once()
        site_instance.start.assert_awaited_once()


@pytest.mark.asyncio
class TestTransferPublisherLifecycle:
    """Sidecar transfer publisher wiring."""

    async def test_start_transfer_publisher_skips_without_broker_or_tunnels(self) -> None:
        """Spec — transfer publishing requires both XSUB and running tunnels.

        Given sidecar state with no running tunnels or no broker endpoint,
        When the transfer publisher helper runs,
        Then no ZMQ resources are opened.
        """
        state = _SidecarState()
        loaded = _make_loaded()
        running_state = _SidecarState(
            running=[
                _RunningTunnel(
                    loaded=loaded,
                    server=MagicMock(),
                    tunnel_index=0,
                )
            ]
        )

        assert (
            _start_transfer_publisher(
                state=state,
                zmq_broker_xsub="tcp://broker:7500",
                interval_seconds=1.0,
            )
            is None
        )
        assert (
            _start_transfer_publisher(
                state=running_state,
                zmq_broker_xsub=None,
                interval_seconds=1.0,
            )
            is None
        )

    async def test_start_transfer_publisher_builds_and_stops_resources(self) -> None:
        """Spec — running tunnels start a transfer publisher on the broker XSUB.

        Given one running tunnel and a broker endpoint,
        When the transfer publisher helper runs,
        Then a publisher task is started and shutdown closes its resources.
        """
        raw = MagicMock()
        raw.send_multipart = AsyncMock()
        raw.close = MagicMock()
        raw.setsockopt = MagicMock()
        publisher = MessagePublisher(raw, SequenceTracker())
        context = MagicMock()
        loaded = _make_loaded()
        state = _SidecarState(
            running=[
                _RunningTunnel(
                    loaded=loaded,
                    server=MagicMock(),
                    tunnel_index=0,
                )
            ]
        )
        with patch.object(
            egress_sidecar,
            "build_audit_publisher",
            return_value=(publisher, context),
        ):
            resources = _start_transfer_publisher(
                state=state,
                zmq_broker_xsub="tcp://broker:7500",
                interval_seconds=10.0,
            )

        assert resources is not None
        assert resources.publisher is publisher
        assert resources.context is context
        assert resources.transfer_publisher._task is not None

        await _stop_transfer_publisher(resources)

        raw.setsockopt.assert_called()
        raw.close.assert_called_once()
        context.term.assert_called_once()

    async def test_start_transfer_publisher_cleans_partial_resources_on_failure(self) -> None:
        """Spec — transfer publisher startup failures do not crash the sidecar.

        Given build_audit_publisher raises,
        When the transfer publisher helper runs,
        Then it returns None after invoking the shared cleanup helper.
        """
        loaded = _make_loaded()
        state = _SidecarState(
            running=[
                _RunningTunnel(
                    loaded=loaded,
                    server=MagicMock(),
                    tunnel_index=0,
                )
            ]
        )
        cleanup = MagicMock()
        with (
            patch.object(
                egress_sidecar,
                "build_audit_publisher",
                side_effect=RuntimeError("boom"),
            ),
            patch.object(egress_sidecar, "shutdown_audit_publisher", cleanup),
        ):
            resources = _start_transfer_publisher(
                state=state,
                zmq_broker_xsub="tcp://broker:7500",
                interval_seconds=1.0,
            )

        assert resources is None
        cleanup.assert_called_once_with(None, None)

    async def test_egress_transfer_interval_seconds_applies_floor(self) -> None:
        """Spec — the heartbeat cadence is converted to seconds with a floor."""
        assert _egress_transfer_interval_seconds(2500) == 2.5
        assert _egress_transfer_interval_seconds(0) == 0.001


class TestInstallSignalHandlers:
    """Wiring of SIGTERM / SIGINT → asyncio.Event.set."""

    def test_install_signal_handlers_wires_sigterm_and_sigint(self) -> None:
        """Spec — install_signal_handlers calls loop.add_signal_handler twice.

        Given a loop mock,
        When install_signal_handlers runs,
        Then add_signal_handler is invoked with SIGTERM AND SIGINT,
            both pointing at shutdown_event.set.
        """
        loop = MagicMock()
        shutdown_event = MagicMock()
        install_signal_handlers(loop, shutdown_event)
        loop.add_signal_handler.assert_any_call(signal.SIGTERM, shutdown_event.set)
        loop.add_signal_handler.assert_any_call(signal.SIGINT, shutdown_event.set)


async def test_ready_public_is_registered_and_503_with_no_running_tunnels() -> None:
    """The public readiness route is available even when bootstrap has no tunnels.

    Given: A sidecar that started its health app with no running tunnels,
    When: A GET to /ready-public is routed to its registered handler,
    Then: The response is HTTP 503 with ready set to false.
    """
    state = _SidecarState()
    site = MagicMock(start=AsyncMock())
    with patch.object(web, "TCPSite", return_value=site):
        runner = await egress_sidecar._start_healthcheck_app(state, "127.0.0.1", 0)
    try:
        request = _make_request(state)
        request.method = "GET"
        request.rel_url = URL("/ready-public")
        match = await runner.app.router.resolve(request)
        response = await match.handler(request)
    finally:
        await runner.cleanup()
    assert response.status == 503
    assert response.text == '{"ready": false}'


@pytest.mark.parametrize("handshook", [False, True])
async def test_ready_public_requires_a_recent_handshake_on_a_running_tunnel(
    handshook: bool,
) -> None:
    """Missing and stale handshake data cannot satisfy readiness.

    Given: Running public tunnels with varying handshake data,
    When: The readiness handler reads their WireGuard counters,
    Then: It returns HTTP 200 only if one has a recent handshake, and HTTP 503 otherwise.
    """
    running = [
        _RunningTunnel(loaded=_make_loaded(f"wg-{index}"), server=MagicMock(), tunnel_index=index)
        for index in range(5)
    ]
    cutoff = datetime.now(UTC)
    recent = cutoff if handshook else None
    outcomes = [
        OSError("WireGuard unavailable"),
        None,
        WireGuardTransferCounters("wg-2", 0, 0, None),
        WireGuardTransferCounters("wg-3", 0, 0, cutoff - timedelta(minutes=5)),
        WireGuardTransferCounters("wg-4", 0, 0, recent),
    ]
    with patch.object(egress_sidecar, "read_wg_transfer_counters", side_effect=outcomes) as read:
        response = await egress_sidecar._handle_ready_public(
            _make_request(
                _SidecarState(
                    running=running,
                    public_socks_join=egress_sidecar._PublicSocksJoin(
                        admitted_ports=frozenset({1081}),
                    ),
                )
            )
        )
    assert response.status == (200 if handshook else 503)
    assert read.call_count == len(running)


@pytest.mark.parametrize(
    "reason", ["private_fallback", "disabled", "absent", "stopped", "pool_disabled"]
)
async def test_ready_public_excludes_ineligible_tunnels(reason: str) -> None:
    """An ineligible tunnel cannot make the sidecar ready even with a fresh handshake.

    Given: A tunnel with a fresh handshake that fails a public eligibility check,
    When: The sidecar handles a public readiness request,
    Then: It returns HTTP 503 without reading the tunnel's handshake counters.
    """
    tunnel_id = "wg-de-1"
    service = MagicMock()
    routes: list[dict[str, object]] = [{"id": "default", "kind": "direct"}]
    if reason != "absent":
        routes.append(
            {
                "id": tunnel_id,
                "kind": "socks5",
                "proxy_url": "socks5h://snapper-egress:1081",
                "enabled": reason != "disabled",
            }
        )
    service.get_setting.return_value = {
        "enabled": reason != "pool_disabled",
        "private_fallback_route_id": tunnel_id if reason == "private_fallback" else None,
        "routes": routes,
    }
    running = _RunningTunnel(
        loaded=_make_loaded(tunnel_id),
        server=MagicMock(is_running=MagicMock(return_value=reason != "stopped")),
        tunnel_index=0,
    )
    state = _SidecarState(
        running=[running],
        public_socks_join=egress_sidecar._public_socks_join(service),
    )
    handshake = WireGuardTransferCounters(tunnel_id, 0, 0, datetime.now(UTC))
    with patch.object(egress_sidecar, "read_wg_transfer_counters", return_value=handshake) as read:
        response = await egress_sidecar._handle_ready_public(_make_request(state))
    assert response.status == 503
    read.assert_not_called()


def test_usable_socks_port_requires_the_host_and_port_preflight_keeps() -> None:
    """Only a SOCKS URL with a host and a port can join a tunnel.

    Given: A direct route, a SOCKS route with no proxy URL, a URL with no
        port, and a hostless URL such as socks5h://:1081,
    When: Each route is asked for the port the pool would keep,
    Then: None of those URLs yields a port, while a normal SOCKS URL does.
    """
    direct = RouteConfig(id="default", kind="direct")
    missing_proxy = RouteConfig.model_construct(
        id="broken",
        kind="socks5",
        proxy_url=None,
        region=None,
        exit_ip=None,
        provider=None,
        priority=0,
        enabled=True,
        allowed_exchanges=(),
    )
    portless = RouteConfig(
        id="noport",
        kind="socks5",
        proxy_url="socks5h://snapper-egress",
    )
    hostless = RouteConfig(
        id="vpn-bare",
        kind="socks5",
        proxy_url="socks5h://:1081",
    )
    present = RouteConfig(
        id="vpn-de",
        kind="socks5",
        proxy_url="socks5h://snapper-egress:1082",
    )
    assert egress_sidecar._usable_socks_port(direct) is None
    assert egress_sidecar._usable_socks_port(missing_proxy) is None
    assert egress_sidecar._usable_socks_port(portless) is None
    assert egress_sidecar._usable_socks_port(hostless) is None
    assert egress_sidecar._usable_socks_port(present) == 1082


def test_public_socks_join_is_empty_without_an_enabled_pool() -> None:
    """A missing or disabled pool admits no public SOCKS port.

    Given: No egress pool setting, and a separate disabled pool,
    When: The sidecar indexes public SOCKS ports,
    Then: Both joins are empty.
    """
    absent = MagicMock()
    absent.get_setting.return_value = None
    disabled = _pool_service([_direct_route()], enabled=False)
    empty = egress_sidecar._PublicSocksJoin()
    assert egress_sidecar._public_socks_join(absent) == empty
    assert egress_sidecar._public_socks_join(disabled) == empty


def test_public_socks_join_admits_only_an_unambiguous_public_port() -> None:
    """Only a unique enabled public SOCKS port is admitted.

    Given: Route ids that do not match tunnel ids, one unique public port,
        one private port, one disabled port, one portless SOCKS URL, and two
        routes that share a port,
    When: The sidecar indexes the pool,
    Then: The unique public port is admitted and the shared port is ambiguous.
    """
    service = _pool_service(
        [
            _direct_route(),
            _socks_route("vpn-de", 1082),
            _socks_route("vpn-uk", 1081),
            _socks_route("eset-off", 1083, enabled=False),
            {
                "id": "eset-noport",
                "kind": "socks5",
                "proxy_url": "socks5h://snapper-egress",
                "enabled": True,
            },
            _socks_route("vpn-shared", 1084),
            _socks_route("eset-shared", 1084),
        ],
        private_fallback_route_id="vpn-uk",
    )
    join = egress_sidecar._public_socks_join(service)
    assert join.admitted_ports == frozenset({1082})
    assert join.ambiguous_ports == {1084: ("vpn-shared", "eset-shared")}
    assert 1081 not in join.admitted_ports
    assert 1083 not in join.admitted_ports


async def test_ready_public_accepts_fresh_port_match_beside_unhandshaked_tunnel() -> None:
    """Differing ids still qualify a fresh port, and a silent peer does not block it.

    Given: mullvad-uk1 has never handshaked on port 1082, and eset-ie1 on
        interface wg-ie1 and port 1081 handshaked just now, while the pool
        routes are vpn-uk and vpn-ie,
    When: Public readiness is requested,
    Then: HTTP 200 names eset-ie1.
    """
    service = _pool_service(
        [
            _direct_route(),
            _socks_route("vpn-uk", 1082),
            _socks_route("vpn-ie", 1081),
        ]
    )
    state = _SidecarState(
        running=[
            _running_tunnel("mullvad-uk1", 1082, interface="wg-uk1"),
            _running_tunnel("eset-ie1", 1081, interface="wg-ie1"),
        ],
        public_socks_join=egress_sidecar._public_socks_join(service),
    )
    now = datetime.now(UTC)
    outcomes = [
        WireGuardTransferCounters("wg-uk1", 0, 0, None),
        WireGuardTransferCounters("wg-ie1", 0, 0, now),
    ]
    with patch.object(egress_sidecar, "read_wg_transfer_counters", side_effect=outcomes) as read:
        response = await egress_sidecar._handle_ready_public(_make_request(state))
    assert response.status == 200
    assert json.loads(response.text) == {"ready": True, "tunnel_id": "eset-ie1"}
    assert read.call_count == 2


async def test_ready_public_rejects_when_every_public_handshake_is_stale() -> None:
    """Every stale public handshake leaves the sidecar unready.

    Given: Two public tunnels whose ports match enabled routes and whose
        handshakes are older than 180 seconds,
    When: Public readiness is requested,
    Then: The response is HTTP 503.
    """
    service = _pool_service(
        [
            _direct_route(),
            _socks_route("vpn-uk", 1081),
            _socks_route("eset-de", 1082),
        ]
    )
    state = _SidecarState(
        running=[
            _running_tunnel("wg-uk-1", 1081, interface="wg-uk1"),
            _running_tunnel("wg-de-1", 1082, interface="wg-de1"),
        ],
        public_socks_join=egress_sidecar._public_socks_join(service),
    )
    stale = datetime.now(UTC) - timedelta(seconds=181)
    outcomes = [
        WireGuardTransferCounters("wg-uk1", 0, 0, stale),
        WireGuardTransferCounters("wg-de1", 0, 0, stale),
    ]
    with patch.object(egress_sidecar, "read_wg_transfer_counters", side_effect=outcomes) as read:
        response = await egress_sidecar._handle_ready_public(_make_request(state))
    assert response.status == 503
    assert json.loads(response.text) == {"ready": False}
    assert read.call_count == 2


@pytest.mark.parametrize("owner", ["private", "disabled"])
async def test_ready_public_rejects_port_owned_only_by_private_or_disabled_route(
    owner: str,
) -> None:
    """A port owned only by a private or disabled route is not public.

    Given: A fresh tunnel whose listen port matches one SOCKS route, and that
        route is either the private fallback or disabled,
    When: Public readiness is requested,
    Then: The response is HTTP 503 and the handshake is not read.
    """
    route_id = "vpn-uk" if owner == "private" else "eset-uk"
    service = _pool_service(
        [_direct_route(), _socks_route(route_id, 1081, enabled=owner != "disabled")],
        private_fallback_route_id=route_id if owner == "private" else None,
    )
    state = _SidecarState(
        running=[_running_tunnel("wg-uk-1", 1081, interface="wg-uk1")],
        public_socks_join=egress_sidecar._public_socks_join(service),
    )
    fresh = WireGuardTransferCounters("wg-uk1", 0, 0, datetime.now(UTC))
    with (
        patch.object(egress_sidecar, "read_wg_transfer_counters", return_value=fresh) as read,
        patch.object(egress_sidecar.logger, "warning") as warning,
    ):
        response = await egress_sidecar._handle_ready_public(_make_request(state))
    assert response.status == 503
    read.assert_not_called()
    warning.assert_not_called()


async def test_ready_public_rejects_and_logs_an_ambiguous_port() -> None:
    """Two routes that share a port cannot make that listener public.

    Given: A fresh tunnel on port 1081 and two enabled public routes that both
        use that port,
    When: Public readiness is requested,
    Then: The response is HTTP 503, the handshake is not read, and the log
        names the tunnel id, interface, port, and route ids.
    """
    service = _pool_service(
        [
            _direct_route(),
            _socks_route("vpn-uk", 1081),
            _socks_route("eset-uk", 1081),
        ]
    )
    state = _SidecarState(
        running=[_running_tunnel("wg-uk-1", 1081, interface="wg-uk1")],
        public_socks_join=egress_sidecar._public_socks_join(service),
    )
    fresh = WireGuardTransferCounters("wg-uk1", 0, 0, datetime.now(UTC))
    with (
        patch.object(egress_sidecar, "read_wg_transfer_counters", return_value=fresh) as read,
        patch.object(egress_sidecar.logger, "warning") as warning,
    ):
        response = await egress_sidecar._handle_ready_public(_make_request(state))
    assert response.status == 503
    read.assert_not_called()
    assert warning.call_args.args == (
        "sidecar: tunnel {} interface {} port {} matches multiple pool routes: {}",
        "wg-uk-1",
        "wg-uk1",
        1081,
        "vpn-uk,eset-uk",
    )
    logged = " ".join(str(part) for part in warning.call_args.args)
    assert "PRIVKEY" not in logged
    assert "A" * 44 not in logged


async def test_ready_public_rejects_an_id_match_whose_port_differs() -> None:
    """A shared id does not admit a tunnel whose SOCKS port differs.

    Given: The pool route id equals the tunnel id, but the route proxy port
        is 1099 while the tunnel listens on 1081,
    When: Public readiness is requested for a fresh handshake,
    Then: The response is HTTP 503 and the handshake is not read.
    """
    service = _pool_service(
        [
            _direct_route(),
            _socks_route("wg-uk-1", 1099),
        ]
    )
    state = _SidecarState(
        running=[_running_tunnel("wg-uk-1", 1081, interface="wg-uk1")],
        public_socks_join=egress_sidecar._public_socks_join(service),
    )
    fresh = WireGuardTransferCounters("wg-uk1", 0, 0, datetime.now(UTC))
    with patch.object(egress_sidecar, "read_wg_transfer_counters", return_value=fresh) as read:
        response = await egress_sidecar._handle_ready_public(_make_request(state))
    assert response.status == 503
    read.assert_not_called()


async def test_ready_public_rejects_a_hostless_proxy_url() -> None:
    """A hostless SOCKS URL cannot make the sidecar publicly ready.

    Given: An enabled public route whose proxy URL is socks5h://:1081 and a
        fresh tunnel listening on port 1081,
    When: Public readiness is requested,
    Then: The response is HTTP 503 and the handshake is not read.
    """
    service = _pool_service(
        [
            _direct_route(),
            {
                "id": "vpn-ie",
                "kind": "socks5",
                "proxy_url": "socks5h://:1081",
                "enabled": True,
            },
        ]
    )
    state = _SidecarState(
        running=[_running_tunnel("eset-ie1", 1081, interface="wg-ie1")],
        public_socks_join=egress_sidecar._public_socks_join(service),
    )
    fresh = WireGuardTransferCounters("wg-ie1", 0, 0, datetime(2026, 6, 22, 12, 0, tzinfo=UTC))
    with patch.object(egress_sidecar, "read_wg_transfer_counters", return_value=fresh) as read:
        response = await egress_sidecar._handle_ready_public(_make_request(state))
    assert state.public_socks_join.admitted_ports == frozenset()
    assert response.status == 503
    read.assert_not_called()


async def test_ready_public_rejects_when_a_later_disabled_row_replaces_the_route() -> None:
    """The last row for a route id wins before the enabled check.

    Given: An enabled vpn-ie row on port 1081 followed by a disabled vpn-ie
        row on that same port, and a fresh tunnel on port 1081,
    When: Public readiness is requested,
    Then: The response is HTTP 503, the port is not ambiguous, and the
        handshake is not read.
    """
    service = _pool_service(
        [
            _direct_route(),
            _socks_route("vpn-ie", 1081, enabled=True),
            _socks_route("vpn-ie", 1081, enabled=False),
        ]
    )
    join = egress_sidecar._public_socks_join(service)
    state = _SidecarState(
        running=[_running_tunnel("eset-ie1", 1081, interface="wg-ie1")],
        public_socks_join=join,
    )
    fresh = WireGuardTransferCounters("wg-ie1", 0, 0, datetime(2026, 6, 22, 12, 0, tzinfo=UTC))
    with (
        patch.object(egress_sidecar, "read_wg_transfer_counters", return_value=fresh) as read,
        patch.object(egress_sidecar.logger, "warning") as warning,
    ):
        response = await egress_sidecar._handle_ready_public(_make_request(state))
    assert join.admitted_ports == frozenset()
    assert dict(join.ambiguous_ports) == {}
    assert response.status == 503
    read.assert_not_called()
    warning.assert_not_called()


@pytest.mark.parametrize(
    ("age", "expected_status"),
    [
        (timedelta(milliseconds=179_900), 200),
        (timedelta(seconds=180), 503),
    ],
)
async def test_ready_public_handshake_boundary_is_strict(
    age: timedelta,
    expected_status: int,
) -> None:
    """Handshake age is compared to the strict readiness cutoff.

    Given: One never-handshaked public tunnel and one whose handshake is
        either 179.9 seconds or exactly 180 seconds before a frozen now,
    When: Public readiness is requested,
    Then: 179.9 seconds returns HTTP 200, exactly 180 seconds returns HTTP
        503, and the clock is read once.
    """
    now = datetime(2026, 6, 22, 12, 0, tzinfo=UTC)
    clock = MagicMock(now=MagicMock(return_value=now))
    service = _pool_service(
        [
            _direct_route(),
            _socks_route("vpn-uk", 1082),
            _socks_route("vpn-ie", 1081),
        ]
    )
    state = _SidecarState(
        running=[
            _running_tunnel("mullvad-uk1", 1082, interface="wg-uk1"),
            _running_tunnel("eset-ie1", 1081, interface="wg-ie1"),
        ],
        public_socks_join=egress_sidecar._public_socks_join(service),
    )
    outcomes = [
        WireGuardTransferCounters("wg-uk1", 0, 0, None),
        WireGuardTransferCounters("wg-ie1", 0, 0, now - age),
    ]
    with (
        patch.object(egress_sidecar, "datetime", clock),
        patch.object(egress_sidecar, "read_wg_transfer_counters", side_effect=outcomes),
    ):
        response = await egress_sidecar._handle_ready_public(_make_request(state))
    assert response.status == expected_status
    if expected_status == 200:
        assert json.loads(response.text) == {"ready": True, "tunnel_id": "eset-ie1"}
    clock.now.assert_called_once()


async def test_ready_public_rejects_handshake_that_expires_during_counter_read() -> None:
    """A handshake that expires during the awaited read cannot satisfy readiness.

    Given a handshake aged 179.5 seconds when the request starts,
    When the awaited transfer-counter read takes one second,
    Then public readiness returns HTTP 503.
    """
    started_at = datetime(2026, 6, 22, 12, 0, tzinfo=UTC)
    handshake = started_at - timedelta(milliseconds=179_500)
    clock = MagicMock(now=MagicMock(return_value=started_at))
    state = _SidecarState(
        running=[_running_tunnel("eset-ie1", 1081, interface="wg-ie1")],
        public_socks_join=egress_sidecar._public_socks_join(
            _pool_service([_direct_route(), _socks_route("vpn-ie", 1081)]),
        ),
    )

    def read_counters(interface: str) -> WireGuardTransferCounters:
        """Advance the clock while the handler awaits the worker thread."""
        clock.now.return_value = started_at + timedelta(seconds=1)
        return WireGuardTransferCounters(interface, 0, 0, handshake)

    with (
        patch.object(egress_sidecar, "datetime", clock),
        patch.object(egress_sidecar, "read_wg_transfer_counters", side_effect=read_counters),
    ):
        response = await egress_sidecar._handle_ready_public(_make_request(state))
    assert response.status == 503
    assert json.loads(response.text) == {"ready": False}
