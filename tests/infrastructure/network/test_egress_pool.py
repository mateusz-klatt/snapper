"""Unit tests for ``EgressPool`` selection, quarantine, and singleton state."""

import asyncio
import json
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Any
from typing import Literal
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from loguru import logger

from snapper.infrastructure.network import egress_pool as pool_module
from snapper.infrastructure.network.egress_exceptions import AllRoutesQuarantinedError
from snapper.infrastructure.network.egress_models import EgressPoolConfig
from snapper.infrastructure.network.egress_models import RouteConfig
from snapper.infrastructure.network.egress_pool import EgressPool
from snapper.infrastructure.network.egress_pool import _extract_proxy_host
from snapper.infrastructure.network.egress_pool import _extract_proxy_port
from snapper.infrastructure.network.egress_pool import _parse_egress_pool_setting
from snapper.infrastructure.network.egress_pool import _preflight_one_route
from snapper.infrastructure.network.egress_pool import _preflight_routes
from snapper.infrastructure.network.egress_pool import configure_egress_pool
from snapper.infrastructure.network.egress_pool import ensure_maintenance_egress_pool
from snapper.infrastructure.network.egress_pool import get_egress_pool
from snapper.infrastructure.network.egress_pool import initialize_egress_pool
from snapper.infrastructure.network.egress_pool import initialize_executor_egress
from snapper.infrastructure.network.egress_pool import normalize_egress_target_host
from snapper.infrastructure.network.egress_pool import public_egress_pool
from snapper.infrastructure.network.egress_pool import public_egress_timeout
from snapper.infrastructure.network.egress_pool import report_public_route_availability
from snapper.infrastructure.network.egress_pool import reserve_executor_vpn
from snapper.infrastructure.network.egress_pool import reset_egress_pool
from snapper.infrastructure.network.egress_pool import safely_initialize_egress_pool
from snapper.infrastructure.network.egress_pool import warn_executor_vpn_fallback


@pytest.fixture(autouse=True)
def _reset_singleton() -> None:
    """Reset module-level singleton state between tests."""
    reset_egress_pool()
    yield
    reset_egress_pool()


@pytest.mark.parametrize("configured", [False, True])
async def test_initialize_executor_egress_explicit_opt_in(
    monkeypatch: pytest.MonkeyPatch,
    configured: bool,
) -> None:
    """Load the executor pool once and only on an explicit JSON boolean opt-in.

    Given: An executor settings service and a process with or without a pool.
    When: The egress preference is initialized.
    Then: Only a true opt-in enables VPN and only an empty process initializes its pool.
    """
    if configured:
        configure_egress_pool(_two_route_config())
    preflight = AsyncMock()
    monkeypatch.setattr(pool_module, "safely_initialize_egress_pool", preflight)
    settings = MagicMock(get_setting=MagicMock(return_value="true"))
    assert await initialize_executor_egress(settings) is False
    settings.get_setting.return_value = True
    assert await initialize_executor_egress(settings) is True
    assert preflight.await_count == int(not configured)


def _two_route_config(
    *,
    direct_priority: int = 0,
    socks_priority: int = 10,
    enabled: bool = True,
    on_all_quarantined: Literal["wait", "raise"] = "wait",
) -> EgressPoolConfig:
    """Helper — build a config with one direct + one socks5 route."""
    return EgressPoolConfig(
        enabled=enabled,
        on_all_quarantined=on_all_quarantined,
        routes=[
            RouteConfig(id="default", kind="direct", priority=direct_priority),
            RouteConfig(
                id="wg-uk-1",
                kind="socks5",
                proxy_url="socks5h://snapper-egress:1081",
                priority=socks_priority,
            ),
        ],
    )


def test_executor_vpn_fallback_warning_is_rate_limited(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make private fallback visible without logging every request.

    Given: Multiple fallbacks for one exchange and different reasons.
    When: Fallback repeats within and after the warning interval.
    Then: Each reason logs once per interval and includes the exchange.
    """
    times = iter((0.0, 1.0, 2.0, 60.0))
    monkeypatch.setattr(pool_module, "monotonic", lambda: next(times))
    monkeypatch.setattr(pool_module, "_EXECUTOR_VPN_FALLBACK_LOG_TIMES", {})
    warn = MagicMock()
    monkeypatch.setattr(pool_module.logger, "warning", warn)
    assert reserve_executor_vpn("kraken", "http", "api.kraken.com") is None
    for reason in (
        "pool-unconfigured",
        "pool-unconfigured",
        "pre-send-vpn-failure",
        "pool-unconfigured",
    ):
        warn_executor_vpn_fallback("kraken", reason)
    assert [entry.args[1:] for entry in warn.call_args_list] == [
        ("kraken", "pool-unconfigured"),
        ("kraken", "pre-send-vpn-failure"),
        ("kraken", "pool-unconfigured"),
    ]


def test_executor_vpn_logs_ws_class_and_exchange_pin_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep the pool's pin policy visible for executor reservations.

    Given: A VPN pinned to a different exchange.
    When: An executor borrows its route for WebSocket traffic.
    Then: The override is warned and selection is labelled executor VPN.
    """
    pool = EgressPool(
        EgressPoolConfig(
            enabled=True,
            routes=[
                RouteConfig(id="direct", kind="direct"),
                RouteConfig(
                    id="vpn",
                    kind="socks5",
                    proxy_url="socks5h://vpn:1080",
                    allowed_exchanges=("walutomat",),
                ),
            ],
        )
    )
    warning = MagicMock()
    info = MagicMock()
    monkeypatch.setattr(pool_module.logger, "warning", warning)
    monkeypatch.setattr(pool_module.logger, "info", info)
    route = pool.reserve(exchange="kraken", purpose="websocket", traffic_class="executor_vpn")
    route.release()
    assert warning.call_args.args[1:] == ("kraken", "vpn")
    assert info.call_args.args[1:4] == ("kraken", "executor_vpn", "websocket")


class TestSize:
    """Tests for ``EgressPool.size``."""

    def test_size_counts_enabled_routes(self) -> None:
        """Spec — size() counts routes with enabled=True.

        Given a pool with 2 enabled routes,
        When size() is called,
        Then it returns 2.
        """
        pool = EgressPool(_two_route_config())
        assert pool.size() == 2

    def test_size_excludes_disabled_routes(self) -> None:
        """Spec — size() ignores disabled routes.

        Given a pool with one enabled and one disabled route,
        When size() is called,
        Then it returns 1.
        """
        config = EgressPoolConfig(
            enabled=True,
            routes=[
                RouteConfig(id="d", kind="direct"),
                RouteConfig(
                    id="s",
                    kind="socks5",
                    proxy_url="socks5h://x:1081",
                    enabled=False,
                ),
            ],
        )
        pool = EgressPool(config)
        assert pool.size() == 1


class TestReserveSelection:
    """Tests for ``EgressPool.reserve`` selection policy."""

    def test_public_never_picks_healthy_direct_even_at_lower_priority(self) -> None:
        """Public traffic picks the VPN over a higher-ranked direct route."""
        pool = EgressPool(_two_route_config())
        reservation = pool.reserve(exchange="kraken", purpose="websocket")
        assert reservation.route_id == "wg-uk-1"
        assert reservation.proxy_url == "socks5h://snapper-egress:1081"

    def test_reserve_skips_quarantined_route(self) -> None:
        """A quarantined public route yields to another healthy VPN."""
        pool = EgressPool(TestReserveExchangeFilter._pl_pinned_config())
        pool._quarantine_route("ie", datetime.now(UTC) + timedelta(seconds=120), "http-429")
        reservation = pool.reserve(exchange="kraken", purpose="websocket")
        assert reservation.route_id == "uk"

    def test_reserve_respects_preferred_route(self) -> None:
        """A healthy allowed preferred VPN overrides priority."""
        pool = EgressPool(TestReserveExchangeFilter._pl_pinned_config())
        reservation = pool.reserve(exchange="kraken", purpose="websocket", preferred_route="uk")
        assert reservation.route_id == "uk"

    def test_reserve_falls_back_when_preferred_quarantined(self) -> None:
        """A quarantined preferred VPN yields to a healthy allowed VPN."""
        pool = EgressPool(TestReserveExchangeFilter._pl_pinned_config())
        pool._quarantine_route("uk", datetime.now(UTC) + timedelta(seconds=60), "http-429")
        reservation = pool.reserve(exchange="kraken", purpose="websocket", preferred_route="uk")
        assert reservation.route_id == "ie"

    @pytest.mark.parametrize("preferred", ["nonexistent", "default"])
    def test_public_ignores_unknown_or_direct_preferred_route(self, preferred: str) -> None:
        """A nonexistent or direct preferred route leaves the public VPN selected."""
        pool = EgressPool(_two_route_config())
        reservation = pool.reserve(
            exchange="kraken", purpose="websocket", preferred_route=preferred
        )
        assert reservation.route_id == "wg-uk-1"

    def test_reserve_balances_in_use_count_within_priority(self) -> None:
        """Spec — equal-priority routes are balanced by in_use_count.

        Given two VPN routes with equal priority,
        When reserved three times in succession,
        Then the picks alternate so neither route holds more than half.
        """
        config = EgressPoolConfig(
            enabled=True,
            routes=[
                RouteConfig(id="default", kind="direct"),
                RouteConfig(id="s1", kind="socks5", proxy_url="socks5h://x:1081"),
                RouteConfig(id="s2", kind="socks5", proxy_url="socks5h://x:1082"),
            ],
        )
        pool = EgressPool(config)
        first = pool.reserve(exchange="kraken", purpose="websocket")
        second = pool.reserve(exchange="kraken", purpose="websocket")
        third = pool.reserve(exchange="kraken", purpose="websocket")
        ids = {first.route_id, second.route_id, third.route_id}
        assert ids == {"s1", "s2"}

    def test_reserve_records_last_pick_at(self) -> None:
        """Spec — pick updates RouteState.last_pick_at and increments in_use_count.

        Given a fresh pool,
        When reserve is called and the reservation is held,
        Then the VPN in_use_count is 1 (proves the increment ran).

        The reservation MUST be bound to a local — dropping it would
        let the weakref finalizer fire and decrement back to 0.
        """
        pool = EgressPool(_two_route_config())
        before = pool.snapshot()
        assert before[1].in_use_count == 0
        held = pool.reserve(exchange="kraken", purpose="websocket")
        after = pool.snapshot()
        assert after[1].in_use_count == 1
        held.release()


class TestReserveExchangeFilter:
    """Tests for per-exchange route selection via ``allowed_exchanges``."""

    @staticmethod
    def _pl_pinned_config() -> EgressPoolConfig:
        """Helper — direct fallback + IE/UK open + PL pinned to walutomat.

        Mirrors the per-exchange routing shape used in production.
        """
        return EgressPoolConfig(
            enabled=True,
            routes=[
                RouteConfig(id="default", kind="direct", priority=100),
                RouteConfig(
                    id="ie",
                    kind="socks5",
                    proxy_url="socks5h://x:1081",
                    priority=10,
                ),
                RouteConfig(
                    id="uk",
                    kind="socks5",
                    proxy_url="socks5h://x:1082",
                    priority=10,
                ),
                RouteConfig(
                    id="pl",
                    kind="socks5",
                    proxy_url="socks5h://x:1084",
                    priority=10,
                    allowed_exchanges=("walutomat",),
                ),
            ],
        )

    def test_pool_picks_pinned_route_when_only_match(self) -> None:
        """Spec — pl1 is the unique allowed route → it must be picked.

        Pool has direct(p=100) + pl(p=10, allowed=["walutomat"]).
        Reserve(walutomat): IE/UK absent, direct is higher priority,
        so pl MUST be the selection. Proves the filter actually
        admits pinned routes for their listed exchange (not merely
        that the filter fails to exclude pl).
        """
        config = EgressPoolConfig(
            enabled=True,
            routes=[
                RouteConfig(id="default", kind="direct", priority=100),
                RouteConfig(
                    id="pl",
                    kind="socks5",
                    proxy_url="socks5h://x:1084",
                    priority=10,
                    allowed_exchanges=("walutomat",),
                ),
            ],
        )
        pool = EgressPool(config)
        reservation = pool.reserve(exchange="walutomat", purpose="websocket")
        assert reservation.route_id == "pl"

    def test_pool_skips_pinned_route_for_other_exchange(self) -> None:
        """Spec — pl route is NEVER selected when reserving for kraken.

        With pl pinned to ``allowed_exchanges=("walutomat",)`` and IE/UK
        open, repeated reserve(exchange="kraken") calls must rotate
        between IE and UK only — pl is filtered out before sorting.
        """
        pool = EgressPool(self._pl_pinned_config())
        picks: set[str] = set()
        for _ in range(6):
            r = pool.reserve(exchange="kraken", purpose="websocket")
            picks.add(r.route_id)
            r.release()
        assert "pl" not in picks
        assert picks.issubset({"ie", "uk"})

    def test_public_uses_other_exchanges_vpn_when_allowed_routes_are_quarantined(self) -> None:
        """Public failover uses the other VPN and logs which exchange overrode its pins."""
        pool = EgressPool(self._pl_pinned_config())
        deadline = datetime.now(UTC) + timedelta(seconds=120)
        pool._quarantine_route("ie", deadline, "http-429")
        pool._quarantine_route("uk", deadline, "http-429")

        messages: list[str] = []
        sink_id = logger.add(messages.append, level="WARNING", format="{level} {message}")
        try:
            reservation = pool.reserve(exchange="kraken", purpose="websocket")
            assert reservation.route_id == "pl"
        finally:
            logger.remove(sink_id)
        assert messages == [
            "WARNING egress_pool: using unpinned public VPN route exchange=kraken route_id=pl\n"
        ]

    def test_preferred_route_respects_allowed_exchanges(self) -> None:
        """Spec — preferred_route pointing at a disallowing route is skipped.

        Even when the caller explicitly requests
        ``preferred_route="pl"``, if ``allowed_exchanges`` excludes
        the current exchange the selector skips it and falls through
        to normal priority+in_use_count picking.
        """
        pool = EgressPool(self._pl_pinned_config())
        reservation = pool.reserve(
            exchange="kraken",
            purpose="websocket",
            preferred_route="pl",
        )
        assert reservation.route_id != "pl"
        assert reservation.route_id in {"ie", "uk"}

    def test_open_route_serves_any_exchange(self) -> None:
        """Spec — default empty ``allowed_exchanges`` means any exchange.

        IE/UK routes with no ``allowed_exchanges`` field at all
        (empty tuple default) are eligible for any exchange. This is
        the back-compat path: existing prod seed entries continue to
        work without any migration.
        """
        pool = EgressPool(self._pl_pinned_config())
        for exchange in ("kraken", "kraken_futures", "polygon"):
            r = pool.reserve(exchange=exchange, purpose="websocket")
            assert r.route_id in {"ie", "uk"}
            r.release()


class TestPrivateTrafficSelection:
    """Tests for private direct-first routing and fallback semantics."""

    @staticmethod
    def _private_config(on_all_quarantined: Literal["wait", "raise"] = "wait") -> EgressPoolConfig:
        """Build direct + public VPN + PL private fallback config.

        Args:
            on_all_quarantined: Pool policy to install.

        Returns:
            EgressPoolConfig used by private routing tests.
        """
        return EgressPoolConfig(
            enabled=True,
            on_all_quarantined=on_all_quarantined,
            private_fallback_route_id="pl",
            routes=[
                RouteConfig(id="default", kind="direct", priority=100),
                RouteConfig(
                    id="ie",
                    kind="socks5",
                    proxy_url="socks5h://x:1081",
                    priority=10,
                ),
                RouteConfig(
                    id="pl",
                    kind="socks5",
                    proxy_url="socks5h://x:1084",
                    priority=5,
                    allowed_exchanges=("walutomat",),
                ),
            ],
        )

    def test_public_selection_keeps_existing_allow_list_policy(self) -> None:
        """Spec — public traffic ignores the private fallback policy.

        Given: direct is lower priority than public VPN routes and PL is
            pinned to Walutomat,
        When: public Kraken traffic reserves a route,
        Then: it uses the existing public selector and picks the IE route.
        """
        pool = EgressPool(self._private_config())
        reservation = pool.reserve(exchange="kraken", purpose="websocket")
        assert reservation.route_id == "ie"
        reservation.release()

    @pytest.mark.parametrize("exchange", ["walutomat", "kraken"])
    def test_public_refuses_only_healthy_private_fallback(self, exchange: str) -> None:
        """The fallback is private even for a public exchange named in its pin."""
        pool = EgressPool(self._private_config())
        now = datetime.now(UTC)
        pool._quarantine_route("default", now + timedelta(seconds=10), "ws-connect-error")
        pool._quarantine_route("ie", now + timedelta(seconds=90), "ws-connect-error")

        assert not pool.has_available(exchange=exchange)
        with pytest.raises(AllRoutesQuarantinedError, match="no public VPN route available"):
            pool.reserve(exchange=exchange, purpose="websocket", preferred_route="pl")
        private = pool.reserve(exchange=exchange, purpose="websocket", traffic_class="private")
        assert private.route_id == "pl"
        private.release()

        pool._quarantine_route("pl", now + timedelta(seconds=20), "ws-connect-error")
        delay = pool.earliest_release_in_seconds(exchange=exchange)
        assert delay is not None
        assert 85.0 <= delay <= 90.0

    def test_unknown_traffic_class_defaults_to_public(self) -> None:
        """Spec — unknown traffic classes are treated as public.

        Given: a private fallback config,
        When: a caller passes an unrecognized traffic class,
        Then: the public route is selected rather than private direct.
        """
        pool = EgressPool(self._private_config())
        reservation = pool.reserve(
            exchange="kraken",
            purpose="websocket",
            traffic_class="mystery",
        )
        assert reservation.route_id == "ie"
        reservation.release()

    def test_private_selection_picks_direct_first(self) -> None:
        """Spec — private traffic uses direct before public VPN routes.

        Given: a healthy direct route and lower-priority SOCKS routes,
        When: private Kraken traffic reserves a route,
        Then: direct is selected regardless of public priority order.
        """
        pool = EgressPool(self._private_config())
        reservation = pool.reserve(
            exchange="kraken",
            purpose="websocket",
            traffic_class="private",
        )
        assert reservation.route_id == "default"
        assert reservation.proxy_url is None
        reservation.release()

    def test_private_selection_falls_back_to_pl_when_direct_quarantined(self) -> None:
        """Spec — private fallback bypasses the route allow-list.

        Given: direct is quarantined and PL is publicly pinned to Walutomat,
        When: private Kraken traffic reserves a route,
        Then: PL is selected even though public Kraken traffic could not use it.
        """
        pool = EgressPool(self._private_config())
        direct = pool.reserve(
            exchange="kraken",
            purpose="websocket",
            traffic_class="private",
        )
        direct.quarantine(120.0, reason="http-429")
        direct.release()

        fallback = pool.reserve(
            exchange="kraken",
            purpose="websocket",
            traffic_class="private",
        )

        assert fallback.route_id == "pl"
        assert fallback.proxy_url == "socks5h://x:1084"
        fallback.release()

    def test_private_wait_mode_uses_all_quarantined_direct_fallback(self) -> None:
        """Spec — private wait mode ignores healthy public-only routes.

        Given: direct and PL private fallback are quarantined while IE is healthy,
        When: private traffic reserves in wait mode,
        Then: the pool returns direct under the all-quarantined wait policy.
        """
        pool = EgressPool(self._private_config(on_all_quarantined="wait"))
        direct = pool.reserve(
            exchange="kraken",
            purpose="websocket",
            traffic_class="private",
        )
        direct.quarantine(120.0, reason="http-429")
        direct.release()
        pl = pool.reserve(
            exchange="kraken",
            purpose="websocket",
            traffic_class="private",
        )
        pl.quarantine(120.0, reason="http-429")
        pl.release()

        fallback = pool.reserve(
            exchange="kraken",
            purpose="websocket",
            traffic_class="private",
        )

        assert fallback.route_id == "default"
        fallback.release()

    def test_private_raise_mode_raises_when_direct_and_pl_unavailable(self) -> None:
        """Spec — private raise mode raises when private routes are unavailable.

        Given: direct and PL private fallback are quarantined while IE is healthy,
        When: private traffic reserves in raise mode,
        Then: AllRoutesQuarantinedError is raised.
        """
        pool = EgressPool(self._private_config(on_all_quarantined="raise"))
        direct = pool.reserve(
            exchange="kraken",
            purpose="websocket",
            traffic_class="private",
        )
        direct.quarantine(120.0, reason="http-429")
        direct.release()
        pl = pool.reserve(
            exchange="kraken",
            purpose="websocket",
            traffic_class="private",
        )
        pl.quarantine(120.0, reason="http-429")
        pl.release()

        with pytest.raises(AllRoutesQuarantinedError):
            pool.reserve(exchange="kraken", purpose="websocket", traffic_class="private")

    def test_private_has_available_and_earliest_release_use_private_routes(self) -> None:
        """Spec — private availability ignores public-only healthy routes.

        Given: direct and PL are quarantined while IE remains healthy,
        When: private availability and release time are queried,
        Then: availability is False and release time is based on private routes.
        """
        pool = EgressPool(self._private_config())
        assert pool.earliest_release_in_seconds(exchange="kraken", traffic_class="private") is None
        direct = pool.reserve(
            exchange="kraken",
            purpose="websocket",
            traffic_class="private",
        )
        direct.quarantine(30.0, reason="http-429")
        direct.release()
        pl = pool.reserve(
            exchange="kraken",
            purpose="websocket",
            traffic_class="private",
        )
        pl.quarantine(90.0, reason="http-429")
        pl.release()

        assert pool.has_available(exchange="kraken", traffic_class="private") is False
        assert pool.has_available(exchange="kraken", traffic_class="public") is True
        earliest = pool.earliest_release_in_seconds(exchange="kraken", traffic_class="private")
        assert earliest is not None
        assert 27.0 <= earliest <= 32.0

    def test_private_without_fallback_honors_wait_mode(self) -> None:
        """Spec — missing private fallback does not invent a private route.

        Given: no ``private_fallback_route_id`` is configured and direct is quarantined,
        When: private traffic reserves in wait mode,
        Then: the all-quarantined direct fallback is returned.
        """
        config = EgressPoolConfig(
            enabled=True,
            routes=[
                RouteConfig(id="default", kind="direct", priority=100),
                RouteConfig(
                    id="ie",
                    kind="socks5",
                    proxy_url="socks5h://x:1081",
                    priority=10,
                ),
            ],
        )
        pool = EgressPool(config)
        direct = pool.reserve(
            exchange="kraken",
            purpose="websocket",
            traffic_class="private",
        )
        direct.quarantine(120.0, reason="http-429")
        direct.release()

        fallback = pool.reserve(
            exchange="kraken",
            purpose="websocket",
            traffic_class="private",
        )

        assert fallback.route_id == "default"
        fallback.release()

    def test_private_direct_reservation_ignores_quarantine_without_pl_fallback(self) -> None:
        """Spec — direct-only private reservation never selects the PL fallback.

        Given: direct is quarantined and PL is healthy,
        When: private direct-only REST traffic reserves a route,
        Then: the direct route is still selected and the active private
            reservation is recorded on direct, not PL.
        """
        pool = EgressPool(self._private_config())
        direct = pool.reserve(
            exchange="kraken",
            purpose="websocket",
            traffic_class="private",
        )
        direct.quarantine(120.0, reason="http-429")
        direct.release()

        reservation = pool.reserve_private_direct(exchange="kraken", purpose="http")
        snapshot = pool.status_snapshot()

        assert reservation.route_id == "default"
        assert [(r.exchange, r.traffic_class) for r in snapshot.routes[0].active_reservations] == [
            ("kraken", "private")
        ]
        assert snapshot.routes[2].active_reservations == []
        reservation.release()

    def test_private_direct_reservation_raises_without_enabled_direct_route(self) -> None:
        """Spec — direct-only private reservation fails when direct is absent.

        Given: a disabled pool object contains only a SOCKS5 route,
        When: private direct-only REST traffic reserves a route,
        Then: the pool raises instead of selecting a VPN fallback.
        """
        config = EgressPoolConfig(
            enabled=False,
            routes=[
                RouteConfig(
                    id="pl",
                    kind="socks5",
                    proxy_url="socks5h://x:1084",
                ),
            ],
        )
        pool = EgressPool(config)

        with pytest.raises(AllRoutesQuarantinedError, match="no direct egress route"):
            pool.reserve_private_direct(exchange="kraken", purpose="http")

    def test_private_fallback_reservation_uses_configured_healthy_route_only(self) -> None:
        """Spec — fallback-only reservation selects PL only while it is healthy.

        Given: PL is configured as the private fallback,
        When: fallback-only REST traffic reserves a route and then PL is quarantined,
        Then: the first call returns PL and the second returns None.
        """
        pool = EgressPool(self._private_config())

        fallback = pool.reserve_private_fallback(exchange="kraken")
        assert fallback is not None
        assert fallback.route_id == "pl"
        assert fallback.proxy_url == "socks5h://x:1084"
        fallback.quarantine(120.0, reason="http-429")
        fallback.release()

        assert pool.reserve_private_fallback(exchange="kraken") is None

    def test_private_fallback_reservation_returns_none_when_unconfigured(self) -> None:
        """Spec — fallback-only reservation does not infer a fallback route.

        Given: a pool has direct and public VPN routes but no private fallback id,
        When: fallback-only REST traffic asks for a route,
        Then: None is returned instead of selecting the public VPN.
        """
        config = EgressPoolConfig(
            enabled=True,
            routes=[
                RouteConfig(id="default", kind="direct", priority=100),
                RouteConfig(
                    id="ie",
                    kind="socks5",
                    proxy_url="socks5h://x:1081",
                    priority=10,
                ),
            ],
        )
        pool = EgressPool(config)

        assert pool.reserve_private_fallback(exchange="kraken") is None

    def test_selection_log_emitted_for_websocket_reserve(self) -> None:
        """Spec — reserve emits one structured WS selection log.

        Given: a private reserve call,
        When: a WebSocket route is selected,
        Then: the log line includes exchange, traffic class, route, fallback,
            proxy, pid, and host fields.
        """
        messages: list[str] = []
        sink_id = logger.add(lambda message: messages.append(str(message)), level="INFO")
        try:
            pool = EgressPool(self._private_config())
            reservation = pool.reserve(
                exchange="kraken",
                purpose="websocket",
                traffic_class="private",
            )
            reservation.release()
        finally:
            logger.remove(sink_id)

        joined = "\n".join(messages)
        assert "egress_pool: selected route" in joined
        assert "exchange=kraken" in joined
        assert "traffic_class=private" in joined
        assert "purpose=websocket" in joined
        assert "route_id=default" in joined
        assert "route_kind=direct" in joined
        assert "is_fallback=False" in joined
        assert "proxy_url=direct" in joined
        assert "pid=" in joined
        assert "host=" in joined


class TestStatusSnapshot:
    """Tests for the operator egress pool status snapshot."""

    @staticmethod
    def _status_config() -> EgressPoolConfig:
        """Build a mixed route config for status snapshot tests.

        Returns:
            EgressPoolConfig with direct, IE, and PL routes.
        """
        return EgressPoolConfig(
            enabled=True,
            private_fallback_route_id="pl",
            routes=[
                RouteConfig(
                    id="default",
                    kind="direct",
                    priority=100,
                    region="host",
                    exit_ip="198.51.100.11",
                    provider="isp",
                ),
                RouteConfig(
                    id="ie",
                    kind="socks5",
                    proxy_url="socks5h://ie:1081",
                    priority=10,
                    allowed_exchanges=("kraken",),
                    region="ie-dub",
                    exit_ip="203.0.113.20",
                    provider="wireguard-ie",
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

    def test_status_snapshot_reports_mixed_routes_and_active_rows(self) -> None:
        """Spec — status snapshot exposes route metadata, health, and reservations.

        Given direct and SOCKS5 routes with mixed metadata and one
            quarantined route,
        When status_snapshot is called with active public/private holds,
        Then the snapshot includes pool policy, route metadata,
            quarantine state, and active reservation tuples.
        """
        pool = EgressPool(self._status_config())
        direct_private = pool.reserve(
            exchange="kraken",
            purpose="websocket",
            traffic_class="private",
        )
        ie_public = pool.reserve(exchange="kraken", purpose="websocket")
        pool._quarantine_route(
            "ie",
            datetime.now(UTC) + timedelta(seconds=60),
            "http-429",
        )
        snapshot = pool.status_snapshot()

        assert snapshot.enabled is True
        assert snapshot.on_all_quarantined == "wait"
        assert snapshot.private_fallback_route_id == "pl"
        assert snapshot.private_on_fallback is False
        direct = snapshot.routes[0]
        ie = snapshot.routes[1]
        pl = snapshot.routes[2]
        assert direct.id == "default"
        assert direct.kind == "direct"
        assert direct.region == "host"
        assert direct.exit_ip == "198.51.100.11"
        assert direct.provider == "isp"
        assert direct.quarantined is False
        assert direct.quarantine_seconds_remaining is None
        assert direct.in_use_count == 1
        assert [(r.exchange, r.traffic_class) for r in direct.active_reservations] == [
            ("kraken", "private")
        ]
        assert ie.id == "ie"
        assert ie.kind == "socks5"
        assert ie.region == "ie-dub"
        assert ie.exit_ip == "203.0.113.20"
        assert ie.provider == "wireguard-ie"
        assert ie.allowed_exchanges == ["kraken"]
        assert ie.quarantined is True
        assert ie.quarantine_seconds_remaining is not None
        assert 55.0 <= ie.quarantine_seconds_remaining <= 60.0
        assert pl.id == "pl"
        assert pl.region is None
        assert pl.exit_ip is None
        assert pl.provider is None
        assert pl.allowed_exchanges == ["walutomat"]
        assert pl.active_reservations == []
        assert [(r.exchange, r.traffic_class) for r in ie.active_reservations] == [
            ("kraken", "public")
        ]
        direct_private.release()
        ie_public.release()

    def test_active_reservation_map_counts_duplicate_tuples(self) -> None:
        """Spec — duplicate active tuples remain visible until all holds release.

        Given two outstanding reservations for the same route/exchange/class,
        When each reservation is released,
        Then in_use_count decrements each time while the active tuple
            remains until the last release.
        """
        pool = EgressPool(_two_route_config())
        first = pool.reserve(exchange="kraken", purpose="websocket")
        second = pool.reserve(exchange="kraken", purpose="websocket")

        held = pool.status_snapshot().routes[1]
        assert held.in_use_count == 2
        assert [(r.exchange, r.traffic_class) for r in held.active_reservations] == [
            ("kraken", "public")
        ]

        first.release()
        one_left = pool.status_snapshot().routes[1]
        assert one_left.in_use_count == 1
        assert [(r.exchange, r.traffic_class) for r in one_left.active_reservations] == [
            ("kraken", "public")
        ]

        second.release()
        empty = pool.status_snapshot().routes[1]
        assert empty.in_use_count == 0
        assert empty.active_reservations == []

    def test_private_on_fallback_true_when_private_hold_is_not_direct(self) -> None:
        """Spec — private_on_fallback tracks active private holds on fallback.

        Given direct is quarantined and PL is the private fallback,
        When private traffic reserves the fallback route,
        Then status_snapshot reports private_on_fallback=True until release.
        """
        pool = EgressPool(self._status_config())
        direct = pool.reserve(
            exchange="kraken",
            purpose="websocket",
            traffic_class="private",
        )
        direct.quarantine(120.0, reason="http-429")
        direct.release()

        fallback = pool.reserve(
            exchange="kraken",
            purpose="websocket",
            traffic_class="private",
        )
        snapshot = pool.status_snapshot()

        assert fallback.route_id == "pl"
        assert snapshot.private_on_fallback is True
        pl = snapshot.routes[2]
        assert [(r.exchange, r.traffic_class) for r in pl.active_reservations] == [
            ("kraken", "private")
        ]

        fallback.release()
        assert pool.status_snapshot().private_on_fallback is False

    def test_http_reserve_updates_status_without_websocket_log_branch(self) -> None:
        """Spec — HTTP reservations update status through the non-WS branch.

        Given an HTTP route reservation,
        When status_snapshot is inspected,
        Then the active tuple is visible and release clears it.
        """
        pool = EgressPool(_two_route_config())
        reservation = pool.reserve(exchange="kraken", purpose="http")

        held = pool.status_snapshot().routes[1]
        assert held.in_use_count == 1
        assert [(r.exchange, r.traffic_class) for r in held.active_reservations] == [
            ("kraken", "public")
        ]

        reservation.release()
        assert pool.status_snapshot().routes[1].active_reservations == []

    def test_websocket_connection_counts_group_by_target_host(self) -> None:
        """Spec — WebSocket reservations count live holds per target host.

        Given two WS reservations for the same route and hostname,
        When status_snapshot is inspected before and after releases,
        Then the connection count decrements with the reservation lifecycle.
        """
        pool = EgressPool(_two_route_config())
        first = pool.reserve(
            exchange="kraken",
            purpose="websocket",
            target_host="WS.KRAKEN.COM",
            connection_kind="ws",
        )
        second = pool.reserve(
            exchange="kraken",
            purpose="websocket",
            target_host="ws.kraken.com",
            connection_kind="ws",
        )

        held = pool.status_snapshot().routes[1].connections
        assert [
            (item.host, item.kind, item.exchange, item.traffic_class, item.count) for item in held
        ] == [("ws.kraken.com", "ws", "kraken", "public", 2)]
        assert held[0].last_seen_at is None

        first.release()
        one_left = pool.status_snapshot().routes[1].connections
        assert one_left[0].count == 1

        second.release()
        assert pool.status_snapshot().routes[1].connections == []

    def test_rest_connection_records_last_seen_after_release(self) -> None:
        """Spec — REST reservations leave a last-seen host row after release.

        Given a REST reservation for a target host,
        When it is released immediately after the call,
        Then the route keeps the host with count zero and a timestamp.
        """
        pool = EgressPool(_two_route_config())
        reservation = pool.reserve(
            exchange="kraken",
            purpose="http",
            target_host="API.KRAKEN.COM",
            connection_kind="rest",
        )

        active = pool.status_snapshot().routes[1].connections
        assert len(active) == 1
        assert active[0].host == "api.kraken.com"
        assert active[0].kind == "rest"
        assert active[0].count == 1
        assert active[0].last_seen_at is not None
        last_seen_at = active[0].last_seen_at

        reservation.release()
        released = pool.status_snapshot().routes[1].connections
        assert len(released) == 1
        assert released[0].count == 0
        assert released[0].last_seen_at == last_seen_at

    def test_target_host_sanitization_rejects_paths_queries_and_controls(self) -> None:
        """Spec — host tracking accepts only lowercase hostnames.

        Given clean hosts and unsafe URL-like or control-character inputs,
        When host normalization and reservation tracking run,
        Then only the safe hostname is retained in snapshots.
        """
        assert normalize_egress_target_host(" API.KRAKEN.COM ") == "api.kraken.com"
        assert normalize_egress_target_host("") is None
        assert normalize_egress_target_host("api.kraken.com/private/Balance") is None
        assert normalize_egress_target_host("api.kraken.com?txid=order-1") is None
        assert normalize_egress_target_host("api.kraken.com\n") is None

        pool = EgressPool(_two_route_config())
        reservation = pool.reserve(
            exchange="kraken",
            purpose="http",
            target_host="api.kraken.com/private/Balance?txid=order-1",
            connection_kind="rest",
        )

        assert pool.status_snapshot().routes[1].connections == []
        reservation.release()

    def test_rest_last_seen_hosts_are_capped_per_route(self) -> None:
        """Spec — REST last-seen host rows are capped per route.

        Given more than sixteen distinct REST target hosts on one route,
        When each reservation is released,
        Then the oldest host is evicted and the newest sixteen remain.
        """
        pool = EgressPool(_two_route_config())
        for index in range(17):
            reservation = pool.reserve(
                exchange="kraken",
                purpose="http",
                target_host=f"api-{index}.kraken.com",
                connection_kind="rest",
            )
            reservation.release()

        hosts = [item.host for item in pool.status_snapshot().routes[1].connections]
        assert len(hosts) == 16
        assert "api-0.kraken.com" not in hosts
        assert "api-16.kraken.com" in hosts

    def test_status_snapshot_marks_expired_quarantine_as_not_quarantined(self) -> None:
        """Spec — expired quarantine deadlines report zero remaining seconds.

        Given a route whose quarantine_until is already in the past,
        When status_snapshot is called,
        Then quarantined is False and remaining seconds is 0.0.
        """
        pool = EgressPool(_two_route_config())
        pool._quarantine_route(
            "default",
            datetime.now(UTC) - timedelta(seconds=10),
            "http-429",
        )

        route = pool.status_snapshot().routes[0]

        assert route.quarantined is False
        assert route.quarantine_seconds_remaining == 0.0

    def test_quarantine_deadline_is_extend_only_and_records_close_marker(self) -> None:
        """Spec — shorter later quarantines do not shorten route quarantine.

        Given: a route is already quarantined until a later deadline,
        When: a shorter close-1015 quarantine is recorded,
        Then: the deadline remains extended and the close marker is captured.
        """
        pool = EgressPool(_two_route_config())
        later = datetime.now(UTC) + timedelta(seconds=60)
        earlier = datetime.now(UTC) + timedelta(seconds=10)

        pool._quarantine_route("default", later, "http-429")
        pool._quarantine_route("default", earlier, "close-1015")
        route = pool.snapshot()[0]

        assert route.quarantine_until == later
        assert route.last_handshake_429_at is not None
        assert route.last_close_1015_at is not None

    def test_active_reservation_decrement_ignores_missing_tuple(self) -> None:
        """Spec — defensive active-map cleanup ignores unknown tuples.

        Given: no active reservation exists for a route/exchange/class tuple,
        When: the cleanup hook is invoked for that tuple,
        Then: the status snapshot remains empty and no count goes negative.
        """
        pool = EgressPool(_two_route_config())

        with pool._lock:
            pool._decrement_active_reservation_locked("default", "kraken", "public")

        route = pool.status_snapshot().routes[0]
        assert route.in_use_count == 0
        assert route.active_reservations == []


class TestReserveAllQuarantined:
    """Tests for ``EgressPool.reserve`` when no route is available."""

    @pytest.mark.parametrize("policy", ["wait", "raise"])
    def test_public_refuses_when_every_vpn_is_quarantined(
        self, policy: Literal["wait", "raise"]
    ) -> None:
        """An enabled direct route cannot satisfy public traffic under either policy.

        Given: A healthy direct route, a quarantined VPN and a disabled VPN,
        When: Public traffic requests the direct route as its preference,
        Then: The pool refuses and never selects direct under either policy.
        """
        config = _two_route_config(on_all_quarantined=policy)
        config.routes.append(
            RouteConfig(
                id="disabled-vpn", kind="socks5", proxy_url="socks5h://egress:1082", enabled=False
            )
        )
        pool = EgressPool(config)
        pool._quarantine_route("wg-uk-1", datetime.now(UTC) + timedelta(seconds=120), "http-429")
        with pytest.raises(AllRoutesQuarantinedError, match="no public VPN route available"):
            pool.reserve(exchange="kraken", purpose="websocket", preferred_route="default")
        assert pool._states["default"].last_pick_at is None

    def test_public_wait_logs_and_accumulates_one_episode_per_exchange(self) -> None:
        """Repeated callers share a timer and completed waits accumulate per exchange."""
        pool = EgressPool(_two_route_config())
        vpn = pool._states["wg-uk-1"]
        unavailable = datetime.now(UTC) + timedelta(seconds=120)
        messages: list[str] = []
        sink_id = logger.add(messages.append, level="WARNING", format="{message}")
        try:
            with patch.object(pool_module, "monotonic", side_effect=[10, 12, 16, 17, 30, 34]):
                vpn.quarantine_until = unavailable
                for exchange in ("kraken", "kraken", "walutomat"):
                    assert not pool.has_available(exchange=exchange, record_wait=True)
                vpn.quarantine_until = None
                assert pool.has_available(exchange="walutomat", record_wait=True)
                pool.reserve(exchange="kraken", purpose="http").release()
                vpn.quarantine_until = unavailable
                assert not pool.has_available(exchange="kraken", record_wait=True)
                vpn.quarantine_until = None
                assert pool.has_available(exchange="kraken", record_wait=True)
        finally:
            logger.remove(sink_id)
        assert pool._public_wait_seconds == {"kraken": 11, "walutomat": 4}
        assert [msg for msg in messages if "wait started" in msg] == [
            "egress_pool: public VPN wait started exchange=kraken\n",
            "egress_pool: public VPN wait started exchange=walutomat\n",
            "egress_pool: public VPN wait started exchange=kraken\n",
        ]
        assert "wait ended exchange=kraken wait_seconds=4 public_vpn_wait_seconds_total=11" in (
            messages[-1]
        )

    def test_public_availability_is_read_only_and_logs_outside_lock(self) -> None:
        """A one-shot check records nothing and real waiter warnings run unlocked."""
        pool = EgressPool(_two_route_config())
        vpn = pool._states["wg-uk-1"]
        vpn.quarantine_until = datetime.now(UTC) + timedelta(seconds=30)

        def verify_unlocked(_message: str, *_args: str | float) -> None:
            """Detect a synchronous warning delivered under the pool's RLock."""
            assert not getattr(pool._lock, "_is_owned")()

        with patch.object(logger, "warning", side_effect=verify_unlocked) as warning:
            assert not pool.has_available(exchange="kraken")
            with pytest.raises(AllRoutesQuarantinedError):
                pool.reserve(exchange="kraken", purpose="http")
            assert not pool.is_waiting_for_public_vpn("kraken")
            warning.assert_not_called()
            assert not pool.has_available(exchange="kraken", record_wait=True)
            assert pool.is_waiting_for_public_vpn("kraken")
            vpn.quarantine_until = None
            assert pool.has_available(exchange="kraken")
            assert pool.is_waiting_for_public_vpn("kraken")
            assert pool.has_available(exchange="kraken", record_wait=True)
            assert not pool.is_waiting_for_public_vpn("kraken")
        assert warning.call_count == 2

    def test_wait_mode_raises_when_no_direct_route(self) -> None:
        """Spec — wait mode without an enabled direct route also raises.

        Disabled-direct + quarantined-socks5 pool: there is nothing
        to fall back to even in wait mode. Defensive — the
        EgressPoolConfig validator should already reject this at
        config time, but the pool itself must also be safe if
        constructed directly (e.g. tests).
        """
        config = EgressPoolConfig(
            enabled=False,
            routes=[
                RouteConfig(
                    id="s",
                    kind="socks5",
                    proxy_url="socks5h://x:1081",
                )
            ],
        )
        pool = EgressPool(config)
        with pytest.raises(AllRoutesQuarantinedError, match="no direct fallback available"):
            pool.reserve(exchange="kraken", purpose="websocket", traffic_class="private")


@pytest.mark.parametrize("reset", [False, True])
def test_empty_public_policy_replacement_discards_wait_state(reset: bool) -> None:
    """Reset and disabled initialization both install an empty pool with fresh state.

    Given: An unpooled public policy with an active Kraken wait episode,
    When: The pool is reset or initialized with the dev opt-in disabled,
    Then: The replacement policy is a fresh pool with no recorded wait episode.
    """
    reset_egress_pool()
    old = public_egress_pool(None)
    assert not old.has_available(exchange="kraken", record_wait=True)
    try:
        if reset:
            reset_egress_pool()
        else:
            settings = MagicMock()
            settings.get_setting.return_value = False
            assert not pool_module.initialize_public_egress_policy(settings)
        current = public_egress_pool(None)
        assert current is not old
        assert not current.is_waiting_for_public_vpn("kraken")
    finally:
        reset_egress_pool()


class TestHasAvailable:
    """Tests for ``EgressPool.has_available``."""

    def test_returns_true_when_route_healthy(self) -> None:
        """Spec — has_available() is True when any route is healthy.

        Given a fresh pool,
        When has_available() is called,
        Then True is returned.
        """
        pool = EgressPool(_two_route_config())
        assert pool.has_available() is True

    def test_returns_false_when_all_quarantined(self) -> None:
        """Spec — has_available() is False when all enabled routes quarantined.

        Given a pool with all routes inside their quarantine window,
        When has_available() is called,
        Then False is returned.
        """
        pool = EgressPool(_two_route_config())
        pool._quarantine_route("wg-uk-1", datetime.now(UTC) + timedelta(seconds=120), "http-429")
        assert pool.has_available() is False

    def test_returns_false_for_disabled_only(self) -> None:
        """Spec — disabled routes are not "available".

        Given a pool with only disabled routes,
        When has_available() is called,
        Then False is returned.
        """
        config = EgressPoolConfig(
            enabled=False,
            routes=[
                RouteConfig(id="d", kind="direct", enabled=False),
            ],
        )
        pool = EgressPool(config)
        assert pool.has_available() is False

    def test_filters_by_exchange_for_pinned_routes(self) -> None:
        """Any healthy VPN is eligible regardless of its exchange pin."""
        config = EgressPoolConfig(
            enabled=False,
            routes=[
                RouteConfig(id="d", kind="direct", enabled=False),
                RouteConfig(
                    id="pl",
                    kind="socks5",
                    proxy_url="socks5h://x:1084",
                    priority=10,
                    allowed_exchanges=("walutomat",),
                ),
            ],
        )
        pool = EgressPool(config)
        assert pool.has_available() is True
        assert pool.has_available(exchange="kraken") is True
        assert pool.has_available(exchange="walutomat") is True


class TestDefensiveBranches:
    """Tests for defensive ``state is None`` early returns.

    These branches defend against pathological scenarios where a
    route_id is unknown to the pool (e.g. a reservation outliving a
    pool reconfiguration). The shim never hits these paths in
    practice; they exist for safety.
    """

    def test_decrement_in_use_ignores_unknown_route(self) -> None:
        """Spec — _decrement_in_use of an unknown route_id is a no-op.

        Given a pool with one route,
        When _decrement_in_use is called with a route_id that does
            not exist,
        Then the call returns without error and existing counts are
            unchanged.
        """
        pool = EgressPool(_two_route_config())
        pool._decrement_in_use("nonexistent-route", "kraken", "public", "ws", None)
        snapshot = pool.snapshot()
        for snap in snapshot:
            assert snap.in_use_count == 0

    def test_active_reservation_helpers_ignore_unknown_route(self) -> None:
        """Spec — active reservation helpers ignore unknown route ids.

        Given a pool with one configured route,
        When active reservation helpers receive a missing route id,
        Then they return without mutating visible route status.
        """
        pool = EgressPool(_two_route_config())
        pool._increment_active_reservation_locked("missing-route", "kraken", "public")
        pool._decrement_active_reservation_locked("missing-route", "kraken", "public")

        snapshot = pool.status_snapshot()

        assert all(route.active_reservations == [] for route in snapshot.routes)

    def test_connection_helpers_ignore_unknown_or_missing_rows(self) -> None:
        """Spec — connection helper safety branches ignore missing state.

        Given a pool with one route,
        When connection helpers receive an unknown route or missing key,
        Then they return without mutating visible route status.
        """
        pool = EgressPool(_two_route_config())
        observed_at = datetime.now(UTC)
        pool._increment_connection_locked(
            "missing-route",
            "kraken",
            "public",
            "ws",
            "ws.kraken.com",
            observed_at,
        )
        pool._decrement_connection_locked(
            "missing-route",
            "kraken",
            "public",
            "ws",
            "ws.kraken.com",
        )
        pool._decrement_connection_locked(
            "default",
            "kraken",
            "public",
            "ws",
            "ws.kraken.com",
        )
        pool._record_rest_last_seen_locked(
            "missing-route",
            ("kraken", "public", "rest", "api.kraken.com"),
            observed_at,
        )

        assert all(route.connections == [] for route in pool.status_snapshot().routes)

    def test_quarantine_route_ignores_unknown_route(self) -> None:
        """Spec — _quarantine_route of an unknown route_id is a no-op.

        Given a pool with one route,
        When _quarantine_route is called with a route_id that does
            not exist,
        Then the call returns without error and no existing quarantine
            timestamps change.
        """
        pool = EgressPool(_two_route_config())
        pool._quarantine_route(
            "nonexistent-route",
            datetime.now(UTC) + timedelta(seconds=60),
            "http-429",
        )
        snapshot = pool.snapshot()
        for snap in snapshot:
            assert snap.quarantine_until is None


class TestEarliestReleaseInSeconds:
    """Tests for ``EgressPool.earliest_release_in_seconds``."""

    def test_returns_none_when_no_quarantines(self) -> None:
        """Spec — returns None when no route is quarantined.

        Given a fresh pool with no quarantines,
        When earliest_release_in_seconds() is called,
        Then None is returned.
        """
        pool = EgressPool(_two_route_config())
        assert pool.earliest_release_in_seconds() is None

    def test_returns_smallest_deadline(self) -> None:
        """Spec — returns the minimum of all quarantine deadlines.

        Given two routes quarantined for 30 s and 90 s,
        When earliest_release_in_seconds() is called,
        Then the result is approximately 30 (allow ±2 s for test latency).
        """
        pool = EgressPool(TestReserveExchangeFilter._pl_pinned_config())
        now = datetime.now(UTC)
        pool._quarantine_route("ie", now + timedelta(seconds=30), "http-429")
        pool._quarantine_route("uk", now + timedelta(seconds=90), "http-429")
        pool._quarantine_route("default", now + timedelta(seconds=5), "http-429")
        earliest = pool.earliest_release_in_seconds()
        assert earliest is not None
        assert 27.0 <= earliest <= 32.0

    def test_returns_zero_when_deadline_already_passed(self) -> None:
        """Spec — past deadlines yield 0.0, not negative.

        Given a quarantine deadline already in the past,
        When earliest_release_in_seconds() is called,
        Then 0.0 is returned.
        """
        pool = EgressPool(_two_route_config())
        pool._quarantine_route(
            "wg-uk-1",
            datetime.now(UTC) - timedelta(seconds=10),
            "http-429",
        )
        result = pool.earliest_release_in_seconds()
        assert result == 0.0

    def test_filters_by_exchange_for_pinned_routes(self) -> None:
        """Another exchange's VPN can become the first available public route."""
        config = EgressPoolConfig(
            enabled=True,
            routes=[
                RouteConfig(id="default", kind="direct", priority=100),
                RouteConfig(
                    id="pl",
                    kind="socks5",
                    proxy_url="socks5h://x:1084",
                    priority=10,
                    allowed_exchanges=("walutomat",),
                ),
            ],
        )
        pool = EgressPool(config)
        pool._quarantine_route(
            "pl",
            datetime.now(UTC) + timedelta(seconds=120),
            "http-429",
        )
        assert pool.earliest_release_in_seconds() is not None
        assert pool.earliest_release_in_seconds(exchange="walutomat") is not None
        assert pool.earliest_release_in_seconds(exchange="kraken") is not None


class TestModuleSingletonState:
    """Tests for ``configure_egress_pool`` + ``get_egress_pool`` + ``reset``."""

    def test_get_returns_none_before_configure(self) -> None:
        """Spec — get_egress_pool() returns None when no pool is configured.

        Given a fresh process (singleton reset by fixture),
        When get_egress_pool() is called,
        Then None is returned.
        """
        assert get_egress_pool() is None

    def test_configure_with_disabled_config_clears_singleton(self) -> None:
        """Spec — configure_egress_pool(enabled=False) sets singleton to None.

        Given a previously configured pool,
        When configure is called with enabled=False,
        Then get_egress_pool() returns None.
        """
        configure_egress_pool(_two_route_config())
        assert get_egress_pool() is not None
        configure_egress_pool(EgressPoolConfig(enabled=False, routes=[]))
        assert get_egress_pool() is None

    def test_configure_replaces_singleton(self) -> None:
        """Spec — successive configures replace the singleton.

        Given a configured pool,
        When configure is called again with a different config,
        Then get_egress_pool() returns the new instance.
        """
        configure_egress_pool(_two_route_config(direct_priority=0))
        first = get_egress_pool()
        configure_egress_pool(_two_route_config(direct_priority=5))
        second = get_egress_pool()
        assert first is not second

    def test_reset_egress_pool_clears(self) -> None:
        """Spec — reset_egress_pool() removes the singleton.

        Given a configured pool,
        When reset_egress_pool() is called,
        Then get_egress_pool() returns None.
        """
        configure_egress_pool(_two_route_config())
        assert get_egress_pool() is not None
        reset_egress_pool()
        assert get_egress_pool() is None


class TestParseEgressPoolSetting:
    """Tests for ``_parse_egress_pool_setting`` boundary handling."""

    def test_dict_input_passes_through(self) -> None:
        """Spec — dict input is returned verbatim.

        Given an already-parsed dict from the settings cache,
        When _parse_egress_pool_setting is called,
        Then the dict is returned unchanged.
        """
        parsed = _parse_egress_pool_setting({"enabled": False})
        assert parsed == {"enabled": False}

    def test_string_input_is_decoded(self) -> None:
        """Spec — JSON string input is decoded to a dict.

        Given a JSON string,
        When _parse_egress_pool_setting is called,
        Then the decoded dict is returned.
        """
        parsed = _parse_egress_pool_setting('{"enabled": true, "routes": []}')
        assert parsed == {"enabled": True, "routes": []}

    def test_malformed_json_returns_none(self) -> None:
        """Spec — invalid JSON returns None (loader logs the error).

        Given a malformed JSON string,
        When _parse_egress_pool_setting is called,
        Then None is returned.
        """
        parsed = _parse_egress_pool_setting("{not json")
        assert parsed is None

    def test_non_dict_json_returns_none(self) -> None:
        """Spec — JSON that decodes to a non-dict value returns None.

        Given a JSON array,
        When _parse_egress_pool_setting is called,
        Then None is returned.
        """
        parsed = _parse_egress_pool_setting("[1, 2, 3]")
        assert parsed is None

    def test_unexpected_type_returns_none(self) -> None:
        """Spec — unknown value types are rejected.

        Given an int (which a misconfigured setting could yield),
        When _parse_egress_pool_setting is called,
        Then None is returned.
        """
        parsed = _parse_egress_pool_setting(42)
        assert parsed is None


class TestExtractProxyHost:
    """Tests for ``_extract_proxy_host`` URL parsing."""

    def test_extract_socks5h_host(self) -> None:
        """Spec — extract host from a standard socks5h URL.

        Given proxy_url="socks5h://snapper-egress:1081",
        When _extract_proxy_host is called,
        Then "snapper-egress" is returned.
        """
        assert _extract_proxy_host("socks5h://snapper-egress:1081") == "snapper-egress"

    def test_extract_socks5h_host_with_credentials(self) -> None:
        """Spec — credentials in URL do not poison the host extraction.

        Given proxy_url="socks5h://u:p@host:1081",
        When _extract_proxy_host is called,
        Then "host" is returned (urlsplit drops the userinfo).
        """
        assert _extract_proxy_host("socks5h://u:p@host:1081") == "host"

    def test_extract_returns_none_when_no_host(self) -> None:
        """Spec — URLs without a host component return None.

        Given proxy_url="socks5h:///path",
        When _extract_proxy_host is called,
        Then None is returned.
        """
        assert _extract_proxy_host("socks5h:///") is None

    def test_extract_returns_none_on_parse_error(self) -> None:
        """Spec — malformed URLs that raise ValueError yield None.

        Given an invalid IPv6 URL (urlsplit raises ValueError),
        When _extract_proxy_host is called,
        Then None is returned (the except path is taken).
        """
        assert _extract_proxy_host("socks5h://[invalid::ipv6") is None


@pytest.mark.asyncio
class TestPreflightRoutes:
    """Async preflight tests — DNS lookup, python-socks check, route override."""

    async def test_direct_routes_pass_through_unchanged(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Spec — direct routes need no preflight work.

        Given a config with one direct route AND a SOCKS5 route
            whose DNS + SOCKS5 greeting are mocked to succeed,
        When _preflight_routes runs,
        Then the direct route survives untouched (enabled=True).
        """

        async def fake_getaddrinfo(*args: object, **kwargs: object) -> list[object]:
            return [("af_inet", "sock_stream", 0, "", ("127.0.0.1", 1081))]

        loop = MagicMock()
        loop.getaddrinfo = fake_getaddrinfo

        def fake_get_running_loop() -> MagicMock:
            return loop

        async def fake_open_connection(host: object, port: object) -> tuple[Any, Any]:
            class _R:
                async def readexactly(self, _n: int) -> bytes:
                    return b"\x05\x00"

            class _W:
                def write(self, _d: bytes) -> None: ...
                async def drain(self) -> None: ...
                def close(self) -> None: ...
                async def wait_closed(self) -> None: ...

            return _R(), _W()

        monkeypatch.setattr(pool_module.asyncio, "get_running_loop", fake_get_running_loop)
        monkeypatch.setattr(pool_module.asyncio, "open_connection", fake_open_connection)
        config = _two_route_config()
        effective, quarantined = await _preflight_routes(config)
        direct_route = next(r for r in effective.routes if r.kind == "direct")
        assert direct_route.enabled is True
        assert quarantined == []

    async def test_socks5_route_auto_disabled_when_python_socks_missing(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Spec — missing python_socks disables all SOCKS5 routes.

        Given importlib.util.find_spec returns None for "python_socks",
        When _preflight_routes runs on a config with a SOCKS5 route,
        Then the SOCKS5 route's effective enabled flag is False.
        """

        def fake_find_spec(name: str) -> object | None:
            if name == "python_socks":
                return None
            return MagicMock()

        monkeypatch.setattr(pool_module.importlib.util, "find_spec", fake_find_spec)
        config = _two_route_config()
        effective, quarantined = await _preflight_routes(config)
        socks_route = next(r for r in effective.routes if r.kind == "socks5")
        assert socks_route.enabled is False
        assert quarantined == []

    @pytest.mark.parametrize("error_type", [OSError, TimeoutError])
    async def test_socks5_route_quarantined_on_dns_failure(
        self,
        monkeypatch: pytest.MonkeyPatch,
        error_type: type[OSError],
    ) -> None:
        """Spec — DNS resolution failure quarantines the SOCKS5 route.

        Given asyncio.getaddrinfo raises OSError for the socks5 host
            AND python_socks is importable (otherwise the route would
            be auto-disabled BEFORE the DNS check runs),
        When _preflight_routes runs,
        Then the SOCKS5 route stays enabled and is scheduled for retry.
        """

        async def fake_getaddrinfo(*args: object, **kwargs: object) -> list[object]:
            raise error_type("simulated DNS failure")

        loop = MagicMock()
        loop.getaddrinfo = fake_getaddrinfo

        def fake_get_running_loop() -> MagicMock:
            return loop

        def fake_find_spec(name: str) -> object | None:
            if name == "python_socks":
                return MagicMock()
            return None

        monkeypatch.setattr(pool_module.asyncio, "get_running_loop", fake_get_running_loop)
        monkeypatch.setattr(pool_module.importlib.util, "find_spec", fake_find_spec)
        config = _two_route_config()
        effective, quarantined = await _preflight_routes(config)
        socks_route = next(r for r in effective.routes if r.kind == "socks5")
        assert socks_route.enabled is True
        assert quarantined == ["wg-uk-1"]

    async def test_socks5_route_with_resolvable_host_survives(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        r"""Spec — resolvable SOCKS5 host + healthy listener keeps enabled=True.

        Given successful getaddrinfo + SOCKS5 greeting (b"\x05\x00")
            + python_socks importable,
        When _preflight_routes runs,
        Then the socks5 route stays enabled.
        """

        async def fake_getaddrinfo(*args: object, **kwargs: object) -> list[object]:
            return [("af_inet", "sock_stream", 0, "", ("127.0.0.1", 1081))]

        loop = MagicMock()
        loop.getaddrinfo = fake_getaddrinfo

        def fake_get_running_loop() -> MagicMock:
            return loop

        def fake_find_spec(name: str) -> object | None:
            if name == "python_socks":
                return MagicMock()
            return None

        async def fake_open_connection(host: object, port: object) -> tuple[Any, Any]:
            class _R:
                async def readexactly(self, _n: int) -> bytes:
                    return b"\x05\x00"

            class _W:
                def write(self, _d: bytes) -> None: ...
                async def drain(self) -> None: ...
                def close(self) -> None: ...
                async def wait_closed(self) -> None: ...

            return _R(), _W()

        monkeypatch.setattr(pool_module.asyncio, "get_running_loop", fake_get_running_loop)
        monkeypatch.setattr(pool_module.importlib.util, "find_spec", fake_find_spec)
        monkeypatch.setattr(pool_module.asyncio, "open_connection", fake_open_connection)
        config = _two_route_config()
        effective, quarantined = await _preflight_routes(config)
        socks_route = next(r for r in effective.routes if r.kind == "socks5")
        assert socks_route.enabled is True
        assert quarantined == []

    async def test_no_warning_when_socks5_missing_and_no_socks_routes(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Spec — pure-direct config with python-socks missing is silent.

        Given python_socks is not importable AND the config has no
            SOCKS5 routes,
        When _preflight_routes runs,
        Then no warning is logged and the direct routes survive.
            Covers the branch where ``any_socks`` is False so the
            warning block is skipped.
        """

        def fake_find_spec(name: str) -> object | None:
            if name == "python_socks":
                return None
            return MagicMock()

        monkeypatch.setattr(pool_module.importlib.util, "find_spec", fake_find_spec)
        config = EgressPoolConfig(
            enabled=True,
            routes=[RouteConfig(id="d", kind="direct")],
        )
        effective, quarantined = await _preflight_routes(config)
        assert all(r.enabled for r in effective.routes)
        assert quarantined == []

    async def test_already_disabled_route_passes_through(self) -> None:
        """Spec — preflight does not re-enable explicitly disabled routes.

        Given a SOCKS5 route with enabled=False already,
        When _preflight_routes runs,
        Then the route stays disabled (no DNS lookup attempted).
        """
        config = EgressPoolConfig(
            enabled=False,
            routes=[
                RouteConfig(
                    id="s",
                    kind="socks5",
                    proxy_url="socks5h://x:1081",
                    enabled=False,
                )
            ],
        )
        effective, quarantined = await _preflight_routes(config)
        assert effective.routes[0].enabled is False
        assert quarantined == []


@pytest.mark.asyncio
class _GreetingWriter:
    """Writer stub for the SOCKS5 greeting probe that discards every call."""

    def write(self, _data: bytes) -> None:
        """Accept the greeting bytes."""

    async def drain(self) -> None:
        """Pretend the greeting was flushed."""

    def close(self) -> None:
        """Pretend the socket closed."""

    async def wait_closed(self) -> None:
        """Pretend the close completed."""


class _GreetingReader:
    """Reader stub that returns a fixed greeting reply or ends the stream early."""

    def __init__(self, reply: bytes | None) -> None:
        """Store the reply, where ``None`` means the listener closes mid-reply."""
        self._reply = reply

    async def readexactly(self, n: int) -> bytes:
        """Return the stored reply, or raise ``IncompleteReadError`` when it is ``None``."""
        if self._reply is None:
            raise asyncio.IncompleteReadError(partial=b"\x05", expected=n)
        return self._reply


def _install_greeting_probe(monkeypatch: pytest.MonkeyPatch, reply: bytes | None) -> None:
    """Patch DNS, the TCP dial and python-socks discovery for one greeting reply.

    Args:
        monkeypatch: Pytest fixture used to install the fakes.
        reply: Bytes the listener answers with, or ``None`` to close mid-reply.
    """

    async def fake_open_connection(
        host: object, port: object
    ) -> tuple[_GreetingReader, _GreetingWriter]:
        return _GreetingReader(reply), _GreetingWriter()

    async def fake_getaddrinfo(*_a: object, **_kw: object) -> list[object]:
        return [("af_inet", "sock_stream", 0, "", ("127.0.0.1", 1081))]

    loop = MagicMock()
    loop.getaddrinfo = fake_getaddrinfo
    monkeypatch.setattr(pool_module.asyncio, "get_running_loop", lambda: loop)
    monkeypatch.setattr(pool_module.asyncio, "open_connection", fake_open_connection)
    monkeypatch.setattr(
        pool_module.importlib.util,
        "find_spec",
        lambda name: MagicMock() if name == "python_socks" else None,
    )


class TestSocks5GreetingProbe:
    """Tests for the SOCKS5 listener reachability probe.

    Closes the degraded-ready gap: even when DNS resolves to the
    sidecar host, the pool must NOT admit a route whose TCP listener
    is absent or doesn't speak SOCKS5.
    """

    async def test_socks5_route_with_reachable_listener_stays_enabled(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        r"""Spec — when the SOCKS5 listener responds correctly, route stays enabled.

        Given a SOCKS5 route whose listener replies with the canonical
            ``\x05\x00`` greeting reply,
        When _preflight_one_route runs,
        Then the route's enabled flag stays True.
        """

        async def fake_open_connection(host: object, port: object) -> tuple[Any, Any]:
            class _R:
                async def readexactly(self, n: int) -> bytes:
                    return b"\x05\x00"

            class _W:
                def write(self, _data: bytes) -> None: ...
                async def drain(self) -> None: ...
                def close(self) -> None: ...
                async def wait_closed(self) -> None: ...

            return _R(), _W()

        async def fake_getaddrinfo(*_a: object, **_kw: object) -> list[object]:
            return [("af_inet", "sock_stream", 0, "", ("127.0.0.1", 1081))]

        loop = MagicMock()
        loop.getaddrinfo = fake_getaddrinfo

        def fake_get_running_loop() -> MagicMock:
            return loop

        def fake_find_spec(name: str) -> object | None:
            if name == "python_socks":
                return MagicMock()
            return None

        monkeypatch.setattr(pool_module.asyncio, "get_running_loop", fake_get_running_loop)
        monkeypatch.setattr(pool_module.asyncio, "open_connection", fake_open_connection)
        monkeypatch.setattr(pool_module.importlib.util, "find_spec", fake_find_spec)
        config = _two_route_config()
        effective, quarantined = await _preflight_routes(config)
        socks_route = next(r for r in effective.routes if r.kind == "socks5")
        assert socks_route.enabled is True
        assert quarantined == []

    async def test_socks5_route_quarantined_when_listener_refused(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Spec — TCP connection refused → route quarantined.

        Given asyncio.open_connection raises ConnectionRefusedError on
            the SOCKS5 probe AND DNS resolves AND python_socks installed,
        When _preflight_one_route runs,
        Then the SOCKS5 route stays enabled and is scheduled for retry.
        """

        async def fake_open_connection(host: object, port: object) -> tuple[Any, Any]:
            raise ConnectionRefusedError("simulated closed listener")

        async def fake_getaddrinfo(*_a: object, **_kw: object) -> list[object]:
            return [("af_inet", "sock_stream", 0, "", ("127.0.0.1", 1081))]

        loop = MagicMock()
        loop.getaddrinfo = fake_getaddrinfo

        def fake_get_running_loop() -> MagicMock:
            return loop

        def fake_find_spec(name: str) -> object | None:
            if name == "python_socks":
                return MagicMock()
            return None

        monkeypatch.setattr(pool_module.asyncio, "get_running_loop", fake_get_running_loop)
        monkeypatch.setattr(pool_module.asyncio, "open_connection", fake_open_connection)
        monkeypatch.setattr(pool_module.importlib.util, "find_spec", fake_find_spec)
        config = _two_route_config()
        effective, quarantined = await _preflight_routes(config)
        socks_route = next(r for r in effective.routes if r.kind == "socks5")
        assert socks_route.enabled is True
        assert quarantined == ["wg-uk-1"]

    async def test_socks5_route_quarantined_on_probe_timeout(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Spec — open_connection timeout → route quarantined.

        Given asyncio.open_connection never returns (hangs past
            _SOCKS5_PROBE_TIMEOUT_S),
        When _preflight_one_route runs,
        Then the route is quarantined.
        """

        async def fake_open_connection(host: object, port: object) -> tuple[Any, Any]:
            await asyncio.sleep(10.0)
            return MagicMock(), MagicMock()

        async def fake_getaddrinfo(*_a: object, **_kw: object) -> list[object]:
            return [("af_inet", "sock_stream", 0, "", ("127.0.0.1", 1081))]

        loop = MagicMock()
        loop.getaddrinfo = fake_getaddrinfo

        def fake_get_running_loop() -> MagicMock:
            return loop

        def fake_find_spec(name: str) -> object | None:
            if name == "python_socks":
                return MagicMock()
            return None

        monkeypatch.setattr(pool_module.asyncio, "get_running_loop", fake_get_running_loop)
        monkeypatch.setattr(pool_module.asyncio, "open_connection", fake_open_connection)
        monkeypatch.setattr(pool_module.importlib.util, "find_spec", fake_find_spec)
        monkeypatch.setattr(pool_module, "_SOCKS5_PROBE_TIMEOUT_S", 0.01)
        config = _two_route_config()
        effective, quarantined = await _preflight_routes(config)
        socks_route = next(r for r in effective.routes if r.kind == "socks5")
        assert socks_route.enabled is True
        assert quarantined == ["wg-uk-1"]

    async def test_socks5_route_quarantined_on_wrong_greeting_reply(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        r"""Spec — non-SOCKS5 reply → route quarantined.

        Given the listener accepts the TCP connection but replies with
            something other than ``\x05\x00`` (e.g. an HTTP server
            mistakenly listening on the SOCKS5 port),
        When _preflight_one_route runs,
        Then the route is quarantined.
        """
        _install_greeting_probe(monkeypatch, b"HT")
        config = _two_route_config()
        effective, quarantined = await _preflight_routes(config)
        socks_route = next(r for r in effective.routes if r.kind == "socks5")
        assert socks_route.enabled is True
        assert quarantined == ["wg-uk-1"]

    async def test_socks5_route_quarantined_on_short_greeting_reply(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Spec — listener closes mid-greeting → route quarantined.

        Given the listener accepts the TCP connection but closes before
            sending the full 2-byte greeting reply,
        When _preflight_one_route runs,
        Then the route is quarantined (IncompleteReadError path).
        """
        _install_greeting_probe(monkeypatch, None)
        config = _two_route_config()
        effective, quarantined = await _preflight_routes(config)
        socks_route = next(r for r in effective.routes if r.kind == "socks5")
        assert socks_route.enabled is True
        assert quarantined == ["wg-uk-1"]

    async def test_socks5_route_auto_disabled_when_proxy_url_has_no_port(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Spec — proxy_url without explicit port → route auto-disabled.

        We require an explicit port because the sidecar binds per-tunnel
        port numbers; defaulting would mask operator misconfig. We can't
        construct a portless URL through RouteConfig validation, so this
        test mutates the route post-construction.

        Given a socks5h URL whose extracted port is None,
        When _preflight_one_route runs,
        Then the route is auto-disabled with a logged warning.
        """

        def fake_find_spec(name: str) -> object | None:
            if name == "python_socks":
                return MagicMock()
            return None

        monkeypatch.setattr(pool_module.importlib.util, "find_spec", fake_find_spec)
        monkeypatch.setattr(pool_module, "_extract_proxy_port", lambda _url: None)
        config = _two_route_config()
        effective, quarantined = await _preflight_routes(config)
        socks_route = next(r for r in effective.routes if r.kind == "socks5")
        assert socks_route.enabled is False
        assert quarantined == []


class TestExtractProxyPort:
    """Tests for ``_extract_proxy_port`` URL parsing."""

    def test_extract_explicit_port(self) -> None:
        """Spec — extract numeric port from standard socks5h URL.

        Given proxy_url="socks5h://snapper-egress:1081",
        When _extract_proxy_port is called,
        Then 1081 is returned.
        """
        assert _extract_proxy_port("socks5h://snapper-egress:1081") == 1081

    def test_extract_returns_none_when_no_port(self) -> None:
        """Spec — URL without explicit port returns None.

        Given proxy_url="socks5h://host",
        When _extract_proxy_port is called,
        Then None is returned (operator must specify the port).
        """
        assert _extract_proxy_port("socks5h://host") is None

    def test_extract_returns_none_on_invalid_port(self) -> None:
        """Spec — invalid (out-of-range) port → None.

        Given proxy_url with a port value urllib cannot parse,
        When _extract_proxy_port is called,
        Then None is returned.
        """
        assert _extract_proxy_port("socks5h://host:99999999999999999") is None

    def test_extract_returns_none_on_urlsplit_error(self) -> None:
        """Spec — URL that triggers urlsplit ValueError → None.

        Given an invalid IPv6 URL (urlsplit raises ValueError),
        When _extract_proxy_port is called,
        Then None is returned (the except path is taken).
        """
        assert _extract_proxy_port("socks5h://[invalid::ipv6") is None


@pytest.mark.asyncio
class TestPreflightOneRoute:
    """Branch-coverage tests for ``_preflight_one_route`` edge cases."""

    async def test_direct_route_skips_dns(self) -> None:
        """Direct routes stay unchanged and skip DNS."""
        route = RouteConfig(id="d", kind="direct")
        result = await _preflight_one_route(MagicMock(), route, True)
        assert result == "keep"

    async def test_socks5_with_no_proxy_url_when_python_socks_ok(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Spec — socks5 with missing proxy_url at preflight is disabled.

        This branch is defensive — the Pydantic validator rejects
        socks5 routes without proxy_url, but if a future change ever
        bypasses validation, preflight catches the missing URL.
        """
        route = RouteConfig(
            id="s",
            kind="socks5",
            proxy_url="socks5h://x:1081",
        )
        broken = route.model_copy(update={"proxy_url": None})
        loop = MagicMock()
        result = await _preflight_one_route(loop, broken, True)
        assert result == "disable"

    async def test_socks5_with_unparseable_proxy_url(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Spec — proxy_url whose host can't be extracted disables the route.

        Given proxy_url that yields no host (via urlsplit), preflight
        auto-disables the route without raising.
        """
        route = RouteConfig(
            id="s",
            kind="socks5",
            proxy_url="socks5h://x:1081",
        )
        broken = route.model_copy(update={"proxy_url": "socks5h:///"})
        loop = MagicMock()
        result = await _preflight_one_route(loop, broken, True)
        assert result == "disable"


@pytest.mark.asyncio
class TestInitializeEgressPool:
    """End-to-end tests for ``initialize_egress_pool``."""

    @pytest.mark.parametrize(
        ("raw_pool", "opt_in", "expected_warnings"),
        [
            (None, False, 1),
            ("{invalid JSON", False, 1),
            ({"enabled": True, "routes": []}, False, 1),
            ({"enabled": False}, False, 1),
            (_two_route_config().model_dump(mode="json"), False, 0),
            (None, True, 0),
        ],
        ids=["absent", "invalid-json", "invalid-schema", "disabled", "enabled", "dev-opt-in"],
    )
    async def test_startup_warns_once_when_public_egress_has_no_pool_or_opt_in(
        self,
        raw_pool: object,
        opt_in: bool,
        expected_warnings: int,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Warn once for an unpooled process that must wait, including across reinitialization."""
        service = MagicMock()
        service.get_setting.side_effect = {
            "egress_pool": raw_pool,
            "public_direct_allowed": opt_in,
        }.get

        async def keep_config(config: EgressPoolConfig) -> tuple[EgressPoolConfig, list[str]]:
            """Keep valid routes for this policy test without making network requests."""
            return config, []

        monkeypatch.setattr(pool_module, "_preflight_routes", keep_config)
        messages: list[str] = []
        sink = logger.add(messages.append, level="WARNING", format="{level} {message}")
        try:
            for _ in range(2):
                await initialize_egress_pool(service)
        finally:
            logger.remove(sink)
        warning = (
            "WARNING no egress_pool configured: public market data will wait for a VPN route; "
            "set public_direct_allowed=true on dev hosts only\n"
        )
        assert messages.count(warning) == expected_warnings

    @pytest.mark.parametrize(
        "raw_pool",
        [
            None,
            "{invalid JSON",
            {"enabled": True, "routes": []},
            {"enabled": False},
            {"enabled": True, "routes": [{"id": "default", "kind": "direct"}]},
        ],
        ids=["absent", "invalid-json", "invalid-schema", "disabled", "exhausted"],
    )
    @pytest.mark.parametrize("opt_in", [None, False, "true", 1, True])
    async def test_missing_public_vpn_requires_an_explicit_boolean_to_go_direct(
        self, raw_pool: object, opt_in: object
    ) -> None:
        """Only the standalone JSON boolean permits direct public reservations."""
        service = MagicMock()
        service.get_setting.side_effect = {
            "egress_pool": raw_pool,
            "public_direct_allowed": opt_in,
        }.get
        messages: list[str] = []
        sink = logger.add(messages.append, level="WARNING", format="{level} {message}")
        try:
            public = public_egress_pool(await initialize_egress_pool(service))
            if opt_in is True:
                assert public.has_available(exchange="kraken")
                for _ in range(2):
                    reservation = public.reserve(exchange="kraken", purpose="http")
                    assert reservation.route_id == "public-dev-direct"
                    assert reservation.proxy_url is None
                    reservation.release()
            else:
                assert not public.has_available(exchange="kraken")
                with pytest.raises(
                    AllRoutesQuarantinedError, match="no public VPN route available"
                ):
                    public.reserve(exchange="kraken", purpose="http")
        finally:
            logger.remove(sink)
        ip_warnings = [line for line in messages if "host's own IP" in line]
        if opt_in is True:
            assert len(ip_warnings) == 2
            assert ip_warnings[0].startswith(
                "WARNING egress_pool: dev-only public_direct_allowed=true"
            )
            assert ip_warnings[1].startswith(
                "WARNING egress_pool: public direct fallback exchange=kraken"
            )
        else:
            assert ip_warnings == []

    async def test_transient_preflight_quarantine_releases_and_ends_public_wait(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An enabled VPN recovers in the same pool after its startup deadline."""
        start = datetime(2026, 11, 27, tzinfo=UTC)
        clock = MagicMock(wraps=datetime)
        clock.now.return_value = start
        monotonic_clock = MagicMock(return_value=10.0)
        monkeypatch.setattr(pool_module, "datetime", clock)
        monkeypatch.setattr(pool_module, "monotonic", monotonic_clock)
        monkeypatch.setattr(pool_module.importlib.util, "find_spec", lambda _name: object())
        monkeypatch.setattr(
            asyncio.get_running_loop(), "getaddrinfo", AsyncMock(side_effect=OSError("DNS down"))
        )
        service = MagicMock()
        service.get_setting.return_value = _two_route_config().model_dump(mode="json")
        pool = await initialize_egress_pool(service)

        assert pool is not None
        assert get_egress_pool() is pool
        vpn = pool.snapshot()[1]
        assert vpn.enabled
        assert vpn.quarantine_until == start + timedelta(seconds=30)
        assert vpn.last_handshake_429_at is None
        assert vpn.last_close_1015_at is None
        assert pool.earliest_release_in_seconds(exchange="kraken") == 30.0
        assert pool.has_available(exchange="kraken", traffic_class="private")

        messages: list[str] = []
        sink = logger.add(messages.append, level="WARNING", format="{message}")
        try:
            assert not pool.has_available(exchange="kraken", record_wait=True)
            with pytest.raises(AllRoutesQuarantinedError, match="no public VPN route available"):
                pool.reserve(exchange="kraken", purpose="websocket")
            clock.now.return_value = vpn.quarantine_until
            monotonic_clock.return_value = 40.0
            assert pool.earliest_release_in_seconds(exchange="kraken") == 0.0
            assert pool.has_available(exchange="kraken")
            reservation = pool.reserve(exchange="kraken", purpose="websocket")
            assert reservation.route_id == vpn.id
            reservation.release()
        finally:
            logger.remove(sink)

        assert messages == [
            "egress_pool: public VPN wait started exchange=kraken\n",
            (
                "egress_pool: public VPN wait ended exchange=kraken wait_seconds=30.0 "
                "public_vpn_wait_seconds_total=30.0\n"
            ),
        ]

    async def test_returns_none_when_setting_missing(self) -> None:
        """Spec — missing setting key disables the pool.

        Given a settings service with no egress_pool key,
        When initialize_egress_pool runs,
        Then it returns None and get_egress_pool() is None.
        """
        service = MagicMock()
        service.get_setting = MagicMock(return_value=None)
        result = await initialize_egress_pool(service)
        assert result is None
        assert get_egress_pool() is None

    async def test_returns_none_when_setting_is_disabled(self) -> None:
        """Spec — explicit enabled=False disables the pool.

        Given a service returning enabled=False,
        When initialize_egress_pool runs,
        Then it returns None.
        """
        service = MagicMock()
        service.get_setting = MagicMock(return_value={"enabled": False, "routes": []})
        result = await initialize_egress_pool(service)
        assert result is None

    async def test_returns_pool_when_enabled(self) -> None:
        """Spec — well-formed enabled config produces a pool.

        Given an enabled config with one direct route,
        When initialize_egress_pool runs,
        Then a pool with size=1 is returned + matches get_egress_pool().
        """
        service = MagicMock()
        service.get_setting = MagicMock(
            return_value={
                "enabled": True,
                "routes": [{"id": "d", "kind": "direct"}],
            }
        )
        result = await initialize_egress_pool(service)
        assert result is not None
        assert result.size() == 1
        assert get_egress_pool() is result

    async def test_returns_none_on_invalid_json_string(self) -> None:
        """Spec — malformed JSON string returns None.

        Given a setting value that fails json.loads,
        When initialize_egress_pool runs,
        Then None is returned and the singleton stays cleared.
        """
        service = MagicMock()
        service.get_setting = MagicMock(return_value="{not json")
        result = await initialize_egress_pool(service)
        assert result is None
        assert get_egress_pool() is None

    async def test_returns_none_on_validation_error(self) -> None:
        """Spec — Pydantic validation failure disables the pool.

        Given a config that fails EgressPoolConfig validation
        (enabled=True with no direct route),
        When initialize_egress_pool runs,
        Then None is returned.
        """
        service = MagicMock()
        service.get_setting = MagicMock(
            return_value={
                "enabled": True,
                "routes": [
                    {
                        "id": "s",
                        "kind": "socks5",
                        "proxy_url": "socks5h://x:1081",
                    }
                ],
            }
        )
        result = await initialize_egress_pool(service)
        assert result is None

    async def test_accepts_setting_value_as_json_string(self) -> None:
        """Spec — JSON-string-formatted setting value is decoded.

        Given a setting whose value is a JSON string (as stored in DB),
        When initialize_egress_pool runs,
        Then the pool is built successfully.
        """
        payload = json.dumps(
            {
                "enabled": True,
                "routes": [{"id": "d", "kind": "direct"}],
            }
        )
        service = MagicMock()
        service.get_setting = MagicMock(return_value=payload)
        result = await initialize_egress_pool(service)
        assert result is not None
        assert result.size() == 1


@pytest.mark.parametrize("check_availability", [False, True])
def test_dev_direct_warns_again_after_a_public_vpn_recovers(check_availability: bool) -> None:
    """Prefer the usable public VPN and warn at each new per-exchange fallback.

    Given: A pool with dev direct enabled and an initially usable public VPN,
    When: Kraken and Walutomat fall back during quarantine, the VPN briefly
        recovers, and Kraken falls back again,
    Then: Each exchange warns once per fallback episode, and Kraken warns again
        after the VPN recovery.
    """
    pool = EgressPool(TestPrivateTrafficSelection._private_config(), public_direct_allowed=True)
    deadline = datetime.now(UTC) + timedelta(seconds=90)
    messages: list[str] = []
    sink = logger.add(messages.append, level="WARNING", format="{message}")
    try:
        pool.reserve(exchange="kraken", purpose="http").release()
        pool._quarantine_route("ie", deadline, "http-connect-error")
        pool.reserve(exchange="kraken", purpose="http").release()
        pool.reserve(exchange="kraken", purpose="http").release()
        pool.reserve(exchange="walutomat", purpose="http").release()
        pool._states["ie"].quarantine_until = None
        if check_availability:
            assert pool.has_available(exchange="kraken", record_wait=True)
        else:
            vpn = pool.reserve(exchange="kraken", purpose="http")
            assert vpn.route_id == "ie"
            vpn.release()
        pool._quarantine_route("ie", deadline, "http-connect-error")
        pool.reserve(exchange="kraken", purpose="http").release()
    finally:
        logger.remove(sink)

    assert [line.split("exchange=")[1].split()[0] for line in messages] == [
        "kraken",
        "walutomat",
        "kraken",
    ]


def test_dev_direct_has_separate_state_from_configured_private_routes() -> None:
    """A dev direct failure cannot quarantine a configured direct route.

    Given: Dev direct is enabled and a configured private route uses the preferred
        ID of the dev public route,
    When: A public reservation is quarantined,
    Then: The separately named public route is unavailable and the configured
        private direct route remains usable without a release deadline.
    """
    config = EgressPoolConfig(
        enabled=True,
        private_fallback_route_id="public-dev-direct",
        routes=[RouteConfig(id="public-dev-direct", kind="direct")],
    )
    pool = EgressPool(config, public_direct_allowed=True)
    public = pool.reserve(exchange="kraken", purpose="http")
    assert public.route_id == "public-dev-direct-1"
    public.quarantine(30.0, reason="http-connect-error")
    public.release()

    assert not pool.has_available(exchange="kraken")
    assert pool.earliest_release_in_seconds(exchange="kraken") is not None
    assert pool.has_available(exchange="kraken", traffic_class="private")
    assert pool.earliest_release_in_seconds(exchange="kraken", traffic_class="private") is None
    private = pool.reserve(exchange="kraken", purpose="websocket", traffic_class="private")
    assert private.route_id == "public-dev-direct"
    private.release()


def test_configuring_then_clearing_pool_preserves_dev_direct_opt_in() -> None:
    """Pool reconfiguration retains the explicit process policy until it is overridden.

    Given: A configured pool with the dev direct opt-in enabled,
    When: The pool is reconfigured and then cleared without a policy override,
    Then: Public requests can still reserve the unpooled dev route until an
        explicit override disables it.
    """
    config = _two_route_config()
    assert configure_egress_pool(config, public_direct_allowed=True) is not None
    unpooled = public_egress_pool(None)
    reconfigured = configure_egress_pool(config)
    assert reconfigured is not None
    assert reconfigured.size() == len(config.routes) + 1

    disabled = config.model_copy(update={"enabled": False})
    assert configure_egress_pool(disabled) is None
    assert get_egress_pool() is None
    assert public_egress_pool(None) is unpooled
    reservation = public_egress_pool(get_egress_pool()).reserve(exchange="kraken", purpose="http")
    assert reservation.route_id == "public-dev-direct"
    assert reservation.proxy_url is None
    reservation.release()

    assert configure_egress_pool(disabled, public_direct_allowed=False) is None
    assert not public_egress_pool(None).has_available(exchange="kraken")


@pytest.mark.parametrize("already_configured", [False, True])
@pytest.mark.parametrize("supplied_service", [False, True])
async def test_maintenance_loads_startup_pool_or_reuses_existing_pool(
    already_configured: bool, supplied_service: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A standalone job loads settings and an API job preserves its pool identity.

    Given: A maintenance job with or without an installed pool and supplied settings,
    When: The job asks for a pool,
    Then: It reuses the existing pool or initializes one with the supplied or
        newly loaded settings service.
    """
    existing = configure_egress_pool(_two_route_config()) if already_configured else None
    settings = MagicMock(db_url="sqlite://", zmq_broker_xsub="tcp://broker:5555")
    service = MagicMock()
    load_service = AsyncMock(return_value=service)
    initialize = AsyncMock()
    monkeypatch.setattr(pool_module, "get_settings_service", load_service)
    monkeypatch.setattr(pool_module, "initialize_egress_pool", initialize)

    await ensure_maintenance_egress_pool(settings, service if supplied_service else None)

    if already_configured:
        assert get_egress_pool() is existing
        initialize.assert_not_awaited()
    else:
        initialize.assert_awaited_once_with(service)
    if already_configured or supplied_service:
        load_service.assert_not_awaited()
    else:
        load_service.assert_awaited_once_with("sqlite://", "tcp://broker:5555")


@pytest.mark.parametrize("raw", [None, "{broken", {"enabled": True, "routes": []}])
async def test_invalid_or_absent_pool_config_clears_installed_pool(raw: object) -> None:
    """Any early refusal to install a new config clears the old routes.

    Given: An installed pool and a missing or invalid replacement setting,
    When: Pool initialization reads the replacement,
    Then: It returns None and clears the previously installed pool.
    """
    assert configure_egress_pool(_two_route_config()) is not None
    settings = MagicMock()
    settings.get_setting.return_value = raw
    try:
        assert await initialize_egress_pool(settings) is None
        assert get_egress_pool() is None
    finally:
        reset_egress_pool()


async def test_public_route_report_during_timeout_cancellation() -> None:
    """Ignore route updates while the timeout is cancelling its owner.

    Given: A public network timeout that expires at the next event-loop turn,
    When: The cancelling operation reports VPN loss during cleanup,
    Then: The expired timer is left alone and normal timeout propagation completes.
    """
    with pytest.raises(TimeoutError):
        async with public_egress_timeout(0):
            try:
                await asyncio.sleep(0)
            finally:
                report_public_route_availability(False)


async def test_public_route_report_after_owner_exits() -> None:
    """An SDK child can report route changes after its startup scope exits.

    Given: A child inheriting the parent task's public timeout callback,
    When: The child reports VPN loss after the parent has exited its timeout,
    Then: The child finishes without rescheduling the closed timer.
    """
    released = asyncio.Event()

    async def report_after_release() -> None:
        """Report VPN loss after the parent releases the barrier."""
        await released.wait()
        report_public_route_availability(False)

    async with public_egress_timeout(1):
        child = asyncio.create_task(report_after_release())
    released.set()
    await child


class TestSafelyInitializeEgressPool:
    """Best-effort wrapper shared by the API lifespan and feed publishers."""

    @pytest.mark.asyncio
    async def test_invokes_initialize_with_service(self) -> None:
        """Verify the wrapper runs the preflight with the settings_service.

        Given: A settings service and a successful preflight,
        When: safely_initialize_egress_pool is awaited,
        Then: initialize_egress_pool is awaited once with that service.
        """
        service = MagicMock()
        with patch.object(
            pool_module, "initialize_egress_pool", new_callable=AsyncMock
        ) as init_mock:
            await safely_initialize_egress_pool(service)
        init_mock.assert_awaited_once_with(service)

    @pytest.mark.asyncio
    async def test_swallows_preflight_exception(self) -> None:
        """Verify a failed preflight is logged but never propagates.

        Given: initialize_egress_pool raises,
        When: safely_initialize_egress_pool is awaited,
        Then: No exception escapes and no pool is installed.
        """
        with patch.object(
            pool_module,
            "initialize_egress_pool",
            new_callable=AsyncMock,
            side_effect=RuntimeError("simulated preflight failure"),
        ):
            await safely_initialize_egress_pool(MagicMock())
