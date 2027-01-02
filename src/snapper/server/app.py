"""FastAPI application factory and REST API endpoints.

This module provides the main FastAPI application factory ``create_app()``
and REST API endpoints for the Snapper trading dashboard.

Application Components:
    - **Lifespan management**: Database connections, ZMQ bridge, process manager.
    - **Authentication**: JWT tokens, CSRF protection, WebSocket auth.
    - **REST endpoints**: Health, candles, orders, signals, executions, positions.
    - **WebSocket**: Real-time market data streaming via ZMQ bridge.
    - **Static files**: Frontend dashboard served from ``frontend/dist``.

Lifespan Events:
    On startup:
        1. Initialize SettingsService with database access
        2. Configure TokenManager, CSRFManager, WsTokenService
        3. Discover and autostart registered processes
        4. Start ZMQ-to-WebSocket bridge

    On shutdown:
        1. Stop ZMQ bridge and all processes
        2. Cleanup WebSocket connections
        3. Dispose database connections

Example:
    Running the server::

        from snapper.server.app import create_app
        import uvicorn

        app = create_app()
        uvicorn.run(app, host="0.0.0.0", port=8000)

    Or via CLI::

        snapper server --host 0.0.0.0 --port 8000
"""

import asyncio
import datetime as dt
import os
import uuid
from collections.abc import AsyncGenerator
from collections.abc import Callable
from collections.abc import Iterator
from contextlib import asynccontextmanager
from contextlib import contextmanager
from dataclasses import asdict
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from functools import partial
from typing import Annotated
from typing import Any
from typing import cast
from uuid import UUID
from uuid import uuid7

import zmq
import zmq.asyncio
from fastapi import APIRouter
from fastapi import Depends
from fastapi import FastAPI
from fastapi import HTTPException
from fastapi import Query
from fastapi import Request
from fastapi import Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from loguru import logger
from slowapi.errors import RateLimitExceeded
from slowapi.middleware import SlowAPIMiddleware

from snapper.api.auth.services.ws_token_service import WsTokenService
from snapper.api.auth.services.ws_token_service import get_ws_token_service
from snapper.api.schemas.data_responses import CandleListResponse
from snapper.api.schemas.data_responses import ContinuousCandleListResponse
from snapper.api.schemas.data_responses import ContractListResponse
from snapper.api.schemas.data_responses import ExchangeListResponse
from snapper.api.schemas.data_responses import ExecutionListResponse
from snapper.api.schemas.data_responses import FrontMonthResponse
from snapper.api.schemas.data_responses import InstrumentCapabilityListResponse
from snapper.api.schemas.data_responses import InstrumentDetailListResponse
from snapper.api.schemas.data_responses import InstrumentListResponse
from snapper.api.schemas.data_responses import OrderListResponse
from snapper.api.schemas.data_responses import PortfolioAccountStateListResponse
from snapper.api.schemas.data_responses import PositionListResponse
from snapper.api.schemas.data_responses import RelatedInstrumentsResponse
from snapper.api.schemas.data_responses import SignalListResponse
from snapper.api.schemas.data_responses import UnderlyingAssetListResponse
from snapper.api.schemas.data_responses import UnderlyingInstrumentListResponse
from snapper.api.schemas.data_responses import VenueFeeScheduleListResponse
from snapper.api.schemas.health import ConnectionStats
from snapper.api.schemas.health import GapDetectionStats
from snapper.api.schemas.health import GapStats
from snapper.api.schemas.health import HealthCheckData
from snapper.api.schemas.health import HealthCheckResponse
from snapper.api.schemas.health import HealthTopics
from snapper.api.schemas.health import LivenessData
from snapper.api.schemas.health import LivenessResponse
from snapper.api.schemas.health import RestRateData
from snapper.api.schemas.health import RestRateExchangeStats
from snapper.api.schemas.health import RestRateResponse
from snapper.api.schemas.health import SubscriptionsStats
from snapper.api.schemas.health import TopicMetricSnapshot
from snapper.api.schemas.health import WebSocketStats
from snapper.api.schemas.health import WsStatsConfig
from snapper.api.schemas.health import WsStatsData
from snapper.api.schemas.health import WsStatsResponse
from snapper.api.schemas.health import ZmqBridgeStats
from snapper.api.schemas.health import ZmqComponents
from snapper.api.schemas.health import ZmqConfig
from snapper.api.schemas.health import ZmqHealthData
from snapper.api.schemas.health import ZmqHealthResponse
from snapper.api.schemas.market_cache import CachedCandle
from snapper.api.schemas.market_cache import CachedCandlesPayload
from snapper.api.schemas.market_cache import CachedCandlesResponse
from snapper.api.schemas.process import ProcessStatus
from snapper.api.schemas.process import StrategyStatusPayload
from snapper.api.schemas.process import SystemStatusData
from snapper.api.schemas.process import SystemStatusResponse
from snapper.application.ai_research.trigger import AiResearchTriggerService
from snapper.application.ai_review.maintenance import AiReviewMaintenanceService
from snapper.application.ai_review.service import AiReviewService
from snapper.application.ai_review.service import get_ai_review_service
from snapper.application.ai_review.watchdog import AiDelegateWatchdog
from snapper.application.backtest.worker_limits import BACKTEST_WORKER_WALL_TIMEOUT_S
from snapper.application.data_quality.trade_integrity import TradeIntegrityWatchdog
from snapper.application.db_stats.snapshotter import DbStatsSnapshotter
from snapper.application.db_stats.snapshotter import (
    resolve_disabled as _resolve_db_metrics_disabled,
)
from snapper.application.market_data_watchdog.feed_lag_listener import FeedLagListener
from snapper.application.market_data_watchdog.watchdog import MarketDataWatchdog
from snapper.application.notify.android_runtime import android_runtime_lifespan
from snapper.application.portfolio.account_view import build_portfolio_account_state
from snapper.application.portfolio.pnl_snapshotter import PortfolioPnlSnapshotter
from snapper.application.portfolio.pnl_snapshotter_config import (
    resolve_enabled as _resolve_pnl_snapshotter_enabled,
)
from snapper.application.portfolio.reconciliation_view import build_portfolio_reconciliation_view
from snapper.application.process_manager.launcher import TRADER_COORDINATOR_PROCESS
from snapper.application.process_manager.launcher import ProcessLauncherService
from snapper.application.process_manager.registry import discover_processes
from snapper.application.retention.scheduler import RetentionScheduler
from snapper.application.services.candle_query import (
    VALID_TIMEFRAMES as _CANDLE_QUERY_VALID_TIMEFRAMES,
)
from snapper.application.services.candle_query import CacheUnavailableError
from snapper.application.services.candle_query import CandleQueryResult
from snapper.application.services.candle_query import CandleQueryRow
from snapper.application.services.candle_query import CandleReadPolicy
from snapper.application.services.candle_query import densify_range_result
from snapper.application.services.candle_query import fetch_cache_only as fetch_cache_only_candles
from snapper.application.services.candle_query import fetch_candles as fetch_candle_query
from snapper.application.services.candle_query import fetch_db_only as fetch_db_only_candles
from snapper.application.services.candle_query import fetch_db_range as fetch_db_range_candles
from snapper.application.services.continuous_contract_builder import ContinuousContractBuilder
from snapper.application.services.market_cache import MarketCacheService
from snapper.application.services.market_persist_policy import MarketPersistPolicy
from snapper.application.services.market_stats import MarketStatsWorker
from snapper.application.services.settings import SettingsService
from snapper.application.services.settings import get_settings_service
from snapper.application.system_metrics.snapshotter import SystemMetricsSnapshotter
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.updaters.symbols.futures_refresh import futures_spec_refresh_lifespan
from snapper.auth.client_compatibility import adapt_account_state_for_client_contract
from snapper.auth.dependencies import CSRFManager
from snapper.auth.dependencies import get_csrf_manager
from snapper.auth.dependencies import require_permission
from snapper.auth.dependencies import validate_csrf_token
from snapper.auth.domain.permissions import Permission
from snapper.auth.routes import router as auth_router
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.auth.scope_grant_service import ScopeGrantService
from snapper.auth.scope_grant_service import get_scope_grant_service
from snapper.auth.tokens import TokenManager
from snapper.auth.tokens import WebSocketTokenRotator
from snapper.auth.tokens import get_token_manager
from snapper.auth.user_service import UserService
from snapper.auth.user_service import get_user_service
from snapper.auth.websocket_auth import WebSocketAuthManager
from snapper.auth.websocket_auth import get_ws_auth_manager
from snapper.config.settings import AppSettings
from snapper.config.settings import get_settings
from snapper.config.settings import get_settings_with_service
from snapper.config.settings_routes import router as settings_router
from snapper.core.event_loop_watchdog import event_loop_watchdog
from snapper.core.partitioning import ShardOwnership
from snapper.core.types import AllExchange
from snapper.core.types import ComponentStatusEnum
from snapper.core.types import ExchangeEnum
from snapper.core.types import HealthStatus
from snapper.core.types import HealthStatusEnum
from snapper.core.types import MarketDataExchange
from snapper.core.types import OrderExchange
from snapper.core.types import RelationshipTypeEnum
from snapper.core.types import SpawnerProcessStatus
from snapper.core.types import SpawnerProcessStatusEnum
from snapper.data.backtest_repository import BacktestRepository
from snapper.data.repository import Repository
from snapper.data.repository import dispose_repositories
from snapper.data.repository import get_repository
from snapper.data.repository_types import ContinuousCandleRow
from snapper.data.repository_types import InstrumentContractRow
from snapper.data.repository_types import InstrumentRelatedRow
from snapper.data.repository_types import InstrumentUnderlyingRow
from snapper.data.repository_types import OrderRow
from snapper.data.repository_types import UnderlyingAssetRow
from snapper.infrastructure.network.egress_observability import EgressSnapshotPublisher
from snapper.infrastructure.network.egress_observability import resolve_egress_container_id
from snapper.infrastructure.network.egress_pool import safely_initialize_egress_pool
from snapper.infrastructure.rest.tracker import get_rest_call_tracker
from snapper.infrastructure.symbols.mapper import SymbolMapperService
from snapper.interface.websocket.connection_manager import WebSocketConnectionManager
from snapper.interface.websocket.helpers import build_allowed_origins
from snapper.mcp.oauth.transport import MCPOAuthTransport
from snapper.mcp.server import build_mcp_app
from snapper.mcp.server import normalize_mcp_mount_path
from snapper.messaging.infrastructure.gap_detector import GapDetectorStats
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.infrastructure.publisher import build_audit_publisher
from snapper.messaging.infrastructure.publisher import shutdown_audit_publisher
from snapper.messaging.schemas.data import ORDER_TERM_FIELDS
from snapper.messaging.schemas.data import CandleData
from snapper.messaging.schemas.data import ContinuousCandleData
from snapper.messaging.schemas.data import ContinuousSeriesPartialResponse
from snapper.messaging.schemas.data import ContractData
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import FrontMonthData
from snapper.messaging.schemas.data import InstrumentCapabilityData
from snapper.messaging.schemas.data import InstrumentDetailData
from snapper.messaging.schemas.data import OrderData
from snapper.messaging.schemas.data import PositionData
from snapper.messaging.schemas.data import RelatedInstrumentData
from snapper.messaging.schemas.data import RelatedInstrumentsGroup
from snapper.messaging.schemas.data import RelatedInstrumentsPayloadData
from snapper.messaging.schemas.data import RelatedInstrumentsSelected
from snapper.messaging.schemas.data import RelatedInstrumentsUnderlying
from snapper.messaging.schemas.data import RollPointDetail
from snapper.messaging.schemas.data import SignalData
from snapper.messaging.schemas.data import UnderlyingAssetData
from snapper.messaging.schemas.data import UnderlyingInstrumentData
from snapper.messaging.schemas.data import VenueFeeScheduleData
from snapper.messaging.security.command_signing import command_signing_key
from snapper.server._locale_utils import resolve_caller_default_language
from snapper.server.access_log import install_access_log_redaction
from snapper.server.ai_agent_usage_routes import router as ai_agent_usage_router
from snapper.server.ai_delegate_routes import AiIntegrationDisabledError
from snapper.server.ai_delegate_routes import ai_integration_disabled_handler
from snapper.server.ai_delegate_routes import router as ai_delegate_router
from snapper.server.ai_researcher_routes import router as ai_researcher_router
from snapper.server.ai_review_routes import router as ai_review_router
from snapper.server.alert_default_routes import router as alert_default_router
from snapper.server.alerts_routes import router as alerts_router
from snapper.server.android_device_routes import router as android_device_router
from snapper.server.authenticated_websocket import create_authenticated_websocket_router
from snapper.server.backtest_routes import router as backtest_router
from snapper.server.command_ack_registry import ProcessCommandAckRegistry
from snapper.server.credential_routes import router as credential_router
from snapper.server.dependencies import get_caps_enforcer_dependency
from snapper.server.dependencies import get_repository_dependency
from snapper.server.device_routes import router as device_router
from snapper.server.egress_health_routes import router as egress_health_router
from snapper.server.egress_snapshot_cache import EgressSnapshotCache
from snapper.server.execution_plan_routes import router as execution_plan_router
from snapper.server.futures_keeper_routes import router as futures_keeper_router
from snapper.server.json_body import patch_openapi
from snapper.server.live_halt_routes import router as live_halt_router
from snapper.server.live_loss_routes import router as live_loss_router
from snapper.server.market_cache_routes import router as market_cache_router
from snapper.server.market_coverage_routes import router as market_coverage_router
from snapper.server.market_feed_health_routes import router as market_feed_health_router
from snapper.server.market_view_routes import router as market_view_router
from snapper.server.mcp_oauth_routes import OAuthProtocolError
from snapper.server.mcp_oauth_routes import build_oauth_service
from snapper.server.mcp_oauth_routes import oauth_protocol_error_handler
from snapper.server.mcp_oauth_routes import router as mcp_oauth_router
from snapper.server.mcp_oauth_routes import unsupported_router as mcp_oauth_unsupported_router
from snapper.server.metrics_routes import router as metrics_router
from snapper.server.oauth_no_store_middleware import OAuthNoStoreFastAPI
from snapper.server.operator_routes import router as operator_router
from snapper.server.order_proposal_routes import router as order_proposal_router
from snapper.server.order_routes import router as order_router
from snapper.server.paired_execution_routes import router as paired_execution_router
from snapper.server.pnl_read_guard import finish_pnl_reads
from snapper.server.portfolio_timeline_routes import router as portfolio_timeline_router
from snapper.server.position_cycle_routes import router as position_cycle_router
from snapper.server.position_display import build_position_payloads
from snapper.server.position_financing import with_position_financing
from snapper.server.process_routes import router as process_router
from snapper.server.provenance_middleware import ClientProvenanceMiddleware
from snapper.server.rate_limiting import limiter
from snapper.server.remote_summary_cache import RemoteSummaryCache
from snapper.server.scope_grant_routes import router as scope_grant_router
from snapper.server.scoping import resolve_readable_wallets
from snapper.server.scoping import tradable_wallet_operator_pairs
from snapper.server.strategy_routes import router as strategy_router
from snapper.server.trailing_stop_routes import router as trailing_stop_router
from snapper.server.wallet_routes import router as wallet_router
from snapper.utils.logging import set_log_context

API_PREFIX = "/api"
_INTERNAL_SERVER_ERROR_DESCRIPTION = "Internal server error"
_UNDERLYING_NOT_FOUND_DESCRIPTION = "Underlying not found"
_EGRESS_SNAPSHOT_STALE_MULTIPLIER = 3.0


def handle_rate_limit_exceeded(request: Request, exc: Exception) -> Response:
    """Return 429 response when rate limit is exceeded.

    Args:
        request: Incoming HTTP request.
        exc: Rate limit exceeded exception.

    Returns:
        JSON response with 429 status code and retry-after header.
    """
    detail = getattr(exc, "detail", str(exc))
    resp = Response(f"Rate limit exceeded: {detail}", status_code=429)
    retry_after = getattr(request.state, "view_rate_limit", None)
    if retry_after:
        resp.headers["Retry-After"] = str(retry_after)
    return resp


def get_settings_dependency() -> AppSettings:
    """FastAPI dependency for application settings.

    Returns:
        Cached AppSettings instance (bootstrap only, no DB access).
    """
    return get_settings()


async def _initialize_settings_service(settings: AppSettings) -> SettingsService:
    """Initialize and configure SettingsService with ZMQ synchronization.

    Args:
        settings: Bootstrap application settings.

    Returns:
        Initialized SettingsService instance.
    """
    settings_service = await get_settings_service(
        settings.db_url,
        settings.zmq_broker_xsub,
    )
    logger.info("AppSettings initialized with database access (cached, ZMQ-synced)")
    return settings_service


def _configure_auth_services(settings_service: SettingsService) -> None:
    """Configure authentication services with SettingsService.

    Args:
        settings_service: Initialized SettingsService instance.
    """
    token_manager = get_token_manager()
    token_manager.set_settings_service(settings_service)
    logger.info("TokenManager initialized with database settings")
    csrf_manager = get_csrf_manager()
    csrf_manager.set_settings_service(settings_service)
    logger.info("CSRFManager initialized with database settings")
    ws_token_service = get_ws_token_service()
    ws_token_service.set_settings_service(settings_service)
    logger.info("WsTokenService initialized with database settings")


def _build_user_service_publisher(
    zmq_broker_xsub: str,
) -> tuple[MessagePublisher, zmq.asyncio.Context]:
    """Open a fresh ZMQ PUB socket for `admin.user_deactivated` fanout.

    UserService is the SOLE publisher of `admin.user_deactivated`.
    Created
    here and disposed in the lifespan `finally` so the broker side never
    sees a half-closed socket between requests.
    Per the broker contract documented in
    `snapper.config.bootstrap.BootstrapSettingsLoader` and the
    `ZmqBrokerProcess` proxy, publishers connect to the broker's XSUB
    endpoint (publishers ──[connect]──> XSUB ── proxy ── XPUB
    ──[connect]──> Subscribers). Wiring the PUB socket to the XPUB
    endpoint silently drops every message.

    Args:
        zmq_broker_xsub: Address of the broker's XSUB endpoint
            (publishers connect here per the broker contract).

    Returns:
        Tuple of `(MessagePublisher, zmq.asyncio.Context)`. The context
        is returned so the lifespan can `term()` it on shutdown.
    """
    return build_audit_publisher(zmq_broker_xsub)


def _shutdown_user_service_publisher(app: FastAPI) -> None:
    """Close UserService's `admin.user_deactivated` publisher socket.

    Mirrors `SettingsService.shutdown` ordering: clear all four
    singleton publisher references (UserService, ScopeGrantService,
    AiReviewService and WebSocketAuthManager share the same socket by
    design) so any in-flight `deactivate_user` / `revoke_grant` /
    `handle_caps_violation_bus_message` /
    `_publish_delegate_offline` call observes a None publisher
    (graceful degradation), then close the socket and terminate the
    context. ``contextlib.suppress(Exception)`` mirrors the
    `SettingsService.shutdown` resilience contract.
    """
    get_user_service().set_msg_publisher(None)
    get_scope_grant_service().set_msg_publisher(None)
    get_ai_review_service().set_msg_publisher(None)
    get_ws_auth_manager().set_msg_publisher(None)
    caps_enforcer_for_shutdown = _safe_get_caps_enforcer()
    if caps_enforcer_for_shutdown is not None:
        caps_enforcer_for_shutdown.set_msg_publisher(None)
    publisher = getattr(app.state, "user_service_publisher", None)
    context = getattr(app.state, "user_service_publisher_context", None)
    shutdown_audit_publisher(publisher, context)
    app.state.user_service_publisher = None
    app.state.user_service_publisher_context = None


async def _close_databases() -> None:
    """Let the last P&L read close its own connections, then close the server's."""
    await finish_pnl_reads()
    await dispose_repositories()


def _clear_runtime_singletons() -> None:
    """Clear process-local auth and settings singletons during app shutdown."""
    for singleton_cls in (
        SymbolMapperService,
        WebSocketAuthManager,
        WebSocketTokenRotator,
        UserService,
        ScopeGrantService,
        AiReviewService,
        WsTokenService,
        CSRFManager,
        TokenManager,
        SettingsService,
    ):
        try:
            singleton_cls.clear_instance()
        except Exception:
            continue


async def _reconcile_stale_backtests(app: FastAPI, *, expired_only: bool = False) -> None:
    """Settle unfinished backtest runs at boot or after their runtime limit.

    Args:
        app: FastAPI application instance.
        expired_only: Keep workers within their runtime budget and shutdown grace.
    """
    try:
        repo: Repository = get_repository_dependency()
        bt_repo = BacktestRepository(cast(Any, repo).session_factory)
        tracker: SequenceTracker = app.state.rest_tracker
        now = datetime.now(UTC)
        count = await bt_repo.reconcile_stale_runs(
            bus_time=now,
            session_id=tracker.session_id,
            sequence_id=tracker.next_sequence("backtest_reconcile"),
            expired_before=now - _BACKTEST_RECOVERY_AGE if expired_only else None,
        )
        if count > 0:
            logger.info("Reconciled {} stale backtest run(s)", count)
    except Exception as exc:
        logger.warning("Backtest reconciliation failed (non-fatal): {}", exc)


_BACKTEST_RECOVERY_AGE = timedelta(seconds=BACKTEST_WORKER_WALL_TIMEOUT_S + 120)


async def _reconcile_expired_backtests(app: FastAPI) -> None:
    """Retry after a database outage and recover abandoned shared API workers."""
    while True:
        await asyncio.sleep(60)
        await _reconcile_stale_backtests(app, expired_only=True)


@asynccontextmanager
async def _backtest_recovery(app: FastAPI, *, shared_api: bool) -> AsyncGenerator[None]:
    """Sweep stale rows and keep recovery running for the application lifespan."""
    await _reconcile_stale_backtests(app, expired_only=shared_api)
    recovery = asyncio.create_task(_reconcile_expired_backtests(app))
    try:
        yield
    finally:
        recovery.cancel()
        await asyncio.gather(recovery, return_exceptions=True)


_TRADFI_EXPIRY_ALERT_WINDOW_DAYS = 14


async def _warn_on_tradfi_near_expiry(settings: AppSettings) -> None:
    """Log WARN for each configured TradFi default symbol near expiry.

     Mandates a 14-day expiry alert. Operators must
    rotate the ``AppSettings.instruments[KRAKEN_EQUITIES]`` default list
    before contracts drop below that window; this check turns the
    docstring-only guidance into a runtime signal on every server
    restart so the operator sees the warning in startup logs.
    The check is best-effort: any query failure is logged at WARN and
    swallowed so a partially-initialised database cannot prevent
    application startup.

    Args:
        settings: Application settings; the KRAKEN_EQUITIES default
            list is sourced from ``settings.instruments``.
    """
    try:
        exchange = str(ExchangeEnum.KRAKEN_EQUITIES)
        defaults = settings.instruments.get(exchange, [])
        if not defaults:
            return
        repo: Repository = get_repository_dependency()
        now = datetime.now(UTC)
        threshold = now + timedelta(days=_TRADFI_EXPIRY_ALERT_WINDOW_DAYS)
        detail_rows = await repo.get_exchange_instruments_detail(exchange=exchange, as_of=now)
        for row in detail_rows:
            if row["symbol"] not in defaults:
                continue
            expiry_at = row["expiry_at"]
            if expiry_at is None:
                continue
            if expiry_at <= threshold:
                days_remaining = max(0, (expiry_at - now).days)
                logger.warning(
                    "TradFi default symbol {} expires in {} day(s) "
                    "(expiry_at={}); rotate AppSettings.instruments["
                    "KRAKEN_EQUITIES] per docs/operations.md 'Kraken "
                    "Equities (TradFi) market data' section.",
                    row["symbol"],
                    days_remaining,
                    expiry_at.isoformat(),
                )
    except Exception as exc:
        logger.warning("TradFi expiry check failed (non-fatal): {}", exc)


async def _start_system_metrics_snapshotter(
    app: FastAPI,
    *,
    db_url: str | None = None,
    msg_publisher: MessagePublisher | None = None,
) -> None:
    """Build + start the :class:`SystemMetricsSnapshotter` singleton.

    The attribute is assigned to ``app.state`` ONLY after a successful
    :meth:`SystemMetricsSnapshotter.start` call (no half-initialized
    object can bypass the route layer's 503 fallback).
    On any exception, the attribute is left absent and the route layer
    falls through to HTTP 503 ``"system metrics snapshotter not
    available"``. Failure does NOT block the rest of the lifespan
    startup; the app still serves other endpoints.

    Args:
        app: FastAPI application instance whose ``state`` will hold the
            singleton on successful start.
        db_url: Primary database URL; its cached engine is injected so the
            DB-pool tile reports the primary pool's utilization. ``None``
            (tests) leaves pool metrics ``None``.
        msg_publisher: Optional shared ZMQ publisher used for host disk
            heartbeats. ``None`` preserves metrics-only startup.
    """
    try:
        engine = get_repository(db_url).engine if db_url is not None else None
        if msg_publisher is None:
            snapshotter = SystemMetricsSnapshotter(engine=engine)
        else:
            snapshotter = SystemMetricsSnapshotter(engine=engine, msg_publisher=msg_publisher)
        await snapshotter.start()
    except Exception:
        logger.exception(
            "SystemMetricsSnapshotter startup failed — metrics endpoints will return 503"
        )
        return
    app.state.system_metrics_snapshotter = snapshotter
    logger.info("SystemMetricsSnapshotter started (eager sample buffered)")


async def _stop_system_metrics_snapshotter(app: FastAPI) -> None:
    """Stop the :class:`SystemMetricsSnapshotter` singleton if attached.

    Tolerates partial-init state where startup failed before the
    attribute was assigned.

    Args:
        app: FastAPI application instance.
    """
    snapshotter: SystemMetricsSnapshotter | None = getattr(
        app.state, "system_metrics_snapshotter", None
    )
    if snapshotter is None:
        return
    await snapshotter.stop()


def _trade_built_candle_exchanges(settings: AppSettings) -> frozenset[str]:
    """Return the exchanges whose live candles are built here but refilled by the venue.

    Args:
        settings: Application settings, read on every call.

    Returns:
        Kraken spot in ``trade_built`` mode, otherwise nothing.
    """
    if settings.spot_candle_source != "trade_built":
        return frozenset()
    return frozenset({str(ExchangeEnum.KRAKEN)})


async def _start_market_data_watchdog(
    app: FastAPI,
    *,
    db_url: str,
    msg_publisher: MessagePublisher | None = None,
    live_candle_exchanges: Callable[[], frozenset[str]] | None = None,
    zmq_broker_xpub: str = "",
) -> None:
    """Build + start the :class:`MarketDataWatchdog`.

    The ``app.state`` attribute (pre-initialised to ``None`` at
    lifespan entry) is assigned ONLY after a successful
    :meth:`MarketDataWatchdog.start` call. Failure logs and does NOT
    block the rest of the lifespan startup — the app still serves; the
    watchdog is simply absent (the same contract as the metrics
    snapshotter).

    Args:
        app: FastAPI application instance whose ``state`` will hold
            the watchdog on successful start.
        db_url: SQLAlchemy URL for the freshness-query repository.
        msg_publisher: Shared ZMQ publisher for the synthetic silence
            heartbeats. ``None`` degrades to detection + logging only.
        live_candle_exchanges: Exchanges whose candles must also come from
            live trades, read on every tick.
        zmq_broker_xpub: Broker XPUB endpoint with the feed heartbeats that
            show how late a feed is. Empty leaves that check out.
    """
    try:
        watchdog = MarketDataWatchdog(
            repo=get_repository(db_url),
            msg_publisher=msg_publisher,
        )
        if live_candle_exchanges is not None:
            watchdog.require_live_candles(live_candle_exchanges)
        if zmq_broker_xpub:
            watchdog.watch_feed_lag(FeedLagListener(zmq_broker_xpub))
        await watchdog.start()
    except Exception:
        logger.exception("MarketDataWatchdog startup failed — exchange-silence alerting is offline")
        return
    app.state.market_data_watchdog = watchdog
    logger.info("MarketDataWatchdog started")


async def _stop_market_data_watchdog(app: FastAPI) -> None:
    """Stop the :class:`MarketDataWatchdog` if attached.

    Tolerates partial-init state where startup failed before the
    attribute was assigned.

    Args:
        app: FastAPI application instance.
    """
    watchdog: MarketDataWatchdog | None = getattr(app.state, "market_data_watchdog", None)
    if watchdog is None:
        return
    await watchdog.stop()


def _start_trade_integrity_watchdog(
    app: FastAPI,
    *,
    db_url: str,
    settings: AppSettings,
    msg_publisher: MessagePublisher | None = None,
) -> None:
    """Build and start the shared trade-integrity watchdog on instance zero.

    The durable cursors and worklog are deployment-wide state, so exactly
    one coordinator owns recurrence. Startup remains fail-soft and attaches
    state only after the watchdog task is created.

    Args:
        app: FastAPI application whose state holds the watchdog.
        db_url: SQLAlchemy URL for the durable monitor repository.
        settings: Runtime coordinator partition identity.
        msg_publisher: Shared publisher for synthetic health frames.
    """
    if settings.coordinator_instance_id != 0:
        logger.info(
            "Skipping TradeIntegrityWatchdog on coordinator instance {}/{}; instance 0 owns it",
            settings.coordinator_instance_id,
            settings.coordinator_instance_count,
        )
        return
    try:
        watchdog = TradeIntegrityWatchdog(
            repo=get_repository(db_url),
            msg_publisher=msg_publisher,
        )
        watchdog.start()
    except Exception:
        logger.exception(
            "TradeIntegrityWatchdog startup failed — integrity baseline monitoring is offline"
        )
        return
    app.state.trade_integrity_watchdog = watchdog
    logger.info("TradeIntegrityWatchdog started")


async def _stop_trade_integrity_watchdog(app: FastAPI) -> None:
    """Stop the trade-integrity watchdog when attached.

    Args:
        app: FastAPI application instance.
    """
    watchdog: TradeIntegrityWatchdog | None = getattr(
        app.state,
        "trade_integrity_watchdog",
        None,
    )
    if watchdog is None:
        return
    await watchdog.stop()


async def _start_ai_research_trigger(
    app: FastAPI,
    *,
    db_url: str,
    msg_publisher: MessagePublisher | None = None,
) -> None:
    """Build and start the :class:`AiResearchTriggerService`.

    The state attribute is attached only after startup succeeds. A
    failure is logged without blocking the rest of the API lifespan.

    Args:
        app: FastAPI application whose state holds the trigger.
        db_url: SQLAlchemy URL for the research repository.
        msg_publisher: Shared publisher for research wake frames.
    """
    try:
        trigger = AiResearchTriggerService(
            repo=get_repository(db_url),
            msg_publisher=msg_publisher,
        )
        await trigger.start()
    except Exception:
        logger.exception("AiResearchTriggerService startup failed — research wakes are offline")
        return
    app.state.ai_research_trigger = trigger
    logger.info("AiResearchTriggerService started")


async def _stop_ai_research_trigger(app: FastAPI) -> None:
    """Stop the :class:`AiResearchTriggerService` when attached.

    Args:
        app: FastAPI application instance.
    """
    trigger: AiResearchTriggerService | None = getattr(app.state, "ai_research_trigger", None)
    if trigger is None:
        return
    await trigger.stop()


async def _start_ai_review_maintenance(
    app: FastAPI,
    *,
    db_url: str,
) -> None:
    """Build and start the :class:`AiReviewMaintenanceService`.

    The state attribute is attached only after startup succeeds. A
    failure is logged without blocking the rest of the API lifespan.

    Args:
        app: FastAPI application whose state holds the driver.
        db_url: SQLAlchemy URL used to resolve a repository per pass.
    """
    try:
        maintenance = AiReviewMaintenanceService(
            service=get_ai_review_service(),
            repository_factory=lambda: get_repository(db_url),
        )
        await maintenance.start()
    except Exception:
        logger.exception(
            "AiReviewMaintenanceService startup failed — review maintenance is offline"
        )
        return
    app.state.ai_review_maintenance = maintenance
    logger.info("AiReviewMaintenanceService started")


async def _stop_ai_review_maintenance(app: FastAPI) -> None:
    """Stop the :class:`AiReviewMaintenanceService` when attached.

    Args:
        app: FastAPI application instance.
    """
    maintenance: AiReviewMaintenanceService | None = getattr(
        app.state, "ai_review_maintenance", None
    )
    if maintenance is None:
        return
    await maintenance.stop()


def _start_ai_delegate_watchdog(
    app: FastAPI,
    *,
    db_url: str,
    msg_publisher: MessagePublisher | None = None,
) -> None:
    """Build and start the :class:`AiDelegateWatchdog`.

    The state attribute is assigned only after startup succeeds. A
    failure is logged without blocking the rest of the API lifespan.

    Args:
        app: FastAPI application whose state holds the watchdog.
        db_url: SQLAlchemy URL for the watchdog repository.
        msg_publisher: Shared publisher for synthetic heartbeats.
    """
    try:
        watchdog = AiDelegateWatchdog(
            repo=get_repository(db_url),
            msg_publisher=msg_publisher,
        )
        watchdog.start()
    except Exception:
        logger.exception("AiDelegateWatchdog startup failed — AI delegate alerting is offline")
        return
    app.state.ai_delegate_watchdog = watchdog
    logger.info("AiDelegateWatchdog started")


async def _stop_ai_delegate_watchdog(app: FastAPI) -> None:
    """Stop the :class:`AiDelegateWatchdog` when attached.

    Args:
        app: FastAPI application instance.
    """
    watchdog: AiDelegateWatchdog | None = getattr(app.state, "ai_delegate_watchdog", None)
    if watchdog is None:
        return
    await watchdog.stop()


async def _start_remote_summary_cache(
    app: FastAPI, *, own_coordinator: str, zmq_broker_xpub: str
) -> None:
    """Build + start the :class:`RemoteSummaryCache` consumer.

    Subscribes to other coordinators' ``processes.events.summary.*``
    snapshots so the process REST handlers can union the dedicated feed
    container's live running-state into ``/processes/summary`` and
    ``/processes/configured``. The attribute is assigned to ``app.state``
    ONLY after a successful start; on any exception the attribute is left
    absent and the handlers fall back to their local-only running view.
    Failure does NOT block the rest of the lifespan startup.

    Args:
        app: FastAPI application instance whose ``state`` holds the cache.
        own_coordinator: This node's coordinator slug, dropped on ingest so
            the local authoritative view always wins for self-owned rows.
        zmq_broker_xpub: Broker XPUB endpoint to subscribe on.
    """
    try:
        cache = RemoteSummaryCache(own_coordinator=own_coordinator)
        await cache.start(zmq_broker_xpub)
    except Exception:
        logger.exception(
            "RemoteSummaryCache startup failed — process summary falls back to local-only view"
        )
        return
    app.state.remote_summary_cache = cache
    logger.info("RemoteSummaryCache started (own={})", own_coordinator)


async def _stop_remote_summary_cache(app: FastAPI) -> None:
    """Stop the :class:`RemoteSummaryCache` consumer if attached.

    Tolerates partial-init state where startup failed before the
    attribute was assigned.

    Args:
        app: FastAPI application instance.
    """
    cache: RemoteSummaryCache | None = getattr(app.state, "remote_summary_cache", None)
    if cache is None:
        return
    await cache.stop()


async def _start_command_ack_registry(
    app: FastAPI, *, master_password: str, zmq_broker_xpub: str
) -> None:
    """Build + start the :class:`ProcessCommandAckRegistry`.

    Subscribes to ``processes.events.command_ack.*`` so the desired-state PATCH
    can publish a signed nudge and block on the owning coordinator's signed ack
    (dropping latency from the ~10s reconcile tick to sub-second). The attribute
    is assigned to ``app.state`` ONLY after a successful start; on any failure
    the PATCH degrades to reconcile-pending (the periodic reconcile converges
    regardless). Failure does NOT block the rest of lifespan startup.

    Args:
        app: FastAPI application whose ``state`` holds the registry.
        master_password: The master secret; the control-plane HMAC key used to
            sign nudges and verify acks is derived from it.
        zmq_broker_xpub: Broker XPUB endpoint to subscribe on.
    """
    app.state.command_ack_registry = None
    try:
        registry = ProcessCommandAckRegistry(command_signing_key(master_password))
        await registry.start(zmq_broker_xpub)
    except Exception:
        logger.exception(
            "ProcessCommandAckRegistry startup failed — desired-state PATCH "
            "falls back to reconcile-pending"
        )
        return
    app.state.command_ack_registry = registry
    logger.info("ProcessCommandAckRegistry started")


async def _stop_command_ack_registry(app: FastAPI) -> None:
    """Stop the :class:`ProcessCommandAckRegistry` if attached and clear the slot.

    Tolerates partial-init state where startup failed before the attribute was
    assigned. Clears ``app.state.command_ack_registry`` afterwards so a reused
    application object never leaves a stopped stale registry in the slot.

    Args:
        app: FastAPI application instance.
    """
    registry: ProcessCommandAckRegistry | None = getattr(app.state, "command_ack_registry", None)
    if registry is None:
        return
    await registry.stop()
    app.state.command_ack_registry = None


def _egress_snapshot_interval_seconds(heartbeat_interval_ms: int) -> float:
    """Return the egress snapshot publish cadence in seconds.

    Args:
        heartbeat_interval_ms: Existing ZMQ heartbeat cadence in milliseconds.

    Returns:
        Cadence in seconds with a small positive floor.
    """
    return max(heartbeat_interval_ms / 1000.0, 0.001)


async def _start_egress_snapshot_cache(
    app: FastAPI,
    *,
    own_container: str,
    zmq_broker_xpub: str,
    heartbeat_interval_ms: int,
) -> None:
    """Build and start the cross-process egress snapshot cache.

    Args:
        app: FastAPI application instance whose state holds the cache.
        own_container: Local source id ignored on ingest.
        zmq_broker_xpub: Broker XPUB endpoint to subscribe on.
        heartbeat_interval_ms: Existing ZMQ heartbeat cadence in milliseconds.
    """
    try:
        interval_seconds = _egress_snapshot_interval_seconds(heartbeat_interval_ms)
        cache = EgressSnapshotCache(
            own_container=own_container,
            stale_after_seconds=interval_seconds * _EGRESS_SNAPSHOT_STALE_MULTIPLIER,
        )
        await cache.start(zmq_broker_xpub)
    except Exception:
        logger.exception(
            "EgressSnapshotCache startup failed — egress health falls back to local-only view"
        )
        return
    app.state.egress_snapshot_cache = cache
    logger.info("EgressSnapshotCache started (own={})", own_container)


async def _stop_egress_snapshot_cache(app: FastAPI) -> None:
    """Stop the cross-process egress snapshot cache if attached.

    Args:
        app: FastAPI application instance.
    """
    cache: EgressSnapshotCache | None = getattr(app.state, "egress_snapshot_cache", None)
    if cache is None:
        return
    await cache.stop()


def _start_egress_snapshot_publisher(
    app: FastAPI,
    *,
    container: str,
    publisher: MessagePublisher,
    heartbeat_interval_ms: int,
) -> None:
    """Start the API process's own egress snapshot publisher.

    Args:
        app: FastAPI application instance whose state holds the publisher.
        container: Local source id included in payloads.
        publisher: Existing audit/control bus publisher.
        heartbeat_interval_ms: Existing ZMQ heartbeat cadence in milliseconds.
    """
    try:
        snapshot_publisher = EgressSnapshotPublisher(
            container=container,
            publisher=publisher,
            interval_seconds=_egress_snapshot_interval_seconds(heartbeat_interval_ms),
        )
        snapshot_publisher.start()
    except Exception:
        logger.exception("EgressSnapshotPublisher startup failed")
        return
    app.state.egress_snapshot_publisher = snapshot_publisher
    logger.info("EgressSnapshotPublisher started (container={})", container)


async def _stop_egress_snapshot_publisher(app: FastAPI) -> None:
    """Stop the API process's egress snapshot publisher if attached.

    Args:
        app: FastAPI application instance.
    """
    publisher: EgressSnapshotPublisher | None = getattr(
        app.state, "egress_snapshot_publisher", None
    )
    if publisher is None:
        return
    await publisher.stop()


async def _start_retention_scheduler(app: FastAPI, *, db_url: str) -> None:
    """Build + start the :class:`RetentionScheduler` singleton.

    The attribute is assigned to ``app.state`` ONLY after a successful
    :meth:`RetentionScheduler.start` call (no half-initialized
    object can bypass the route layer's 503 fallback). On any
    exception, the attribute is left absent and the route layer falls
    through to HTTP 503. Failure does NOT block the rest of the
    lifespan startup; the app still serves other endpoints.

    Args:
        app: FastAPI application instance whose ``state`` will hold
            the scheduler on successful start.
        db_url: SQLAlchemy URL for the underlying sync repository.
    """
    try:
        scheduler = RetentionScheduler(db_url=db_url)
        await scheduler.start()
    except Exception:
        logger.exception(
            "RetentionScheduler startup failed — retention metrics endpoint will return 503"
        )
        return
    app.state.retention_scheduler = scheduler
    if scheduler.disabled:
        logger.info("RetentionScheduler started in disabled mode (RETENTION_DISABLED=true)")
    else:
        logger.info(
            "RetentionScheduler started (eager run buffered, interval={:.1f}s)",
            scheduler.interval_seconds,
        )


async def _stop_retention_scheduler(app: FastAPI) -> None:
    """Stop the :class:`RetentionScheduler` singleton if attached.

    Tolerates partial-init state where startup failed before the
    attribute was assigned.

    Args:
        app: FastAPI application instance.
    """
    scheduler: RetentionScheduler | None = getattr(app.state, "retention_scheduler", None)
    if scheduler is None:
        return
    await scheduler.stop()


async def _start_db_stats_snapshotter(app: FastAPI, *, db_url: str) -> None:
    """Build + start the :class:`DbStatsSnapshotter` singleton.

    Mirrors the attribute-absent contract used for the system
    metrics snapshotter and retention scheduler: the attribute is
    assigned to ``app.state`` ONLY after a successful
    :meth:`DbStatsSnapshotter.start` call. Disabled mode still
    constructs the snapshotter and assigns it so the metrics route can
    distinguish disabled-via-env from missing-init from
    no-sample-yet — the underlying repo is ``None`` and the loop is
    skipped.

    Args:
        app: FastAPI application instance whose ``state`` will hold
            the snapshotter on successful start.
        db_url: SQLAlchemy URL for the underlying async repository.
    """
    try:
        disabled = _resolve_db_metrics_disabled(os.environ.get("DB_METRICS_DISABLED"))
        repo = None if disabled else get_repository(db_url)
        snapshotter = DbStatsSnapshotter(repo=repo, disabled=disabled)
        await snapshotter.start()
    except Exception:
        logger.exception("DbStatsSnapshotter startup failed — DB metrics endpoint will return 503")
        return
    app.state.db_stats_snapshotter = snapshotter
    if snapshotter.disabled:
        logger.info("DbStatsSnapshotter started in disabled mode (DB_METRICS_DISABLED=true)")
    else:
        logger.info("DbStatsSnapshotter started (interval={:.1f}s)", snapshotter.interval_seconds)


async def _stop_db_stats_snapshotter(app: FastAPI) -> None:
    """Stop the :class:`DbStatsSnapshotter` singleton if attached.

    Tolerates partial-init state where startup failed before the
    attribute was assigned.

    Args:
        app: FastAPI application instance.
    """
    snapshotter: DbStatsSnapshotter | None = getattr(app.state, "db_stats_snapshotter", None)
    if snapshotter is None:
        return
    await snapshotter.stop()


async def _start_pnl_snapshotter(
    app: FastAPI,
    *,
    db_url: str,
    settings: AppSettings,
    settings_service: SettingsService,
) -> None:
    """Build + start the :class:`PortfolioPnlSnapshotter` singleton on instance 0.

    Mirrors :func:`_start_db_stats_snapshotter`: the attribute is attached to
    ``app.state`` only after a successful start. Unlike the metrics sampler the
    Phase-5B writer is a single-writer job (decision D12), so it runs ONLY on the
    coordinator instance (single deployment, or partition instance 0); other
    instances leave ``app.state.pnl_snapshotter`` at its pre-init ``None``. It is
    DISABLED unless ``PNL_SNAPSHOTTER_ENABLED`` is truthy, so a production rollout
    is an explicit operator flip.

    Args:
        app: FastAPI application whose ``state`` will hold the snapshotter.
        db_url: SQLAlchemy URL for the underlying async repository.
        settings: Runtime settings carrying the coordinator partition identity.
        settings_service: Initialized runtime settings reader for fresh mint-pin
            resolution.
    """
    if settings.coordinator_instance_count != 1 and settings.coordinator_instance_id != 0:
        logger.info(
            "Skipping PortfolioPnlSnapshotter on coordinator instance {}/{}; instance 0 owns it",
            settings.coordinator_instance_id,
            settings.coordinator_instance_count,
        )
        return
    try:
        enabled = _resolve_pnl_snapshotter_enabled(os.environ.get("PNL_SNAPSHOTTER_ENABLED"))
        repo = get_repository(db_url) if enabled else None
        snapshotter = PortfolioPnlSnapshotter(
            repo=repo,
            disabled=not enabled,
            settings_service=settings_service,
        )
        await snapshotter.start()
    except Exception:
        logger.exception("PortfolioPnlSnapshotter startup failed — Phase-5B sampling is off")
        return
    app.state.pnl_snapshotter = snapshotter
    if snapshotter.disabled:
        logger.info(
            "PortfolioPnlSnapshotter attached in disabled mode (PNL_SNAPSHOTTER_ENABLED unset)"
        )
    else:
        logger.info(
            "PortfolioPnlSnapshotter started: interval={}s "
            "checkpoint_mode={} configured_checkpoint_mode={}",
            snapshotter.interval_seconds,
            snapshotter.checkpoint_mode,
            snapshotter.configured_checkpoint_mode,
        )


async def _stop_pnl_snapshotter(app: FastAPI) -> None:
    """Stop the :class:`PortfolioPnlSnapshotter` singleton if attached.

    Tolerates partial-init state where startup was skipped (non-coordinator
    instance) or failed before the attribute was assigned.

    Args:
        app: FastAPI application instance.
    """
    snapshotter: PortfolioPnlSnapshotter | None = getattr(app.state, "pnl_snapshotter", None)
    if snapshotter is None:
        return
    await snapshotter.stop()


async def _start_background_writers(
    app: FastAPI,
    *,
    db_url: str,
    settings: AppSettings,
    settings_service: SettingsService,
) -> None:
    """Start the DB-stats and Phase-5B P&L writer singletons in one lifespan step.

    Groups the two ``app.state`` background writers behind a single call so the
    lifespan body stays flat. Both attributes are pre-set to ``None`` by the
    lifespan before its ``try`` block, so a skipped or failed start still leaves
    the attribute-absent contract intact for teardown.

    Args:
        app: FastAPI application whose ``state`` will hold the writers.
        db_url: SQLAlchemy URL for the underlying async repositories.
        settings: Runtime settings carrying the coordinator partition identity.
        settings_service: Initialized runtime settings reader shared with the
            P&L writer.
    """
    await _start_db_stats_snapshotter(app, db_url=db_url)
    await _start_pnl_snapshotter(
        app,
        db_url=db_url,
        settings=settings,
        settings_service=settings_service,
    )


async def _stop_background_writers(app: FastAPI) -> None:
    """Stop the Phase-5B P&L and DB-stats writer singletons in reverse order.

    Args:
        app: FastAPI application instance.
    """
    await _stop_pnl_snapshotter(app)
    await _stop_db_stats_snapshotter(app)


async def _shutdown_zmq_bridge(app: FastAPI) -> None:
    """Stop ZMQ bridge and await its task during shutdown.

    Tolerates partial-init state where
    `app.state.manager` was never attached (lifespan startup
    raised before the WebSocket connection manager was wired).
    Returns silently in that case so the rest of the lifespan
    `finally` chain still runs.

    Args:
        app: FastAPI application instance.
    """
    ws_manager: WebSocketConnectionManager | None = getattr(app.state, "manager", None)
    bridge_task = getattr(app.state, "zmq_bridge_task", None)
    if ws_manager is None or not ws_manager.zmq_bridge or bridge_task is None:
        return
    await ws_manager.zmq_bridge.stop()
    try:
        await bridge_task
    except (Exception, asyncio.CancelledError) as e:
        logger.warning(f"ZMQ bridge task failed during shutdown: {e}")


async def _sync_process_registry_for_instance(
    process_factory: ProcessLauncherService,
    settings: AppSettings,
) -> None:
    """Run process registry DB sync from one coordinator instance per deployment.

    Args:
        process_factory: Process launcher whose registry sync mutates setting rows.
        settings: Runtime settings carrying coordinator partition identity.
    """
    if settings.coordinator_instance_count == 1 or settings.coordinator_instance_id == 0:
        await process_factory.sync_registry_to_database()
        return
    logger.info(
        "Skipping process registry sync on coordinator instance {}/{}; instance 0 owns it",
        settings.coordinator_instance_id,
        settings.coordinator_instance_count,
    )


def _initialize_lifespan_state(app: FastAPI) -> None:
    """Initialize optional service handles before partial startup.

    Args:
        app: FastAPI application instance.
    """
    app.state.zmq_bridge_task = None
    app.state.system_metrics_snapshotter = None
    app.state.retention_scheduler = None
    app.state.db_stats_snapshotter = app.state.pnl_snapshotter = None
    app.state.market_data_watchdog = None
    app.state.trade_integrity_watchdog = None
    app.state.ai_research_trigger = None
    app.state.ai_review_maintenance = None
    app.state.ai_delegate_watchdog = None
    app.state.market_persist_policy = None
    app.state.market_cache = None
    app.state.market_stats_worker = None
    app.state.remote_summary_cache = None
    app.state.command_ack_registry = None
    app.state.egress_snapshot_cache = None
    app.state.egress_snapshot_publisher = None
    app.state.egress_container = None


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
    """Application lifespan context manager.

    Manages startup and shutdown sequences including:
        - SettingsService initialization with ZMQ synchronization
        - TokenManager and CSRFManager configuration
        - Process discovery and autostart
        - ZMQ-WebSocket bridge startup

    Args:
        app: FastAPI application instance.

    Yields:
        Control to the application during its lifetime.
    """
    set_log_context("api")
    settings = get_settings()
    settings_service: SettingsService | None = None
    process_factory: ProcessLauncherService | None = None
    _initialize_lifespan_state(app)
    try:
        settings_service = await _initialize_settings_service(settings)
        settings = get_settings_with_service(settings_service)
        app.state.settings = settings
        app.state.settings_service = settings_service
        await safely_initialize_egress_pool(settings_service)
        _configure_auth_services(settings_service)
        user_publisher, user_publisher_context = _build_user_service_publisher(
            settings.zmq_broker_xsub
        )
        app.state.user_service_publisher = user_publisher
        app.state.user_service_publisher_context = user_publisher_context
        get_user_service().set_msg_publisher(user_publisher)
        logger.info("UserService publisher wired to ZMQ broker for admin.user_deactivated")
        get_scope_grant_service().set_msg_publisher(user_publisher)
        logger.info("ScopeGrantService publisher wired to ZMQ broker for admin.scope_revoked")
        get_ai_review_service().set_msg_publisher(user_publisher)
        logger.info("AiReviewService publisher wired to ZMQ broker for ai_reviews.* fanout")
        caps_enforcer_for_publisher = _safe_get_caps_enforcer()
        if caps_enforcer_for_publisher is not None:
            caps_enforcer_for_publisher.set_msg_publisher(user_publisher)
            logger.info(
                "TradingCapsEnforcer publisher wired to ZMQ broker for bus.caps_violation_after_ai_approve"
            )
        ws_auth_manager = get_ws_auth_manager()
        ws_auth_manager.set_msg_publisher(user_publisher)
        logger.info("WebSocketAuthManager publisher wired to ZMQ broker for bus.delegate_offline")
        manager_for_wiring: WebSocketConnectionManager = app.state.manager
        ws_auth_manager.set_wiring(
            connection_manager=manager_for_wiring,
            zmq_bridge=manager_for_wiring.zmq_bridge,
            repository_factory=lambda: get_repository(settings.db_url),
        )
        await ws_auth_manager.start_admin_listener(settings.zmq_broker_xpub)
        token_manager = get_token_manager()
        token_manager.set_deactivation_repository_factory(lambda: get_repository(settings.db_url))
        await token_manager.start_admin_listener(settings.zmq_broker_xpub)
        ai_review_service = get_ai_review_service()
        ai_review_service.set_repository_factory(lambda: get_repository(settings.db_url))
        ai_review_service.set_shard_ownership(
            ShardOwnership(
                instance_id=settings.coordinator_instance_id,
                instance_count=settings.coordinator_instance_count,
            )
        )
        await ai_review_service.start_bus_listener(settings.zmq_broker_xpub)
        logger.info(
            "AiReviewService bus listener subscribed to bus.delegate_offline + bus.caps_violation_after_ai_approve "
            "(caps-violation fanout gated by ShardOwnership instance {}/{})",
            settings.coordinator_instance_id,
            settings.coordinator_instance_count,
        )
        market_persist_policy = MarketPersistPolicy(
            repository=get_repository(settings.db_url),
            settings_service=settings_service,
        )
        await market_persist_policy.initial_rebuild()
        await market_persist_policy.start_admin_listener(settings.zmq_broker_xpub)
        app.state.market_persist_policy = market_persist_policy
        logger.info(
            "MarketPersistPolicy initialized and listening on admin.scope_* + system.settings"
        )
        market_cache = MarketCacheService(
            repository=get_repository(settings.db_url),
            persist_policy=market_persist_policy,
        )
        await market_cache.start(settings.zmq_broker_xpub)
        app.state.market_cache = market_cache
        logger.info("MarketCacheService initialized and ingesting market.* candle frames")
        market_stats_worker = MarketStatsWorker(
            cache=market_cache,
            settings_service=settings_service,
        )
        await market_stats_worker.start(settings.zmq_broker_xpub)
        app.state.market_stats_worker = market_stats_worker
        logger.info("MarketStatsWorker started (Pearson 60s + cointegration 300s)")
        discover_processes()
        process_factory = ProcessLauncherService(settings)
        process_factory.set_market_persist_policy(market_persist_policy)
        process_factory.set_msg_publisher(user_publisher)
        logger.info(
            "ProcessLauncherService publisher wired to ZMQ broker "
            "for processes.events.* + strategies.events.list fanout"
        )
        app.state.process_factory = process_factory
        logger.info("Starting application lifespan - checking autostart settings")
        await _sync_process_registry_for_instance(process_factory, settings)
        if settings.server_api_only:
            logger.info("API-only mode (SERVER_API_ONLY=true) — skipping process autostart")
        else:
            await process_factory.start_all_processes()
            await process_factory.spawn_per_wallet_executors()
        plan_executor = process_factory.started_processes.get("plan_executor")
        app.state.plan_executor = plan_executor
        manager_ref: WebSocketConnectionManager = app.state.manager
        app.state.zmq_bridge_task = asyncio.create_task(manager_ref.zmq_bridge.start())
        await _start_system_metrics_snapshotter(
            app, db_url=settings.db_url, msg_publisher=user_publisher
        )
        await _start_market_data_watchdog(
            app,
            db_url=settings.db_url,
            msg_publisher=user_publisher,
            live_candle_exchanges=partial(_trade_built_candle_exchanges, settings),
            zmq_broker_xpub=settings.zmq_broker_xpub,
        )
        _start_trade_integrity_watchdog(
            app,
            db_url=settings.db_url,
            settings=settings,
            msg_publisher=user_publisher,
        )
        await _start_ai_research_trigger(app, db_url=settings.db_url, msg_publisher=user_publisher)
        await _start_ai_review_maintenance(app, db_url=settings.db_url)
        _start_ai_delegate_watchdog(app, db_url=settings.db_url, msg_publisher=user_publisher)
        await _start_retention_scheduler(app, db_url=settings.db_url)
        await _start_background_writers(
            app,
            db_url=settings.db_url,
            settings=settings,
            settings_service=settings_service,
        )
        await _start_remote_summary_cache(
            app,
            own_coordinator=process_factory.coordinator_topic_slug(),
            zmq_broker_xpub=settings.zmq_broker_xpub,
        )
        await _start_command_ack_registry(
            app,
            master_password=settings.master_password,
            zmq_broker_xpub=settings.zmq_broker_xpub,
        )
        egress_container = resolve_egress_container_id(
            f"api:{process_factory.coordinator_topic_slug()}"
        )
        app.state.egress_container = egress_container
        await _start_egress_snapshot_cache(
            app,
            own_container=egress_container,
            zmq_broker_xpub=settings.zmq_broker_xpub,
            heartbeat_interval_ms=settings.zmq_heartbeat_interval_ms,
        )
        _start_egress_snapshot_publisher(
            app,
            container=egress_container,
            publisher=user_publisher,
            heartbeat_interval_ms=settings.zmq_heartbeat_interval_ms,
        )
        logger.info("Application startup complete")
        await _warn_on_tradfi_near_expiry(settings)
        mcp_sub_app = app.state.mcp_sub_app
        try:
            async with (
                android_runtime_lifespan(app, get_repository(settings.db_url)),
                mcp_sub_app.router.lifespan_context(mcp_sub_app),
                event_loop_watchdog(),
                _backtest_recovery(app, shared_api=settings.server_api_only),
                futures_spec_refresh_lifespan(
                    get_repository(settings.db_url), settings, settings_service
                ),
            ):
                logger.info("MCP sub-app session manager started")
                yield
        except RuntimeError as exc:
            if "can only be called once" not in str(exc):
                raise
            logger.warning(
                "MCP sub-app session manager already running — nested lifespan enter (test fixture reuse)"
            )
            yield
    except asyncio.CancelledError:
        logger.info("Application lifespan cancelled by shutdown signal")
        raise
    finally:
        logger.info("Starting application shutdown sequence")
        await _stop_egress_snapshot_publisher(app)
        await _stop_egress_snapshot_cache(app)
        await _stop_remote_summary_cache(app)
        await _stop_command_ack_registry(app)
        await _stop_background_writers(app)
        await _stop_retention_scheduler(app)
        await _stop_ai_delegate_watchdog(app)
        await _stop_ai_review_maintenance(app)
        await _stop_ai_research_trigger(app)
        await _stop_trade_integrity_watchdog(app)
        await _stop_market_data_watchdog(app)
        await _stop_system_metrics_snapshotter(app)
        await _shutdown_zmq_bridge(app)
        if process_factory is not None:
            await process_factory.stop_all_processes()
            process_factory.set_msg_publisher(None)
        market_stats_worker_for_shutdown = getattr(app.state, "market_stats_worker", None)
        if market_stats_worker_for_shutdown is not None:
            await market_stats_worker_for_shutdown.stop()
        market_cache_for_shutdown = getattr(app.state, "market_cache", None)
        if market_cache_for_shutdown is not None:
            await market_cache_for_shutdown.stop()
        market_persist_policy_for_shutdown = getattr(app.state, "market_persist_policy", None)
        if market_persist_policy_for_shutdown is not None:
            await market_persist_policy_for_shutdown.stop()
        manager = getattr(app.state, "manager", None)
        if manager is not None:
            await manager.cleanup()
        if settings_service is not None:
            await settings_service.shutdown()
        ws_auth_manager_for_shutdown = get_ws_auth_manager()
        await ws_auth_manager_for_shutdown.cancel_pending_offline_tasks()
        await ws_auth_manager_for_shutdown.stop_admin_listener()
        await get_token_manager().stop_admin_listener()
        await get_ai_review_service().stop_bus_listener()
        get_ai_review_service().set_repository_factory(None)
        get_ai_review_service().set_shard_ownership(None)
        _shutdown_user_service_publisher(app)
        _clear_runtime_singletons()
        await _close_databases()
        logger.info("Application shutdown complete")


def _safe_get_caps_enforcer() -> TradingCapsEnforcer | None:
    """Return the caps-enforcer singleton if available, else ``None``.

    MCP tools wire the enforcer via a lazy getter so that the sub-app
    can be mounted before the FastAPI lifespan has attached a
    SQLAlchemyRepository to the dependency cache. The underlying
    :func:`get_caps_enforcer_dependency` raises ``RuntimeError`` on
    that condition; we convert the pre-startup window into ``None``
    and let individual tools raise a clearer
    "lifespan not ready" error at invocation time.

    Returns:
        The cached :class:`TradingCapsEnforcer` singleton, or ``None``
        during the brief pre-lifespan window.
    """
    try:
        return get_caps_enforcer_dependency()
    except RuntimeError:
        return None


def _prepare_request_context(request: Request) -> None:
    """Normalize the MCP mount path and initialize API log context."""
    normalize_mcp_mount_path(request.scope)
    set_log_context("api")


def _include_order_routers(app: FastAPI) -> None:
    """Mount the orders, proposals that become orders, and owner futures keeper routes."""
    app.include_router(order_router, prefix=API_PREFIX)
    app.include_router(order_proposal_router, prefix=API_PREFIX)
    app.include_router(futures_keeper_router, prefix=API_PREFIX)


def _include_device_routers(app: FastAPI) -> None:
    """Register static Android paths before the shared device ownership routes."""
    app.include_router(android_device_router, prefix=API_PREFIX)
    app.include_router(device_router, prefix=API_PREFIX)


def _include_ai_review_routers(app: FastAPI) -> None:
    """Register AI-review, agent usage and market-view observability routes."""
    app.include_router(ai_review_router, prefix=API_PREFIX)
    app.include_router(ai_agent_usage_router, prefix=API_PREFIX)
    app.include_router(market_view_router, prefix=API_PREFIX)


def _mount_mcp(app: FastAPI) -> None:
    """Register the dark OAuth surfaces, then mount the MCP Streamable HTTP sub-app.

    The OAuth routers are included before the ``/api/mcp`` mount so their exact
    ``/api/mcp/*`` paths win over the sub-app's bearer gate. Each OAuth route
    answers 404 unless ``MCP_OAUTH_ENABLED`` is true.

    Args:
        app: The application being assembled by :func:`create_app`.
    """
    install_access_log_redaction()
    app.add_exception_handler(OAuthProtocolError, oauth_protocol_error_handler)
    app.include_router(mcp_oauth_router)
    app.include_router(mcp_oauth_unsupported_router)
    settings = get_settings()
    oauth_transport = None
    if settings.mcp_oauth_enabled is True:
        oauth_transport = MCPOAuthTransport(
            resource=settings.mcp_public_resource_url,
            service_factory=lambda repository: build_oauth_service(repository, settings),
        )
    mcp_sub_app = build_mcp_app(
        settings_service_getter=lambda: getattr(app.state, "settings_service", None),
        repository_getter=get_repository_dependency,
        caps_enforcer_getter=_safe_get_caps_enforcer,
        tracker_getter=lambda: getattr(app.state, "rest_tracker", None),
        oauth_transport=oauth_transport,
    )
    mcp_sub_app.state.process_factory_getter = lambda: getattr(app.state, "process_factory", None)
    app.state.mcp_sub_app = mcp_sub_app
    app.mount("/api/mcp", mcp_sub_app)


def create_app() -> FastAPI:
    """Create and configure the FastAPI application.

    Sets up:
        - CORS middleware with allowed origins from settings
        - Authentication routes (login, logout, refresh)
        - Settings management routes (admin only)
        - Process management routes
        - REST API for market data, orders, signals
        - WebSocket endpoint for real-time streaming
        - Static file serving for frontend dashboard

    Returns:
        Configured FastAPI application instance.
    """
    app = OAuthNoStoreFastAPI(
        title="Snapper Trading Dashboard",
        description="Real-time trading data and analytics dashboard",
        version="0.1.0",
        lifespan=lifespan,
    )

    @app.middleware("http")
    async def set_request_context(request: Request, call_next: Any) -> Any:
        _prepare_request_context(request)
        response = await call_next(request)
        return response

    settings = get_settings()
    allowed_origins = list(build_allowed_origins(settings))
    provenance_gap_detectors: dict[str, Any] = {}
    app.state.limiter = limiter
    app.state.provenance_gap_detectors = provenance_gap_detectors
    app.add_exception_handler(RateLimitExceeded, handle_rate_limit_exceeded)
    app.add_exception_handler(AiIntegrationDisabledError, ai_integration_disabled_handler)
    app.add_middleware(SlowAPIMiddleware)
    rest_tracker = SequenceTracker()
    app.state.rest_tracker = rest_tracker
    app.add_middleware(
        ClientProvenanceMiddleware,
        db_url=settings.db_url,
        telemetry_enabled=settings.telemetry_recording_enabled,
        gap_detectors=provenance_gap_detectors,
        tracker=rest_tracker,
    )
    app.add_middleware(
        CORSMiddleware,
        allow_origins=allowed_origins,
        allow_credentials=True,
        allow_methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"],
        allow_headers=["Content-Type", "Authorization", "X-CSRF-Token"],
    )
    manager = WebSocketConnectionManager()
    app.include_router(auth_router, prefix=API_PREFIX)
    app.include_router(settings_router, prefix=API_PREFIX)
    app.include_router(ai_delegate_router, prefix=API_PREFIX)
    app.include_router(ai_researcher_router, prefix=API_PREFIX)
    _include_ai_review_routers(app)
    app.include_router(process_router, prefix=API_PREFIX)
    app.include_router(strategy_router, prefix=API_PREFIX)
    app.include_router(wallet_router, prefix=API_PREFIX)
    app.include_router(operator_router, prefix=API_PREFIX)
    app.include_router(paired_execution_router, prefix=API_PREFIX)
    app.include_router(scope_grant_router, prefix=API_PREFIX)
    app.include_router(market_cache_router, prefix=API_PREFIX)
    app.include_router(market_coverage_router, prefix=API_PREFIX)
    app.include_router(market_feed_health_router, prefix=API_PREFIX)
    app.include_router(credential_router, prefix=API_PREFIX)
    _include_order_routers(app)
    app.include_router(execution_plan_router, prefix=API_PREFIX)
    app.include_router(position_cycle_router, prefix=API_PREFIX)
    app.include_router(portfolio_timeline_router, prefix=API_PREFIX)
    app.include_router(trailing_stop_router, prefix=API_PREFIX)
    app.include_router(backtest_router, prefix=API_PREFIX)
    _include_device_routers(app)
    app.include_router(egress_health_router, prefix=API_PREFIX)
    app.include_router(alert_default_router, prefix=API_PREFIX)
    app.include_router(metrics_router, prefix=API_PREFIX)
    app.include_router(alerts_router, prefix=API_PREFIX)
    app.include_router(create_api_router(manager), prefix=API_PREFIX)
    app.include_router(create_authenticated_websocket_router(manager), prefix=API_PREFIX)

    _mount_mcp(app)

    patch_openapi(app)

    app.state.manager = manager
    if os.path.exists("frontend/dist"):
        app.mount("/", StaticFiles(directory="frontend/dist", html=True), name="static")
    return app


_STRATEGY_STATUS_KEYS: tuple[str, ...] = (
    "signals_generated",
    "trades_executed",
    "last_signal",
    "last_signal_time",
    "pnl",
    "pid",
    "uptime",
)


def _normalize_strategy_status(status: dict[str, Any]) -> dict[str, Any]:
    """Normalize strategy status dictionary keys to strings.

    Args:
        status: Raw strategy status dict.

    Returns:
        New dict with all keys converted to strings.
    """
    return {str(key): value for key, value in status.items()}


_ZMQ_HEARTBEAT_INTERVAL_DEFAULT_MS = 1000


def _resolve_zmq_heartbeat_interval_ms(request: Request) -> int:
    """Resolve the ZMQ heartbeat interval from DB-aware settings when available.

    The ``zmq_bridge.settings`` instance is a bootstrap-only ``AppSettings``
    without a ``SettingsService``, so reading
    ``zmq_heartbeat_interval_ms`` directly off it raises ``RuntimeError``.
    The lifespan startup hook attaches the DB-aware settings instance to
    ``request.app.state.settings``; fall back to the static default
    when state is missing (e.g. ``TestClient`` setups that bypass the
    lifespan).

    Args:
        request: FastAPI request whose app state we consult.

    Returns:
        Heartbeat interval in milliseconds.
    """
    settings = getattr(request.app.state, "settings", None)
    if settings is None:
        return _ZMQ_HEARTBEAT_INTERVAL_DEFAULT_MS
    try:
        return int(settings.zmq_heartbeat_interval_ms)
    except RuntimeError:
        return _ZMQ_HEARTBEAT_INTERVAL_DEFAULT_MS


def _resolve_candle_read_policy(request: Request) -> CandleReadPolicy:
    """Resolve the candle read policy from DB-aware settings.

    The cached :func:`get_settings` instance is bootstrap-only (no
    ``SettingsService``), so reading the DB-backed candle flags directly off it
    raises ``RuntimeError``. The lifespan attaches the DB-aware settings
    instance to ``request.app.state.settings``; fall back to the conservative
    default policy when state is missing (e.g. ``TestClient`` setups that bypass
    the lifespan) so the candle route never 500s on the lookup.

    The fallback is deliberately the no-gap-fill default rather than the
    configured value: if we cannot read settings we do not know what the
    operator asked for, and serving the sparse truth is the safe answer.

    Args:
        request: FastAPI request whose app state we consult.

    Returns:
        The resolved :class:`CandleReadPolicy`.
    """
    settings = getattr(request.app.state, "settings", None)
    if settings is None:
        return CandleReadPolicy()
    try:
        return CandleReadPolicy(
            single_source=bool(settings.candle_single_source),
            gap_fill_minutes=int(settings.candle_read_gap_fill_minutes),
        )
    except RuntimeError:
        return CandleReadPolicy()


def _build_strategy_payload(
    raw_status: dict[str, Any],
) -> StrategyStatusPayload | None:
    """Build a strategy payload from a raw process status.

    Returns None if the raw status does not represent a strategy.

    Args:
        raw_status: Raw process status dictionary.

    Returns:
        StrategyStatusPayload or None if not a strategy status.
    """
    if not isinstance(raw_status, dict):
        return None
    if "strategy_name" not in raw_status:
        return None
    normalized = _normalize_strategy_status(raw_status)
    extra: dict[str, Any] = {}
    for key in _STRATEGY_STATUS_KEYS:
        if key in normalized:
            extra[key] = normalized[key]
    return StrategyStatusPayload(
        strategy_name=str(normalized.get("strategy_name", "unknown")),
        status=normalized.get("status", "unknown"),
        details=normalized,
        **extra,
    )


_REST_HEALTH_STREAM = "rest.health"
_REST_DATA_STREAM = "rest.data"
_CACHE_CANDLE_NAMESPACE = uuid.UUID("4d4f1f7e-aa6a-4a32-9f3c-3c1b5e9a4b00")
"""Namespace for deterministic ``uuid5`` provenance on cache-served candles.

The same logical 1m bar identified by ``(exchange, instrument,
timeframe, open_at_ms)`` always serialises to the same ``public_id``
across calls so iOS / SPA clients that deduplicate on ``public_id``
see a stable view of cache-backed candles. Once the bar persists to
the ``candles`` table its real ``public_id`` from the original ZMQ
frame supersedes the synthetic one; clients then see the bar twice
under two different ids unless they also dedup on ``open_at``."""
_CACHE_CANDLE_SESSION_ID = "market-cache"
"""Sentinel ``session_id`` for cache-served candles.

Log + audit consumers can distinguish cache-projection rows from
real publisher-emitted rows by spotting this constant in the
``session_id`` field. Routes never persist this sentinel; it lives
only on the wire."""


def project_query_row_to_candle_data(
    row: CandleQueryRow,
    *,
    instrument: str,
    exchange: MarketDataExchange,
) -> CandleData:
    """Project a uniform candle query row onto the wire-shape ``CandleData``.

    Persisted rows ride their original ZMQ-frame provenance. Cache-
    sourced rows mint **deterministic** provenance so the same logical
    1m bar serialises to the same identifier on every call (iOS
    clients deduplicating by ``public_id`` see a stable view of
    cache-backed candles):

    - ``public_id`` is :func:`uuid.uuid5` over
      :data:`_CACHE_CANDLE_NAMESPACE` and the canonical
      ``{exchange}|{instrument}|{timeframe}|{open_at_ms}`` tuple.
    - ``sequence_id`` is the bar's ``open_at_ms`` so the sequence
      is monotonic per instrument-timeframe and stable across calls
      (no REST tracker inflation per row).
    - ``session_id`` is :data:`_CACHE_CANDLE_SESSION_ID`.
    - ``timestamp`` is the bar's ``open_at`` (domain time).
    """
    if (
        row.public_id is not None
        and row.timestamp is not None
        and row.session_id is not None
        and row.sequence_id is not None
    ):
        return CandleData(
            public_id=row.public_id,
            timestamp=row.timestamp,
            session_id=row.session_id,
            sequence_id=row.sequence_id,
            instrument=instrument,
            exchange=exchange,
            timeframe=row.timeframe,
            open_at=row.open_at,
            open=row.open,
            high=row.high,
            low=row.low,
            close=row.close,
            volume=row.volume,
            vwap=row.vwap,
            trades=row.trades,
            complete=row.complete,
        )
    open_at_ms = int(row.open_at.timestamp() * 1000)
    name = f"{exchange}|{instrument}|{row.timeframe}|{open_at_ms}"
    return CandleData(
        public_id=str(uuid.uuid5(_CACHE_CANDLE_NAMESPACE, name)),
        timestamp=row.open_at,
        session_id=_CACHE_CANDLE_SESSION_ID,
        sequence_id=open_at_ms,
        instrument=instrument,
        exchange=exchange,
        timeframe=row.timeframe,
        open_at=row.open_at,
        open=row.open,
        high=row.high,
        low=row.low,
        close=row.close,
        volume=row.volume,
        vwap=row.vwap,
        trades=row.trades,
        complete=row.complete,
    )


def project_query_row_to_cached_candle(row: CandleQueryRow) -> CachedCandle:
    """Project a uniform candle query row onto the diagnostic ``CachedCandle`` shape."""
    return CachedCandle(
        open_at_ms=int(row.open_at.timestamp() * 1000),
        timeframe=row.timeframe,
        open=row.open,
        high=row.high,
        low=row.low,
        close=row.close,
        volume=row.volume,
    )


def _resolve_trader_status(
    process_factory: ProcessLauncherService,
) -> ProcessStatus:
    """Derive trader coordinator status from the process launcher.

    Checks whether the trader_coordinator process is currently running
    and returns an appropriate ProcessStatus.

    Args:
        process_factory: Process launcher service with started processes.

    Returns:
        ProcessStatus reflecting actual trader coordinator state.
    """
    ps_status: SpawnerProcessStatus = (
        SpawnerProcessStatusEnum.RUNNING
        if TRADER_COORDINATOR_PROCESS in process_factory.started_processes
        else SpawnerProcessStatusEnum.NOT_RUNNING
    )
    return ProcessStatus(
        status=ps_status,
    )


def _collect_strategy_statuses(
    process_factory: ProcessLauncherService,
) -> list[StrategyStatusPayload]:
    """Collect strategy statuses from all running processes.

    Args:
        process_factory: Process launcher service with started processes.

    Returns:
        List of StrategyStatusPayload instances.
    """
    strategies: list[StrategyStatusPayload] = []
    for process_name, process_instance in process_factory.started_processes.items():
        try:
            raw = process_instance.get_status()
            payload = _build_strategy_payload(raw)
            if payload is not None:
                strategies.append(payload)
        except Exception as exc:
            logger.warning(f"Failed to get status from process '{process_name}': {exc}")
    return strategies


def _wrap_candle_list_response(
    request: Request,
    items: list[CandleData],
) -> CandleListResponse:
    """Wrap projected candle rows with REST envelope provenance.

    Args:
        request: FastAPI request carrying ``app.state.rest_tracker``.
        items: Projected candle payload rows.

    Returns:
        CandleListResponse with REST sequence metadata.
    """
    tracker: SequenceTracker = request.app.state.rest_tracker
    sid = tracker.session_id
    seq = tracker.next_sequence(_REST_DATA_STREAM)
    ts = dt.datetime.now(dt.UTC)
    pid = str(uuid7())
    return CandleListResponse(
        session_id=sid,
        sequence_id=seq,
        public_id=pid,
        timestamp=ts,
        payload=items,
        count=len(items),
    )


def _wrap_cached_candles_response(
    request: Request,
    result: CandleQueryResult,
) -> CachedCandlesResponse:
    """Wrap cache-query rows with REST envelope provenance.

    Args:
        request: FastAPI request carrying ``app.state.rest_tracker``.
        result: Cache query result from candle-query service.

    Returns:
        CachedCandlesResponse with REST sequence metadata.
    """
    candles = [project_query_row_to_cached_candle(row) for row in result.rows]
    payload = CachedCandlesPayload(
        candles=candles,
        sample_count=result.sample_count,
        is_warm=result.is_warm,
        source=result.source,
    )
    tracker: SequenceTracker = request.app.state.rest_tracker
    sid = tracker.session_id
    seq = tracker.next_sequence(_REST_DATA_STREAM)
    ts = dt.datetime.now(dt.UTC)
    pid = str(uuid7())
    return CachedCandlesResponse(
        session_id=sid,
        sequence_id=seq,
        public_id=pid,
        timestamp=ts,
        payload=payload,
    )


async def _handle_get_candles(
    request: Request,
    repo: Repository,
    instrument: str,
    exchange: MarketDataExchange,
    timeframe: str,
    limit: int,
    as_of: datetime | None,
    start: datetime | None = None,
    end: datetime | None = None,
) -> CandleListResponse:
    """Fetch smart-routed candles for the legacy REST endpoint.

    Args:
        request: FastAPI request carrying cache and REST tracker state.
        repo: Database repository.
        instrument: Native symbol to query.
        exchange: Exchange name to query.
        timeframe: Candle timeframe.
        limit: Maximum number of candles to return.
        as_of: Optional point-in-time query timestamp.
        start: Optional inclusive market-time window start (``open_at``). When
            paired with ``end`` the read switches to a DB market-time range
            (the time-travel scrubber), bypassing the cache/as_of routing.
        end: Optional inclusive market-time window end (``open_at``). Must be
            provided together with ``start`` and be strictly after it.

    Returns:
        CandleListResponse wrapping projected candle rows.

    Raises:
        HTTPException: For unsupported timeframe, a malformed range, or mapped
            service failures.
    """
    if timeframe not in _CANDLE_QUERY_VALID_TIMEFRAMES:
        raise HTTPException(
            status_code=400,
            detail=f"Unsupported timeframe: {timeframe!r}",
        )
    if (start is None) != (end is None):
        raise HTTPException(
            status_code=400,
            detail="start and end must be provided together",
        )
    if start is not None and end is not None and start >= end:
        raise HTTPException(
            status_code=400,
            detail="start must be strictly before end",
        )
    try:
        cache: MarketCacheService | None = getattr(request.app.state, "market_cache", None)
        if start is not None and end is not None:
            policy = _resolve_candle_read_policy(request)
            result = densify_range_result(
                await fetch_db_range_candles(
                    repo=repo,
                    exchange=cast(AllExchange, exchange),
                    native_symbol=instrument,
                    timeframe=timeframe,
                    start=start,
                    end=end,
                    limit=limit,
                    as_of=as_of,
                ),
                timeframe,
                as_of,
                policy.gap_fill_minutes,
                limit,
            )
        else:
            result = await fetch_candle_query(
                cache=cache,
                repo=repo,
                exchange=cast(AllExchange, exchange),
                native_symbol=instrument,
                timeframe=timeframe,
                limit=limit,
                as_of=as_of,
                policy=_resolve_candle_read_policy(request),
            )
        items = [
            project_query_row_to_candle_data(row, instrument=instrument, exchange=exchange)
            for row in result.rows
        ]
        return _wrap_candle_list_response(request, items)
    except HTTPException:
        raise
    except Exception as exc:
        logger.error(f"Failed to fetch candles for {instrument}: {exc}")
        raise HTTPException(status_code=500, detail="Failed to fetch candle data") from exc


async def _handle_get_candles_db(
    request: Request,
    repo: Repository,
    instrument: str,
    exchange: MarketDataExchange,
    timeframe: str,
    limit: int,
    as_of: datetime | None,
) -> CandleListResponse:
    """Fetch DB-only candles for diagnostic reads.

    Args:
        request: FastAPI request carrying REST tracker state.
        repo: Database repository.
        instrument: Native symbol to query.
        exchange: Exchange name to query.
        timeframe: Candle timeframe.
        limit: Maximum number of candles to return.
        as_of: Optional point-in-time query timestamp.

    Returns:
        CandleListResponse wrapping projected candle rows.

    Raises:
        HTTPException: For unsupported timeframe or mapped service failures.
    """
    if timeframe not in _CANDLE_QUERY_VALID_TIMEFRAMES:
        raise HTTPException(
            status_code=400,
            detail=f"Unsupported timeframe: {timeframe!r}",
        )
    try:
        result = await fetch_db_only_candles(
            repo=repo,
            exchange=cast(AllExchange, exchange),
            native_symbol=instrument,
            timeframe=timeframe,
            limit=limit,
            as_of=as_of,
        )
        items = [
            project_query_row_to_candle_data(row, instrument=instrument, exchange=exchange)
            for row in result.rows
        ]
        return _wrap_candle_list_response(request, items)
    except HTTPException:
        raise
    except Exception as exc:
        logger.error(f"Failed to fetch DB candles for {instrument}: {exc}")
        raise HTTPException(status_code=500, detail="Failed to fetch candle data") from exc


async def _handle_get_candles_cache(
    request: Request,
    repo: Repository,
    instrument: str,
    exchange: MarketDataExchange,
    timeframe: str,
    limit: int,
) -> CachedCandlesResponse:
    """Fetch cache-only candles with DB fallback for long frames.

    Args:
        request: FastAPI request carrying cache and REST tracker state.
        repo: Database repository used for long-frame fallback.
        instrument: Native symbol to query.
        exchange: Exchange name to query.
        timeframe: Candle timeframe.
        limit: Maximum number of candles to return.

    Returns:
        CachedCandlesResponse wrapping cache diagnostic payload.

    Raises:
        HTTPException: For unsupported timeframe or mapped service failures.
    """
    if timeframe not in _CANDLE_QUERY_VALID_TIMEFRAMES:
        raise HTTPException(
            status_code=400,
            detail=f"Unsupported timeframe: {timeframe!r}",
        )
    cache: MarketCacheService | None = getattr(request.app.state, "market_cache", None)
    try:
        result = await fetch_cache_only_candles(
            cache=cache,
            repo=repo,
            exchange=cast(AllExchange, exchange),
            native_symbol=instrument,
            timeframe=timeframe,
            limit=limit,
        )
    except CacheUnavailableError as exc:
        raise HTTPException(
            status_code=503,
            detail=str(exc),
        ) from exc
    except HTTPException:
        raise
    except Exception as exc:
        logger.error(f"Failed to fetch cache candles for {instrument}: {exc}")
        raise HTTPException(status_code=500, detail="Failed to fetch cache candle data") from exc
    return _wrap_cached_candles_response(request, result)


async def _handle_get_signals(
    request: Request,
    principal: AuthPrincipal,
    repo: Repository,
    instrument: str | None,
    strategy: str | None,
    exchange: OrderExchange | None,
    hours: int,
    limit: int,
    as_of: datetime | None,
    operator_public_id: str | None,
    wallet_public_id: str | None,
) -> SignalListResponse:
    """Fetch trading signals with optional filters.

    Args:
        request: FastAPI request carrying REST tracker state.
        principal: Authenticated user principal.
        repo: Database repository.
        instrument: Optional instrument symbol filter.
        strategy: Optional strategy name filter.
        exchange: Optional exchange filter.
        hours: Hours of history to return.
        limit: Maximum number of signals to return.
        as_of: Optional point-in-time query timestamp.
        operator_public_id: Optional operator scope.
        wallet_public_id: Optional wallet scope.

    Returns:
        SignalListResponse wrapping projected signal rows.

    Raises:
        HTTPException: For mapped service failures or scope errors.
    """
    processing_date = as_of or datetime.now(UTC)
    try:
        target_wallets = await resolve_readable_wallets(
            principal, repo, operator_public_id, wallet_public_id
        )
        since = processing_date - timedelta(hours=hours)
        rows = await repo.get_signals(
            since=since,
            limit=limit,
            as_of=processing_date,
            instrument=instrument,
            strategy=strategy,
            exchange=exchange,
            wallet_public_ids=target_wallets,
        )
        items = [SignalData(**cast(dict[str, Any], r)) for r in rows]
        tracker: SequenceTracker = request.app.state.rest_tracker
        sid = tracker.session_id
        seq = tracker.next_sequence(_REST_DATA_STREAM)
        ts = dt.datetime.now(dt.UTC)
        pid = str(uuid7())
        return SignalListResponse(
            session_id=sid,
            sequence_id=seq,
            public_id=pid,
            timestamp=ts,
            payload=items,
            count=len(items),
        )
    except HTTPException:
        raise
    except Exception as exc:
        logger.error(f"Failed to fetch signals: {exc}")
        raise HTTPException(status_code=500, detail="Failed to fetch signals") from exc


def _create_candles_signals_router() -> APIRouter:
    """Create router for candles and signals endpoints.

    Returns:
        APIRouter with candles and signals endpoints.
    """
    router = APIRouter()

    @router.get(
        "/candles",
        response_model=None,
        responses={
            200: {"model": CandleListResponse},
            400: {"description": "Invalid timeframe"},
            500: {"description": _INTERNAL_SERVER_ERROR_DESCRIPTION},
        },
    )
    async def get_candles(
        request: Request,
        _auth: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_MARKET_DATA))],
        _csrf: Annotated[None, Depends(validate_csrf_token)],
        repo: Annotated[Repository, Depends(get_repository_dependency)],
        instrument: Annotated[str, Query(description="Instrument symbol")],
        exchange: Annotated[MarketDataExchange, Query(description="Exchange name")],
        timeframe: Annotated[str, Query(description="Timeframe: 1m/5m/15m/30m/1h/4h/1d")],
        limit: Annotated[
            int, Query(ge=1, le=1000, description="Number of candles to return")
        ] = 100,
        as_of: Annotated[datetime | None, Query(description="Point-in-time query (UTC)")] = None,
        start: Annotated[
            datetime | None,
            Query(description="Market-time window start (open_at, UTC); pair with end"),
        ] = None,
        end: Annotated[
            datetime | None,
            Query(description="Market-time window end (open_at, UTC); pair with start"),
        ] = None,
    ) -> CandleListResponse:
        """Fetch historical candle data with smart cache/DB routing.

        The public façade: live reads (``as_of`` absent) for the
        cache-eligible timeframes (1m / 5m / 15m / 30m) are served
        from the in-process :class:`MarketCacheService`, with the DB
        backfilling older bars when the cache is short. Point-in-time
        queries and 1h/4h/1d frames always read from the persisted
        ``candles`` table. Old iOS / snapper-mcp / the legacy frontend
        hook benefit automatically when ``MarketPersistPolicy`` is OFF
        for the instrument because the cache fills the gap that DB
        used to expose as an empty array.

        Args:
            request: FastAPI request (provides REST tracker provenance
                + access to ``app.state.market_cache``).
            _auth: Authenticated user with READ_MARKET_DATA permission.
            _csrf: CSRF token validation.
            repo: Database repository.
            instrument: Native symbol to query (e.g. ``BTC-USD``).
            exchange: Exchange name to query.
            timeframe: Candle timeframe (e.g. ``1m`` / ``1h``).
            limit: Maximum number of candles to return.
            as_of: Optional point-in-time query timestamp. When set,
                hard-routes to DB so time-travel cannot lie.
            start: Optional inclusive market-time window start (``open_at``,
                UTC). Paired with ``end`` it reads a DB range by market time
                (the time-travel scrubber), independent of the SCD2 ``as_of``
                write-time so bulk-backfilled history is reachable.
            end: Optional inclusive market-time window end (``open_at``, UTC);
                must accompany ``start`` and be strictly after it.

        Returns:
            CandleListResponse wrapping the candle data (empty payload
            if neither cache nor DB have rows for the instrument).

        Raises:
            HTTPException(400): ``timeframe`` outside the supported set, or a
                malformed range (only one of ``start``/``end``, or
                ``start >= end``).
        """
        return await _handle_get_candles(
            request,
            repo,
            instrument,
            exchange,
            timeframe,
            limit,
            as_of,
            start,
            end,
        )

    @router.get(
        "/candles/db",
        response_model=None,
        responses={
            200: {"model": CandleListResponse},
            400: {"description": "Invalid timeframe"},
            500: {"description": _INTERNAL_SERVER_ERROR_DESCRIPTION},
        },
    )
    async def get_candles_db(
        request: Request,
        _auth: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_MARKET_DATA))],
        _csrf: Annotated[None, Depends(validate_csrf_token)],
        repo: Annotated[Repository, Depends(get_repository_dependency)],
        instrument: Annotated[str, Query(description="Instrument symbol")],
        exchange: Annotated[MarketDataExchange, Query(description="Exchange name")],
        timeframe: Annotated[str, Query(description="Timeframe: 1m/5m/15m/30m/1h/4h/1d")],
        limit: Annotated[
            int, Query(ge=1, le=1000, description="Number of candles to return")
        ] = 100,
        as_of: Annotated[datetime | None, Query(description="Point-in-time query (UTC)")] = None,
    ) -> CandleListResponse:
        """Explicit DB-only candle read for operators.

        Bypasses the cache unconditionally so operators can verify the
        persisted ``candles`` table directly (e.g. answering "is the
        cache lying?" during incident response). Response shape is the
        same ``CandleListResponse`` as ``/api/candles`` so the URL is
        a drop-in substitute for one-off ops queries.

        Args:
            request: FastAPI request (REST tracker provenance).
            _auth: Authenticated user with READ_MARKET_DATA permission.
            _csrf: CSRF token validation.
            repo: Database repository.
            instrument: Native symbol to query.
            exchange: Exchange name.
            timeframe: Candle timeframe.
            limit: Maximum candles to return.
            as_of: Optional point-in-time query timestamp.

        Returns:
            CandleListResponse wrapping the persisted candle rows
            (empty payload if no instrument found).

        Raises:
            HTTPException(400): ``timeframe`` outside the supported set.
        """
        return await _handle_get_candles_db(
            request,
            repo,
            instrument,
            exchange,
            timeframe,
            limit,
            as_of,
        )

    @router.get(
        "/candles/cache",
        response_model=None,
        responses={
            200: {"model": CachedCandlesResponse},
            400: {"description": "Invalid timeframe"},
            500: {"description": _INTERNAL_SERVER_ERROR_DESCRIPTION},
            503: {"description": "Market cache not initialized"},
        },
    )
    async def get_candles_cache(
        request: Request,
        _auth: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_MARKET_DATA))],
        _csrf: Annotated[None, Depends(validate_csrf_token)],
        repo: Annotated[Repository, Depends(get_repository_dependency)],
        instrument: Annotated[str, Query(description="Native symbol (e.g. BTC-USD)")],
        exchange: Annotated[MarketDataExchange, Query(description="Exchange name")],
        timeframe: Annotated[str, Query(description="Timeframe: 1m/5m/15m/30m/1h/4h/1d")] = "1m",
        limit: Annotated[
            int, Query(ge=1, le=1000, description="Number of candles to return")
        ] = 100,
    ) -> CachedCandlesResponse:
        """Explicit cache-only candle read with diagnostic extras.

        The diagnostic view of the in-process :class:`MarketCacheService`.
        Drives the ``CacheWarmingBanner`` UI through three extra fields
        on the payload — ``is_warm`` (cache satisfied the requested
        ``limit``), ``source`` (``cache`` / ``derived`` / ``db``), and
        ``sample_count``.

        Returns ``[]`` with ``is_warm=False`` when the cache is cold
        for the requested instrument; does NOT silently fall back to
        DB for cache-eligible timeframes (1m / 5m / 15m / 30m). Long
        frames (1h / 4h / 1d) fall through to the repository because
        the cache literally cannot serve them — the discriminator
        surfaces this as ``source="db"``.

        Args:
            request: FastAPI request (REST tracker provenance).
            _auth: Authenticated user with READ_MARKET_DATA permission.
            _csrf: CSRF token validation.
            repo: Database repository (used for the 1h/4h/1d fallback).
            instrument: Native symbol to query.
            exchange: Exchange name.
            timeframe: Candle timeframe.
            limit: Maximum candles to return.

        Returns:
            CachedCandlesResponse wrapping the cache-shaped payload.

        Raises:
            HTTPException(400): Unsupported timeframe.
            HTTPException(503): Market cache not initialized and the
                requested timeframe is cache-eligible.
        """
        return await _handle_get_candles_cache(
            request,
            repo,
            instrument,
            exchange,
            timeframe,
            limit,
        )

    @router.get("/signals", responses={500: {"description": _INTERNAL_SERVER_ERROR_DESCRIPTION}})
    async def get_signals(
        request: Request,
        _auth: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_SIGNALS))],
        _csrf: Annotated[None, Depends(validate_csrf_token)],
        repo: Annotated[Repository, Depends(get_repository_dependency)],
        instrument: Annotated[str | None, Query(description="Filter by instrument")] = None,
        strategy: Annotated[str | None, Query(description="Filter by strategy")] = None,
        exchange: Annotated[OrderExchange | None, Query(description="Filter by exchange")] = None,
        hours: Annotated[int, Query(le=168, description="Hours of history to return")] = 24,
        limit: Annotated[int, Query(le=1000, description="Number of signals to return")] = 100,
        as_of: Annotated[datetime | None, Query(description="Point-in-time query (UTC)")] = None,
        operator_public_id: Annotated[str | None, Query(description="Scope to operator")] = None,
        wallet_public_id: Annotated[str | None, Query(description="Scope to wallet")] = None,
    ) -> SignalListResponse:
        """Fetch trading signals with optional filters.

        Args:
            request: FastAPI request (provides REST tracker for provenance).
            _auth: Authenticated user with READ_SIGNALS permission.
            _csrf: CSRF token validation.
            repo: Database repository.
            instrument: Optional instrument symbol filter.
            strategy: Optional strategy name filter.
            exchange: Optional exchange filter.
            hours: Hours of history to return.
            limit: Maximum number of signals to return.
            as_of: Optional point-in-time query timestamp.
            operator_public_id: Optional operator scope (403 if foreign).
            wallet_public_id: Optional wallet scope (403 if inaccessible).

        Returns:
            SignalListResponse wrapping the signal data.
        """
        return await _handle_get_signals(
            request,
            _auth,
            repo,
            instrument,
            strategy,
            exchange,
            hours,
            limit,
            as_of,
            operator_public_id,
            wallet_public_id,
        )

    return router


def _create_exchange_router() -> APIRouter:
    """Create router for exchange and instrument discovery endpoints.

    Returns:
        APIRouter with exchanges and instruments-per-exchange endpoints.
    """
    router = APIRouter()

    @router.get(
        "/exchanges",
        responses={500: {"description": _INTERNAL_SERVER_ERROR_DESCRIPTION}},
    )
    async def get_exchanges(
        request: Request,
        _auth: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_MARKET_DATA))],
        _csrf: Annotated[None, Depends(validate_csrf_token)],
        repo: Annotated[Repository, Depends(get_repository_dependency)],
        as_of: Annotated[datetime | None, Query(description="Point-in-time query (UTC)")] = None,
    ) -> ExchangeListResponse:
        """Return distinct exchange names from symbol_aliases.

        Args:
            request: FastAPI request (provides REST tracker for provenance).
            _auth: Authenticated user with READ_MARKET_DATA permission.
            _csrf: CSRF token validation.
            repo: Database repository.
            as_of: Optional point-in-time query timestamp.

        Returns:
            ExchangeListResponse wrapping the exchange name list.
        """
        try:
            now = as_of or datetime.now(UTC)
            items = await repo.get_exchanges(as_of=now)
            tracker: SequenceTracker = request.app.state.rest_tracker
            sid = tracker.session_id
            seq = tracker.next_sequence(_REST_DATA_STREAM)
            ts = dt.datetime.now(dt.UTC)
            pid = str(uuid7())
            return ExchangeListResponse(
                session_id=sid,
                sequence_id=seq,
                public_id=pid,
                timestamp=ts,
                payload=items,
                count=len(items),
            )
        except Exception as exc:
            logger.error(f"Failed to fetch exchanges: {exc}")
            raise HTTPException(status_code=500, detail="Failed to fetch exchanges") from exc

    @router.get(
        "/exchanges/{exchange}/instruments",
        responses={500: {"description": _INTERNAL_SERVER_ERROR_DESCRIPTION}},
    )
    async def get_exchange_instruments(
        request: Request,
        exchange: str,
        _auth: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_MARKET_DATA))],
        _csrf: Annotated[None, Depends(validate_csrf_token)],
        repo: Annotated[Repository, Depends(get_repository_dependency)],
        as_of: Annotated[datetime | None, Query(description="Point-in-time query (UTC)")] = None,
    ) -> InstrumentListResponse:
        """Return distinct native symbols available on a given exchange.

        Args:
            request: FastAPI request (provides REST tracker for provenance).
            exchange: Exchange name to query instruments for.
            _auth: Authenticated user with READ_MARKET_DATA permission.
            _csrf: CSRF token validation.
            repo: Database repository.
            as_of: Optional point-in-time query timestamp.

        Returns:
            InstrumentListResponse wrapping the instrument symbol list.
        """
        try:
            now = as_of or datetime.now(UTC)
            items = await repo.get_exchange_instruments(exchange=exchange, as_of=now)
            tracker: SequenceTracker = request.app.state.rest_tracker
            sid = tracker.session_id
            seq = tracker.next_sequence(_REST_DATA_STREAM)
            ts = dt.datetime.now(dt.UTC)
            pid = str(uuid7())
            return InstrumentListResponse(
                session_id=sid,
                sequence_id=seq,
                public_id=pid,
                timestamp=ts,
                payload=items,
                count=len(items),
            )
        except Exception as exc:
            logger.error(f"Failed to fetch instruments for {exchange}: {exc}")
            raise HTTPException(status_code=500, detail="Failed to fetch instruments") from exc

    @router.get(
        "/exchanges/{exchange}/instruments/detail",
        responses={500: {"description": _INTERNAL_SERVER_ERROR_DESCRIPTION}},
    )
    async def get_exchange_instruments_detail(
        request: Request,
        exchange: str,
        _auth: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_MARKET_DATA))],
        _csrf: Annotated[None, Depends(validate_csrf_token)],
        repo: Annotated[Repository, Depends(get_repository_dependency)],
        as_of: Annotated[datetime | None, Query(description="Point-in-time query (UTC)")] = None,
    ) -> InstrumentDetailListResponse:
        """Return capability-aware instrument rows for a given exchange.

        Each row carries ``can_trade``, ``can_market_data``,
        ``instrument_kind``, and ``expiry_at`` so the frontend can render
        a "Market-data only" badge and disable order-entry for
        TradFi-style instruments without a second round-trip.

        Args:
            request: FastAPI request (provides REST tracker for provenance).
            exchange: Exchange name to query instruments for.
            _auth: Authenticated user with READ_MARKET_DATA permission.
            _csrf: CSRF token validation.
            repo: Database repository.
            as_of: Optional point-in-time query timestamp.

        Returns:
            InstrumentDetailListResponse wrapping the instrument detail list.
        """
        try:
            now = as_of or datetime.now(UTC)
            rows = await repo.get_exchange_instruments_detail(exchange=exchange, as_of=now)
            tracker: SequenceTracker = request.app.state.rest_tracker
            sid = tracker.session_id
            ts = dt.datetime.now(dt.UTC)
            payload = [
                InstrumentDetailData(
                    session_id=sid,
                    sequence_id=tracker.next_sequence(_REST_DATA_STREAM),
                    public_id=str(uuid7()),
                    timestamp=ts,
                    instrument_public_id=row["instrument_public_id"],
                    symbol_public_id=row["symbol_public_id"],
                    symbol=row["symbol"],
                    exchange=row["exchange"],
                    can_trade=row["can_trade"],
                    can_market_data=row["can_market_data"],
                    instrument_resolved=row["instrument_resolved"],
                    instrument_kind=row["instrument_kind"],
                    expiry_at=row["expiry_at"],
                )
                for row in rows
            ]
            return InstrumentDetailListResponse(
                session_id=sid,
                sequence_id=tracker.next_sequence(_REST_DATA_STREAM),
                public_id=str(uuid7()),
                timestamp=ts,
                payload=payload,
                count=len(payload),
            )
        except Exception as exc:
            logger.error(f"Failed to fetch instrument detail for {exchange}: {exc}")
            raise HTTPException(
                status_code=500, detail="Failed to fetch instrument detail"
            ) from exc

    return router


@contextmanager
def _translate_endpoint_errors(operation: str, detail: str) -> Iterator[None]:
    """Map unexpected endpoint failures while preserving explicit HTTP errors."""
    try:
        yield
    except HTTPException:
        raise
    except Exception as exc:
        logger.error(f"Failed to {operation}: {exc}")
        raise HTTPException(status_code=500, detail=detail) from exc


async def _orders_with_owned_keys(
    repo: Repository, rows: list[OrderRow], principal: AuthPrincipal, as_of: datetime
) -> list[OrderData]:
    """Build order items, adding the idempotency key for the caller's own plans.

    The key lets a mobile client settle a create whose outcome was unknown.
    It is looked up by the caller's ``user_public_id``, the identity the
    create route stores in ``execution_plans.created_by_user_id``, so another
    reader of the wallet never receives it. A session without a UUID public
    ID (a legacy blank claim) gets no keys and no lookup: the column is a
    UUID, and a username must never stand in for another user's ID.

    Args:
        repo: Database repository.
        rows: Order rows for the requested page.
        principal: Authenticated caller.
        as_of: Point-in-time used for the order query.

    Returns:
        Order items in row order.
    """
    keys: dict[str, str] = {}
    if rows and _is_uuid(principal.user_public_id):
        keys = await repo.get_owned_idempotency_keys(
            [row["public_id"] for row in rows], principal.user_public_id, as_of
        )
    return [
        OrderData(**cast(dict[str, Any], row), idempotency_key=keys.get(row["public_id"]))
        for row in rows
    ]


def _is_uuid(value: str) -> bool:
    """Return whether ``value`` is a well-formed UUID string.

    Args:
        value: Candidate identifier.

    Returns:
        True only for a parseable UUID.
    """
    if not value:
        return False
    try:
        UUID(value)
    except ValueError:
        return False
    return True


async def _with_protect_eligibility(
    repo: Repository,
    items: list[PositionData],
    principal: AuthPrincipal,
    current_at: datetime | None,
) -> list[PositionData]:
    """Set ``can_protect`` on each position from the caller's current authority.

    Mirrors the bracket and trailing-stop create routes: the cycle must be
    open, and its wallet and operator must pass the trade-plane check. On a
    shared wallet, a cycle owned by another operator is therefore not
    protectable, and clients can hide the action instead of meeting a 403.
    A point-in-time read (``as_of`` set) does not claim present authority,
    so its payloads are returned unchanged with ``can_protect`` unset.

    Args:
        repo: Database repository.
        items: Position payloads for the response.
        principal: Authenticated caller.
        current_at: The current read's processing time, which the cycle
            lookup uses as the create routes do, or None for a point-in-time
            read.

    Returns:
        The payloads, in order, with ``can_protect`` set on a current read.
    """
    if current_at is None:
        return items
    cycle_ids = [item.position_cycle_public_id for item in items if item.position_cycle_public_id]
    scopes = (
        await repo.get_position_cycle_scopes_by_public_ids(cycle_ids, current_at)
        if cycle_ids
        else {}
    )
    open_scopes = {
        cycle_id: (scope["wallet_public_id"], scope["operator_public_id"])
        for cycle_id, scope in scopes.items()
        if scope["status"] == "open"
    }
    allowed = await tradable_wallet_operator_pairs(principal, repo, open_scopes.values())
    return [
        item.model_copy(
            update={"can_protect": open_scopes.get(item.position_cycle_public_id or "") in allowed}
        )
        for item in items
    ]


@dataclass(frozen=True)
class _OrderListRequest:
    """Bind the negotiated order format to the request that owns the response."""

    request: Request
    order_terms: Annotated[
        str | None, Query(description="Set to 1 to include post_only and inert_flags")
    ] = None

    def response(self, items: list[OrderData]) -> OrderListResponse:
        """Serialize already scoped orders for this client.

        Args:
            items: Validated orders visible to the caller.

        Returns:
            The full response or its legacy projection for strict clients.
            The route excludes unset fields, so mark all existing defaults
            as present before removing only the two negotiated fields.
        """
        tracker: SequenceTracker = self.request.app.state.rest_tracker
        sid = tracker.session_id
        seq = tracker.next_sequence(_REST_DATA_STREAM)
        ts = dt.datetime.now(dt.UTC)
        pid = str(uuid7())
        result = OrderListResponse(
            session_id=sid,
            sequence_id=seq,
            public_id=pid,
            timestamp=ts,
            payload=items,
            count=len(items),
        )
        result.model_fields_set.update(OrderListResponse.model_fields)
        for item in result.payload:
            item.model_fields_set.update(OrderData.model_fields)
            if self.order_terms != "1":
                item.model_fields_set.difference_update(ORDER_TERM_FIELDS)
        return result


def _create_orders_executions_router() -> APIRouter:
    """Create router for orders, executions, and positions endpoints.

    Returns:
        APIRouter with orders, executions, and positions endpoints.
    """
    router = APIRouter()

    @router.get(
        "/orders",
        response_model_exclude_unset=True,
        responses={500: {"description": _INTERNAL_SERVER_ERROR_DESCRIPTION}},
    )
    async def get_orders(
        context: Annotated[_OrderListRequest, Depends()],
        _auth: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_ORDERS))],
        _csrf: Annotated[None, Depends(validate_csrf_token)],
        repo: Annotated[Repository, Depends(get_repository_dependency)],
        symbol: Annotated[str | None, Query(description="Symbol to filter by")] = None,
        exchange: Annotated[OrderExchange | None, Query(description="Filter by exchange")] = None,
        limit: Annotated[int, Query(ge=1, le=1000, description="Number of orders to return")] = 100,
        offset: Annotated[int, Query(ge=0, description="Number of orders to skip")] = 0,
        as_of: Annotated[datetime | None, Query(description="Point-in-time query (UTC)")] = None,
        operator_public_id: Annotated[str | None, Query(description="Scope to operator")] = None,
        wallet_public_id: Annotated[str | None, Query(description="Scope to wallet")] = None,
    ) -> OrderListResponse:
        """Fetch orders with optional filters.

        Args:
            context: Request tracker and negotiated order terms.
            _auth: Authenticated user with READ_ORDERS permission.
            _csrf: CSRF token validation.
            repo: Database repository.
            symbol: Optional symbol filter.
            exchange: Optional exchange filter.
            limit: Maximum number of orders to return.
            offset: Number of orders to skip.
            as_of: Optional point-in-time query timestamp.
            operator_public_id: Optional operator scope (403 if foreign).
            wallet_public_id: Optional wallet scope (403 if inaccessible).

        Returns:
            Validated order list, omitting new fields for older strict clients.
        """
        processing_date = as_of or datetime.now(UTC)
        with _translate_endpoint_errors("fetch orders", "Failed to fetch orders"):
            target_wallets = await resolve_readable_wallets(
                _auth, repo, operator_public_id, wallet_public_id
            )
            rows = await repo.get_orders(
                limit=limit,
                offset=offset,
                as_of=processing_date,
                symbol=symbol,
                exchange=exchange,
                wallet_public_ids=target_wallets,
            )
            items = await _orders_with_owned_keys(repo, rows, _auth, processing_date)
            return context.response(items)

    @router.get(
        "/executions",
        responses={500: {"description": _INTERNAL_SERVER_ERROR_DESCRIPTION}},
    )
    async def get_executions(
        request: Request,
        _auth: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_ORDERS))],
        _csrf: Annotated[None, Depends(validate_csrf_token)],
        repo: Annotated[Repository, Depends(get_repository_dependency)],
        limit: Annotated[int, Query(le=1000, description="Number of executions to return")] = 100,
        as_of: Annotated[datetime | None, Query(description="Point-in-time query (UTC)")] = None,
        operator_public_id: Annotated[str | None, Query(description="Scope to operator")] = None,
        wallet_public_id: Annotated[str | None, Query(description="Scope to wallet")] = None,
    ) -> ExecutionListResponse:
        """Fetch execution (fill) records.

        Args:
            request: FastAPI request (provides REST tracker for provenance).
            _auth: Authenticated user with READ_ORDERS permission.
            _csrf: CSRF token validation.
            repo: Database repository.
            limit: Maximum number of executions to return.
            as_of: Optional point-in-time query timestamp.
            operator_public_id: Optional operator scope (403 if foreign).
            wallet_public_id: Optional wallet scope (403 if inaccessible).

        Returns:
            ExecutionListResponse wrapping the execution data.
        """
        processing_date = as_of or datetime.now(UTC)
        with _translate_endpoint_errors("fetch executions", "Failed to fetch executions"):
            target_wallets = await resolve_readable_wallets(
                _auth, repo, operator_public_id, wallet_public_id
            )
            rows = await repo.get_executions(
                limit=limit, as_of=processing_date, wallet_public_ids=target_wallets
            )
            items = [
                ExecutionData(
                    **{
                        "last_size": r["size"],
                        "last_price": r["price"],
                        **{
                            key: value
                            for key, value in cast(dict[str, Any], r).items()
                            if key in ExecutionData.model_fields
                        },
                    }
                )
                for r in rows
            ]
            tracker: SequenceTracker = request.app.state.rest_tracker
            sid = tracker.session_id
            seq = tracker.next_sequence(_REST_DATA_STREAM)
            ts = dt.datetime.now(dt.UTC)
            pid = str(uuid7())
            return ExecutionListResponse(
                session_id=sid,
                sequence_id=seq,
                public_id=pid,
                timestamp=ts,
                payload=items,
                count=len(items),
            )

    @router.get(
        "/positions",
        responses={500: {"description": _INTERNAL_SERVER_ERROR_DESCRIPTION}},
    )
    async def get_positions(
        request: Request,
        _auth: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_POSITIONS))],
        _csrf: Annotated[None, Depends(validate_csrf_token)],
        repo: Annotated[Repository, Depends(get_repository_dependency)],
        as_of: Annotated[datetime | None, Query(description="Point-in-time query (UTC)")] = None,
        operator_public_id: Annotated[str | None, Query(description="Scope to operator")] = None,
        wallet_public_id: Annotated[str | None, Query(description="Scope to wallet")] = None,
    ) -> PositionListResponse:
        """Fetch current portfolio positions.

        ``realized_pnl`` on each returned position is cumulative for the
        ``(instrument, mode, wallet)`` projection across all closed and open
        cycles (net of booked quote and applicable base execution fees and
        funding accruals; unpriced third-currency fees are excluded), whereas
        ``position_cycle_public_id`` identifies only the currently open cycle.
        ``financing`` is ``cash`` or ``leverage`` only when the live Kraken
        Spot shard's fill replay proves it on a current read, and ``unknown``
        otherwise.

        Args:
            request: FastAPI request (provides REST tracker for provenance).
            _auth: Authenticated user with READ_POSITIONS permission.
            _csrf: CSRF token validation.
            repo: Database repository.
            as_of: Optional point-in-time query timestamp.
            operator_public_id: Optional operator scope (403 if foreign).
            wallet_public_id: Optional wallet scope (403 if inaccessible).

        Returns:
            PositionListResponse wrapping the position data.
        """
        processing_date = as_of or datetime.now(UTC)
        with _translate_endpoint_errors("fetch positions", "Failed to fetch positions"):
            target_wallets = await resolve_readable_wallets(
                _auth, repo, operator_public_id, wallet_public_id
            )
            rows = await repo.get_positions(
                as_of=processing_date,
                wallet_public_ids=target_wallets,
                current_marks=as_of is None,
            )
            items = await with_position_financing(
                repo,
                await _with_protect_eligibility(
                    repo,
                    await build_position_payloads(repo, rows, processing_date),
                    _auth,
                    None if as_of is not None else processing_date,
                ),
                as_of is None,
            )
            tracker: SequenceTracker = request.app.state.rest_tracker
            sid = tracker.session_id
            seq = tracker.next_sequence(_REST_DATA_STREAM)
            ts = dt.datetime.now(dt.UTC)
            pid = str(uuid7())
            return PositionListResponse(
                session_id=sid,
                sequence_id=seq,
                public_id=pid,
                timestamp=ts,
                payload=items,
                count=len(items),
            )

    @router.get(
        "/portfolio/accounts",
        response_model=None,
        responses={
            200: {"model": PortfolioAccountStateListResponse},
            500: {"description": _INTERNAL_SERVER_ERROR_DESCRIPTION},
        },
    )
    async def get_portfolio_accounts(
        request: Request,
        _auth: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_ACCOUNT_STATE))],
        _csrf: Annotated[None, Depends(validate_csrf_token)],
        repo: Annotated[Repository, Depends(get_repository_dependency)],
        operator_public_id: Annotated[str | None, Query(description="Scope to operator")] = None,
        wallet_public_id: Annotated[str | None, Query(description="Scope to wallet")] = None,
        include_optional_position_marks: Annotated[
            bool,
            Query(
                description=(
                    "Opt in to nullable mark_price/unrealized_funding and mark_source/mark_as_of metadata"
                )
            ),
        ] = False,
    ) -> PortfolioAccountStateListResponse:
        """Fetch venue account and reconciliation truth (PnL Phase 4).

        Returns the active per-venue account-state rows for the accessible
        wallets, each mapped through the fail-closed read surface: the
        EFFECTIVE status is derived over the stored value (stale/clock_error),
        payloads are revalidated (a parse failure marks the state corrupt),
        and ``is_authoritative`` is set only when the effective status is
        exactly ``observed``. Ambiguous duplicate active rows corrupt the
        whole account presentation as well as its always-present
        ``reconciliation`` object. Reconciliation truth is independently
        revalidated from its durable lineage and can be authoritative only
        for a fresh full matched or mismatched verdict.
        Account state has no historical projection, so there is no ``as_of``
        parameter.

        Args:
            request: FastAPI request (provides REST tracker for provenance).
            _auth: Authenticated user with READ_ACCOUNT_STATE permission.
            _csrf: CSRF token validation.
            repo: Database repository.
            operator_public_id: Optional operator scope (403 if foreign).
            wallet_public_id: Optional wallet scope (403 if inaccessible).
            include_optional_position_marks: Explicit client opt-in for nullable
                position marks/funding and ``mark_source``/``mark_as_of`` fields.

        Returns:
            PortfolioAccountStateListResponse wrapping the account-state data.
        """
        now = datetime.now(UTC)
        with _translate_endpoint_errors(
            "fetch portfolio accounts",
            "Failed to fetch portfolio accounts",
        ):
            target_wallets = await resolve_readable_wallets(
                _auth, repo, operator_public_id, wallet_public_id
            )
            contexts = await repo.get_portfolio_reconciliation_read_contexts(target_wallets)
            items = [
                adapt_account_state_for_client_contract(
                    build_portfolio_account_state(
                        context["account_state"],
                        now,
                        build_portfolio_reconciliation_view(context, now),
                        duplicate_active_rows=context["duplicate_active_rows"],
                    ),
                    include_optional_position_marks=include_optional_position_marks,
                )
                for context in contexts
            ]
            tracker: SequenceTracker = request.app.state.rest_tracker
            sid = tracker.session_id
            seq = tracker.next_sequence(_REST_DATA_STREAM)
            ts = dt.datetime.now(dt.UTC)
            pid = str(uuid7())
            return PortfolioAccountStateListResponse(
                session_id=sid,
                sequence_id=seq,
                public_id=pid,
                timestamp=ts,
                payload=items,
                count=len(items),
            )

    return router


def _gap_detector_stats_to_schema(
    stats: GapDetectorStats,
) -> GapStats:
    """Convert a GapDetectorStats dataclass to a GapStats model.

    Args:
        stats: Gap detector statistics dataclass.

    Returns:
        Pydantic model with the same counter values.
    """
    return GapStats(
        gaps_detected=stats.gaps_detected,
        session_resets=stats.session_resets,
        duplicates=stats.duplicates,
        mid_stream_joins=stats.mid_stream_joins,
        rejected_unstamped=stats.rejected_unstamped,
    )


def _collect_gap_detection_stats(
    manager: WebSocketConnectionManager,
    middleware_gap_detectors: dict[str, Any] | None,
) -> GapDetectionStats:
    """Aggregate gap detection stats from bridge and REST middleware.

    Args:
        manager: WebSocket connection manager with ZMQ bridge.
        middleware_gap_detectors: Per-session gap detectors from the
            provenance middleware (may be None).

    Returns:
        Aggregated gap detection statistics.
    """
    bridge_stats = _gap_detector_stats_to_schema(
        manager.zmq_bridge._gap_detector.stats,
    )
    rest_clients: dict[str, GapStats] = {}
    if middleware_gap_detectors:
        for det_session_id, detector in middleware_gap_detectors.items():
            rest_clients[det_session_id] = _gap_detector_stats_to_schema(
                detector.stats,
            )
    return GapDetectionStats(
        bridge=bridge_stats,
        rest_clients=rest_clients,
    )


def _create_liveness_router() -> APIRouter:
    """Create dependency-free HTTP liveness router excluded from OpenAPI.

    Returns:
        APIRouter exposing ``GET /livez``.
    """
    router = APIRouter()

    @router.get("/livez", include_in_schema=False)
    async def liveness_check(request: Request) -> LivenessResponse:
        """Report HTTP process liveness without touching the database or launcher."""
        tracker: SequenceTracker = request.app.state.rest_tracker
        sid = tracker.session_id
        seq = tracker.next_sequence(_REST_HEALTH_STREAM)
        ts = dt.datetime.now(dt.UTC)
        pid = str(uuid7())
        return LivenessResponse(
            session_id=sid,
            sequence_id=seq,
            public_id=pid,
            timestamp=ts,
            payload=LivenessData(
                session_id=sid,
                sequence_id=seq,
                public_id=str(uuid7()),
                timestamp=ts,
                status="alive",
            ),
        )

    return router


def _create_monitoring_endpoints_router(
    manager: WebSocketConnectionManager,
) -> APIRouter:
    """Create router for monitoring endpoints (health, ws/stats, zmq/health, status).

    Args:
        manager: WebSocket connection manager.

    Returns:
        APIRouter with monitoring endpoints.
    """
    router = APIRouter()
    zmq_bridge = manager.zmq_bridge

    @router.get("/health")
    async def health_check(request: Request) -> HealthCheckResponse:
        tracker: SequenceTracker = request.app.state.rest_tracker
        sid = tracker.session_id
        seq = tracker.next_sequence(_REST_HEALTH_STREAM)
        ts = dt.datetime.now(dt.UTC)
        pid = str(uuid7())
        stats = manager.get_stats()
        middleware_detectors = getattr(request.app.state, "provenance_gap_detectors", None)
        gap_stats = _collect_gap_detection_stats(
            manager,
            middleware_detectors,
        )
        factory: ProcessLauncherService = request.app.state.process_factory
        core_status: HealthStatus = await factory.get_core_health()
        return HealthCheckResponse(
            session_id=sid,
            sequence_id=seq,
            public_id=pid,
            timestamp=ts,
            payload=HealthCheckData(
                session_id=sid,
                sequence_id=seq,
                public_id=str(uuid7()),
                timestamp=ts,
                status=core_status,
                version="0.1.0",
                connections=ConnectionStats(
                    **asdict(stats.connections),
                ),
                topics=HealthTopics(
                    active=stats.connections.active_topics,
                ),
                gap_detection=gap_stats,
            ),
        )

    @router.get("/ws/stats")
    async def websocket_stats(
        request: Request,
        _auth: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_SYSTEM_STATUS))],
        _csrf: Annotated[None, Depends(validate_csrf_token)],
    ) -> WsStatsResponse:
        tracker: SequenceTracker = request.app.state.rest_tracker
        sid = tracker.session_id
        seq = tracker.next_sequence(_REST_HEALTH_STREAM)
        ts = dt.datetime.now(dt.UTC)
        pid = str(uuid7())
        stats = manager.get_stats()
        return WsStatsResponse(
            session_id=sid,
            sequence_id=seq,
            public_id=pid,
            timestamp=ts,
            payload=WsStatsData(
                session_id=sid,
                sequence_id=seq,
                public_id=str(uuid7()),
                timestamp=ts,
                websocket=WebSocketStats(
                    active_connections=len(manager.active_connections),
                    topic_subscribers={
                        topic: len(subs) for topic, subs in manager.topic_subscribers.items()
                    },
                    client_count=len(manager.active_connections),
                ),
                zmq_bridge=ZmqBridgeStats(
                    active_topics=len(zmq_bridge.topic_subscriptions),
                    subscriber_tasks=len(zmq_bridge.subscriber_tasks),
                    available_topics=list(zmq_bridge.available_topics),
                ),
                connections=ConnectionStats(
                    **asdict(stats.connections),
                ),
                topics={
                    k: TopicMetricSnapshot(
                        **asdict(v),
                    )
                    for k, v in stats.topics.items()
                },
                subscriptions=SubscriptionsStats(
                    per_topic={
                        topic: len(subs) for topic, subs in manager.topic_subscribers.items()
                    },
                    per_client={
                        str(id(ws)): list(subs) for ws, subs in manager.client_subscriptions.items()
                    },
                ),
                config=WsStatsConfig(
                    broker_xpub=zmq_bridge.settings.zmq_broker_xpub,
                    heartbeat_interval_ms=_resolve_zmq_heartbeat_interval_ms(request),
                ),
            ),
        )

    @router.get("/zmq/health")
    async def zmq_health_check(
        request: Request,
        _auth: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_SYSTEM_STATUS))],
        _csrf: Annotated[None, Depends(validate_csrf_token)],
    ) -> ZmqHealthResponse:
        error_messages: list[str] = []
        available_topics: list[str] = []
        try:
            if zmq_bridge.context is not None:
                test_socket = zmq_bridge.context.socket(zmq.SUB)
                test_socket.close()
            available_topics = zmq_bridge.get_available_topics()
        except Exception as exc:
            error_messages.append(f"ZMQ context error: {exc}")
            available_topics = zmq_bridge.get_available_topics()
        stats = manager.get_stats()
        status: HealthStatus = (
            HealthStatusEnum.HEALTHY if not error_messages else HealthStatusEnum.ERROR
        )
        tracker: SequenceTracker = request.app.state.rest_tracker
        sid = tracker.session_id
        seq = tracker.next_sequence(_REST_HEALTH_STREAM)
        ts = dt.datetime.now(dt.UTC)
        pid = str(uuid7())
        return ZmqHealthResponse(
            session_id=sid,
            sequence_id=seq,
            public_id=pid,
            timestamp=ts,
            payload=ZmqHealthData(
                session_id=sid,
                sequence_id=seq,
                public_id=str(uuid7()),
                timestamp=ts,
                status=status,
                components=ZmqComponents(
                    zmq_context=(
                        ComponentStatusEnum.OK if not error_messages else ComponentStatusEnum.ERROR
                    ),
                    websocket_manager=ComponentStatusEnum.OK,
                    active_connections=stats.connections.active_connections,
                ),
                config=ZmqConfig(
                    available_topics=available_topics,
                ),
                connections=ConnectionStats(
                    **asdict(stats.connections),
                ),
                message_stats={
                    k: TopicMetricSnapshot(
                        **asdict(v),
                    )
                    for k, v in stats.topics.items()
                },
                errors=error_messages,
            ),
        )

    @router.get("/metrics/rest-rate")
    async def rest_rate_metrics(
        request: Request,
        _auth: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_SYSTEM_STATUS))],
        _csrf: Annotated[None, Depends(validate_csrf_token)],
    ) -> RestRateResponse:
        """Return rolling REST call rates + utilization per exchange.

        Reads the process-scoped ``RestCallTracker`` snapshot and
        projects it into the typed envelope used by the other
        monitoring endpoints. Gated behind ``READ_SYSTEM_STATUS`` so a
        viewer role can see rate-limit health without having any
        trading permission.
        """
        tracker: SequenceTracker = request.app.state.rest_tracker
        sid = tracker.session_id
        seq = tracker.next_sequence(_REST_HEALTH_STREAM)
        ts = dt.datetime.now(dt.UTC)
        pid = str(uuid7())
        snapshot = get_rest_call_tracker().snapshot()
        exchanges: dict[str, RestRateExchangeStats] = {}
        for exchange, row in snapshot.items():
            exchanges[exchange] = RestRateExchangeStats(
                rps_1s=float(row.get("rps_1s") or 0.0),
                rps_10s=float(row.get("rps_10s") or 0.0),
                rps_60s=float(row.get("rps_60s") or 0.0),
                limit_rps=row.get("limit_rps"),
                utilization=row.get("utilization"),
            )
        return RestRateResponse(
            session_id=sid,
            sequence_id=seq,
            public_id=pid,
            timestamp=ts,
            payload=RestRateData(
                session_id=sid,
                sequence_id=seq,
                public_id=str(uuid7()),
                timestamp=ts,
                exchanges=exchanges,
            ),
        )

    @router.get("/status")
    async def get_system_status(
        request: Request,
        _auth: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_SYSTEM_STATUS))],
        _csrf: Annotated[None, Depends(validate_csrf_token)],
    ) -> SystemStatusResponse:
        process_factory: ProcessLauncherService = request.app.state.process_factory
        tracker: SequenceTracker = request.app.state.rest_tracker
        sid = tracker.session_id
        seq = tracker.next_sequence(_REST_HEALTH_STREAM)
        ts = dt.datetime.now(dt.UTC)
        pid = str(uuid7())
        trader_status = _resolve_trader_status(process_factory)
        data = SystemStatusData(
            session_id=sid,
            sequence_id=seq,
            public_id=str(uuid7()),
            timestamp=ts,
            trader=trader_status,
            backtests={},
            strategies=_collect_strategy_statuses(process_factory),
        )
        return SystemStatusResponse(
            session_id=sid,
            sequence_id=seq,
            public_id=pid,
            timestamp=ts,
            payload=data,
        )

    return router


def _resolve_underlying_query_time(as_of: datetime | None) -> datetime:
    """Return the requested point-in-time or the current UTC instant."""
    return as_of or datetime.now(UTC)


def _normalize_utc(timestamp: datetime) -> datetime:
    """Normalize a required datetime to UTC, assuming naive values are UTC."""
    if timestamp.tzinfo:
        return timestamp.astimezone(UTC)
    return timestamp.replace(tzinfo=UTC)


def _normalize_optional_utc(as_of: datetime | None) -> datetime:
    """Normalize an optional datetime to UTC, defaulting missing values to now."""
    if as_of is None:
        return datetime.now(UTC)
    return _normalize_utc(as_of)


def _get_rest_data_response_metadata(
    request: Request,
) -> tuple[SequenceTracker, str, int, datetime, str]:
    """Return tracker state for one REST data response envelope."""
    tracker = cast(SequenceTracker, request.app.state.rest_tracker)
    return (
        tracker,
        tracker.session_id,
        tracker.next_sequence(_REST_DATA_STREAM),
        dt.datetime.now(dt.UTC),
        str(uuid7()),
    )


def _build_underlying_asset_items(
    assets: list[UnderlyingAssetRow],
    repo: Repository,
    locale: str,
) -> list[UnderlyingAssetData]:
    """Project underlying rows into API payload items."""
    return [
        UnderlyingAssetData(
            public_id=asset["public_id"],
            session_id=asset["session_id"],
            sequence_id=asset["sequence_id"],
            timestamp=asset["timestamp"],
            ticker=asset["ticker"],
            name=repo.resolve_underlying_name(asset, locale),
            asset_class=asset["asset_class"],
            sector=asset["sector"],
            description=repo.resolve_underlying_description(asset, locale),
            instrument_count=asset["instrument_count"],
        )
        for asset in assets
    ]


def _build_underlying_instrument_items(
    rows: list[InstrumentUnderlyingRow],
) -> list[UnderlyingInstrumentData]:
    """Project underlying-instrument mapping rows into API payload items."""
    return [
        UnderlyingInstrumentData(
            public_id=row["public_id"],
            session_id=row["session_id"],
            sequence_id=row["sequence_id"],
            timestamp=row["timestamp"],
            instrument_public_id=row["instrument_public_id"],
            native_symbol=row["native_symbol"],
            exchange=row["exchange"],
            asset_type=row["asset_type"],
            relationship_type=row["relationship_type"],
            contract_family=row["contract_family"],
        )
        for row in rows
    ]


def _build_contract_items(
    rows: list[InstrumentContractRow],
    tracker: SequenceTracker,
    session_id: str,
) -> list[ContractData]:
    """Project contract rows into API payload items with fresh provenance."""
    return [
        ContractData(
            public_id=str(uuid7()),
            session_id=session_id,
            sequence_id=tracker.next_sequence(_REST_DATA_STREAM),
            timestamp=dt.datetime.now(dt.UTC),
            instrument_public_id=row["instrument_public_id"],
            native_symbol=row["native_symbol"],
            exchange=row["exchange"],
            expiry_at=row["expiry_at"],
            instrument_kind=row["instrument_kind"],
            relationship_type=row["relationship_type"],
            contract_family=row["contract_family"],
            is_front_month=row["is_front_month"],
        )
        for row in rows
    ]


def _build_continuous_candle_items(
    candles: list[ContinuousCandleRow],
    tracker: SequenceTracker,
    session_id: str,
) -> list[ContinuousCandleData]:
    """Project continuous-candle rows into API payload items."""
    return [
        ContinuousCandleData(
            public_id=str(uuid7()),
            session_id=session_id,
            sequence_id=tracker.next_sequence(_REST_DATA_STREAM),
            timestamp=dt.datetime.now(dt.UTC),
            open_at=candle["open_at"],
            timeframe=candle["timeframe"],
            open=candle["open"],
            high=candle["high"],
            low=candle["low"],
            close=candle["close"],
            volume=candle["volume"],
            vwap=candle["vwap"],
            trades=candle["trades"],
            source_contract=candle["source_contract"],
            adjustment_factor=candle["adjustment_factor"],
        )
        for candle in candles
    ]


async def _get_underlyings(
    request: Request,
    principal: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_MARKET_DATA))],
    _csrf: Annotated[None, Depends(validate_csrf_token)],
    repo: Annotated[Repository, Depends(get_repository_dependency)],
    as_of: Annotated[datetime | None, Query(description="Point-in-time query (UTC)")] = None,
) -> UnderlyingAssetListResponse:
    """Return all underlying assets with instrument counts."""
    try:
        assets = await repo.get_underlying_assets(as_of=_resolve_underlying_query_time(as_of))
        locale = await resolve_caller_default_language(repo, principal)
        _tracker, session_id, sequence_id, timestamp, public_id = _get_rest_data_response_metadata(
            request
        )
        items = _build_underlying_asset_items(assets, repo, locale)
        return UnderlyingAssetListResponse(
            session_id=session_id,
            sequence_id=sequence_id,
            public_id=public_id,
            timestamp=timestamp,
            payload=items,
            count=len(items),
        )
    except Exception as exc:
        logger.error(f"Failed to fetch underlyings: {exc}")
        raise HTTPException(status_code=500, detail="Failed to fetch underlyings") from exc


async def _get_underlying_instruments(
    request: Request,
    ticker: str,
    _auth: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_MARKET_DATA))],
    _csrf: Annotated[None, Depends(validate_csrf_token)],
    repo: Annotated[Repository, Depends(get_repository_dependency)],
    as_of: Annotated[datetime | None, Query(description="Point-in-time query (UTC)")] = None,
    relationship_type: Annotated[
        RelationshipTypeEnum | None, Query(description="Filter by relationship type")
    ] = None,
) -> UnderlyingInstrumentListResponse:
    """Return instruments mapped to an underlying asset."""
    try:
        now = _resolve_underlying_query_time(as_of)
        underlying = await repo.get_underlying_by_ticker(ticker, now)
        if underlying is None:
            raise HTTPException(
                status_code=404,
                detail=f"Underlying not found: {ticker}",
            )
        rows = await repo.get_instruments_by_underlying(
            underlying["public_id"],
            now,
            relationship_types=[relationship_type.value] if relationship_type else None,
        )
        _tracker, session_id, sequence_id, timestamp, public_id = _get_rest_data_response_metadata(
            request
        )
        items = _build_underlying_instrument_items(rows)
        return UnderlyingInstrumentListResponse(
            session_id=session_id,
            sequence_id=sequence_id,
            public_id=public_id,
            timestamp=timestamp,
            payload=items,
            count=len(items),
        )
    except HTTPException:
        raise
    except Exception as exc:
        logger.error(f"Failed to fetch instruments for {ticker}: {exc}")
        raise HTTPException(
            status_code=500, detail="Failed to fetch underlying instruments"
        ) from exc


_RELATED_GROUP_ORDER: tuple[RelationshipTypeEnum, ...] = (
    RelationshipTypeEnum.EXACT,
    RelationshipTypeEnum.DERIVATIVE,
    RelationshipTypeEnum.PROXY,
)


_RELATED_GROUP_LABELS: dict[RelationshipTypeEnum, str] = {
    RelationshipTypeEnum.EXACT: "Same underlying",
    RelationshipTypeEnum.DERIVATIVE: "Derivatives",
    RelationshipTypeEnum.PROXY: "Proxies",
}


def _build_related_instrument_items(
    rows: list[InstrumentRelatedRow],
    tracker: SequenceTracker,
    session_id: str,
) -> list[RelatedInstrumentData]:
    """Project related-row dicts into API payload items with fresh provenance."""
    return [
        RelatedInstrumentData(
            public_id=str(uuid7()),
            session_id=session_id,
            sequence_id=tracker.next_sequence(_REST_DATA_STREAM),
            timestamp=dt.datetime.now(dt.UTC),
            instrument_public_id=row["instrument_public_id"],
            native_symbol=row["native_symbol"],
            exchange=row["exchange"],
            asset_type=row["asset_type"],
            relationship_type=row["relationship_type"],
            contract_family=row["contract_family"],
            is_selected=row["is_selected"],
        )
        for row in rows
    ]


def _group_related_items(
    items: list[RelatedInstrumentData],
    *,
    selected_exchange: str,
) -> list[RelatedInstrumentsGroup]:
    """Partition items by ``relationship_type`` and sort per group rules.

    Ordering rules per the related-row design:

    - Groups appear in fixed order EXACT -> DERIVATIVE -> PROXY; empty
      groups are omitted so an underlying with only derivatives renders
      one group, not three.
    - Within DERIVATIVE: ``contract_family`` first (perpetuals + dated
      futures grouped per product root), then ``native_symbol``.
    - Within EXACT and PROXY: selected chip first, then siblings on the
      same exchange as the selection, then alphabetic by
      ``(exchange, native_symbol)`` for deterministic tests.
    """
    by_rel: dict[str, list[RelatedInstrumentData]] = {}
    for item in items:
        by_rel.setdefault(item.relationship_type, []).append(item)
    groups: list[RelatedInstrumentsGroup] = []
    for rel in _RELATED_GROUP_ORDER:
        bucket = by_rel.get(rel.value, [])
        if not bucket:
            continue
        if rel is RelationshipTypeEnum.DERIVATIVE:
            bucket.sort(key=lambda r: (r.contract_family or "", r.native_symbol))
        else:
            bucket.sort(
                key=lambda r: (
                    not r.is_selected,
                    r.exchange != selected_exchange,
                    r.exchange,
                    r.native_symbol,
                )
            )
        groups.append(
            RelatedInstrumentsGroup(
                relationship_type=rel.value,
                label=_RELATED_GROUP_LABELS[rel],
                items=bucket,
            )
        )
    return groups


async def _get_related_instruments(
    request: Request,
    exchange: str,
    native_symbol: str,
    principal: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_MARKET_DATA))],
    _csrf: Annotated[None, Depends(validate_csrf_token)],
    repo: Annotated[Repository, Depends(get_repository_dependency)],
    as_of: Annotated[datetime | None, Query(description="Point-in-time query (UTC)")] = None,
) -> RelatedInstrumentsResponse:
    """Return the related-instruments row payload for a UI-selected symbol.

    Mapped symbols return ``underlying`` populated + grouped ``items``;
    orphan symbols (mapping gap or unknown symbol) return ``underlying =
    None`` + ``groups = []`` so the frontend can render a single placeholder
    line ("No related instruments configured") that surfaces YAML coverage
    gaps to operators instead of hiding them.
    """
    try:
        now = _resolve_underlying_query_time(as_of)
        underlying_row, related_rows = await repo.get_related_instruments_for_symbol(
            exchange, native_symbol, now
        )
        locale = await resolve_caller_default_language(repo, principal)
        tracker, session_id, sequence_id, timestamp, public_id = _get_rest_data_response_metadata(
            request
        )
        items = _build_related_instrument_items(related_rows, tracker, session_id)
        groups = _group_related_items(items, selected_exchange=exchange)
        underlying = (
            None
            if underlying_row is None
            else RelatedInstrumentsUnderlying(
                public_id=underlying_row["public_id"],
                ticker=underlying_row["ticker"],
                name=repo.resolve_underlying_name(underlying_row, locale),
                asset_class=underlying_row["asset_class"],
                sector=underlying_row["sector"],
                description=repo.resolve_underlying_description(underlying_row, locale),
            )
        )
        payload = RelatedInstrumentsPayloadData(
            selected=RelatedInstrumentsSelected(
                exchange=exchange,
                native_symbol=native_symbol,
            ),
            underlying=underlying,
            groups=groups,
        )
        return RelatedInstrumentsResponse(
            public_id=public_id,
            session_id=session_id,
            sequence_id=sequence_id,
            timestamp=timestamp,
            payload=payload,
        )
    except Exception as exc:
        logger.error(f"Failed to fetch related instruments for {exchange}/{native_symbol}: {exc}")
        raise HTTPException(status_code=500, detail="Failed to fetch related instruments") from exc


async def _get_front_month(
    request: Request,
    ticker: str,
    _auth: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_MARKET_DATA))],
    _csrf: Annotated[None, Depends(validate_csrf_token)],
    repo: Annotated[Repository, Depends(get_repository_dependency)],
    as_of: Annotated[datetime | None, Query(description="Point-in-time query (UTC)")] = None,
    exchange: Annotated[str | None, Query(description="Filter by exchange")] = None,
    contract_family: Annotated[
        str | None, Query(description="Filter by product root (e.g. ES, MES)")
    ] = None,
) -> FrontMonthResponse:
    """Return the front-month (nearest non-expired) futures contract."""
    try:
        now = _resolve_underlying_query_time(as_of)
        underlying = await repo.get_underlying_by_ticker(ticker, now)
        if underlying is None:
            raise HTTPException(status_code=404, detail=f"Underlying not found: {ticker}")
        row = await repo.get_front_month_instrument(
            underlying["public_id"],
            now,
            exchange=exchange,
            contract_family=contract_family,
        )
        if row is None:
            raise HTTPException(
                status_code=404,
                detail=f"No active futures contracts for {ticker}",
            )
        _tracker, session_id, sequence_id, timestamp, public_id = _get_rest_data_response_metadata(
            request
        )
        item = FrontMonthData(
            public_id=public_id,
            session_id=session_id,
            sequence_id=sequence_id,
            timestamp=timestamp,
            instrument_public_id=row["instrument_public_id"],
            native_symbol=row["native_symbol"],
            exchange=row["exchange"],
            expiry_at=row["expiry_at"],
            relationship_type=row["relationship_type"],
            contract_family=row["contract_family"],
        )
        return FrontMonthResponse(
            session_id=session_id,
            sequence_id=sequence_id,
            public_id=public_id,
            timestamp=timestamp,
            payload=item,
        )
    except HTTPException:
        raise
    except Exception as exc:
        logger.error(f"Failed to fetch front-month for {ticker}: {exc}")
        raise HTTPException(
            status_code=500, detail="Failed to fetch front-month instrument"
        ) from exc


async def _get_contracts(
    request: Request,
    ticker: str,
    _auth: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_MARKET_DATA))],
    _csrf: Annotated[None, Depends(validate_csrf_token)],
    repo: Annotated[Repository, Depends(get_repository_dependency)],
    as_of: Annotated[datetime | None, Query(description="Point-in-time query (UTC)")] = None,
    exchange: Annotated[str | None, Query(description="Filter by exchange")] = None,
    contract_family: Annotated[
        str | None, Query(description="Filter by product root (e.g. ES, MES)")
    ] = None,
    include_expired: Annotated[bool, Query(description="Include expired contracts")] = False,
) -> ContractListResponse:
    """Return all futures contracts for an underlying asset."""
    try:
        now = _resolve_underlying_query_time(as_of)
        underlying = await repo.get_underlying_by_ticker(ticker, now)
        if underlying is None:
            raise HTTPException(status_code=404, detail=f"Underlying not found: {ticker}")
        rows = await repo.get_contracts_for_underlying(
            underlying["public_id"],
            now,
            exchange=exchange,
            contract_family=contract_family,
            include_expired=include_expired,
        )
        tracker, session_id, sequence_id, timestamp, public_id = _get_rest_data_response_metadata(
            request
        )
        items = _build_contract_items(rows, tracker, session_id)
        return ContractListResponse(
            session_id=session_id,
            sequence_id=sequence_id,
            public_id=public_id,
            timestamp=timestamp,
            payload=items,
            count=len(items),
        )
    except HTTPException:
        raise
    except Exception as exc:
        logger.error(f"Failed to fetch contracts for {ticker}: {exc}")
        raise HTTPException(status_code=500, detail="Failed to fetch contracts") from exc


async def _get_continuous_series(
    request: Request,
    ticker: str,
    _auth: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_MARKET_DATA))],
    _csrf: Annotated[None, Depends(validate_csrf_token)],
    repo: Annotated[Repository, Depends(get_repository_dependency)],
    exchange: Annotated[str, Query(description="Exchange to source contracts from")],
    contract_family: Annotated[str, Query(description="Product root (e.g. ES, GC)")],
    timeframe: Annotated[str, Query(description="Candle timeframe (e.g. 1h, 1d)")],
    start: Annotated[datetime, Query(description="Series start time (UTC)")],
    end: Annotated[datetime, Query(description="Series end time (UTC)")],
    method: Annotated[str, Query(description="Adjustment method")] = "panama",
    rollover_days_before: Annotated[
        int,
        Query(ge=0, le=365, description="Days before expiry to roll (0-365)"),
    ] = 0,
    as_of: Annotated[datetime | None, Query(description="Point-in-time query (UTC)")] = None,
) -> ContinuousCandleListResponse | ContinuousSeriesPartialResponse:
    """Build and return a continuous contract candle series."""
    try:
        if method not in ("unadjusted", "ratio", "panama"):
            raise HTTPException(status_code=400, detail=f"Invalid method: {method}")
        max_days = 3650
        if (end - start).days > max_days:
            raise HTTPException(
                status_code=400,
                detail=f"Date range too large: max {max_days} days",
            )
        now = _normalize_optional_utc(as_of)
        underlying = await repo.get_underlying_by_ticker(ticker, now)
        if underlying is None:
            raise HTTPException(status_code=404, detail=f"Underlying not found: {ticker}")
        result = await ContinuousContractBuilder(repository=repo).build(
            underlying_public_id=underlying["public_id"],
            exchange=exchange,
            contract_family=contract_family,
            timeframe=timeframe,
            start=_normalize_utc(start),
            end=_normalize_utc(end),
            method=method,
            rollover_days_before=rollover_days_before,
            as_of=now,
        )
        tracker, session_id, _sequence_id, _timestamp, _public_id = (
            _get_rest_data_response_metadata(request)
        )
        items = _build_continuous_candle_items(result.candles, tracker, session_id)
        _tracker, sequence_id, timestamp, public_id = None, None, None, None
        if result.failed_roll is not None:
            _tracker, session_id, sequence_id, timestamp, public_id = (
                _get_rest_data_response_metadata(request)
            )
            return ContinuousSeriesPartialResponse(
                session_id=session_id,
                sequence_id=sequence_id,
                public_id=public_id,
                timestamp=timestamp,
                payload=items,
                count=len(items),
                failed_roll=RollPointDetail(
                    from_contract=result.failed_roll.from_contract,
                    to_contract=result.failed_roll.to_contract,
                    roll_at=result.failed_roll.roll_at.isoformat(),
                ),
                message=(
                    f"Series truncated at roll {result.failed_roll.from_contract} "
                    f"-> {result.failed_roll.to_contract}: gap too large"
                ),
            )
        _tracker, session_id, sequence_id, timestamp, public_id = _get_rest_data_response_metadata(
            request
        )
        return ContinuousCandleListResponse(
            session_id=session_id,
            sequence_id=sequence_id,
            public_id=public_id,
            timestamp=timestamp,
            payload=items,
            count=len(items),
        )
    except HTTPException:
        raise
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        logger.error(f"Failed to build continuous series for {ticker}: {exc}")
        raise HTTPException(status_code=500, detail="Failed to build continuous series") from exc


def _create_underlying_router() -> APIRouter:
    """Create router for underlying asset discovery endpoints."""
    router = APIRouter()
    router.add_api_route(
        "/underlyings",
        _get_underlyings,
        methods=["GET"],
        responses={500: {"description": _INTERNAL_SERVER_ERROR_DESCRIPTION}},
    )
    router.add_api_route(
        "/underlyings/{ticker}/instruments",
        _get_underlying_instruments,
        methods=["GET"],
        responses={
            404: {"description": _UNDERLYING_NOT_FOUND_DESCRIPTION},
            500: {"description": _INTERNAL_SERVER_ERROR_DESCRIPTION},
        },
    )
    router.add_api_route(
        "/underlyings/{ticker}/front-month",
        _get_front_month,
        methods=["GET"],
        responses={
            404: {"description": "No active futures contracts or underlying not found"},
            500: {"description": _INTERNAL_SERVER_ERROR_DESCRIPTION},
        },
    )
    router.add_api_route(
        "/underlyings/{ticker}/contracts",
        _get_contracts,
        methods=["GET"],
        responses={
            404: {"description": _UNDERLYING_NOT_FOUND_DESCRIPTION},
            500: {"description": _INTERNAL_SERVER_ERROR_DESCRIPTION},
        },
    )
    router.add_api_route(
        "/underlyings/{ticker}/continuous",
        _get_continuous_series,
        methods=["GET"],
        responses={
            400: {"description": "Invalid parameters"},
            404: {"description": _UNDERLYING_NOT_FOUND_DESCRIPTION},
            500: {"description": _INTERNAL_SERVER_ERROR_DESCRIPTION},
        },
    )
    router.add_api_route(
        "/instruments/{exchange}/{native_symbol}/related",
        _get_related_instruments,
        methods=["GET"],
        responses={500: {"description": _INTERNAL_SERVER_ERROR_DESCRIPTION}},
    )
    return router


def _create_capabilities_router() -> APIRouter:
    """Create router for instrument capabilities and venue fee schedule endpoints.

    Returns:
        APIRouter with capability matrix and fee schedule query endpoints.
    """
    router = APIRouter()

    @router.get(
        "/instrument-capabilities",
        response_model=None,
        responses={
            200: {"model": InstrumentCapabilityListResponse},
            500: {"description": _INTERNAL_SERVER_ERROR_DESCRIPTION},
        },
    )
    async def get_instrument_capabilities(
        request: Request,
        _auth: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_MARKET_DATA))],
        _csrf: Annotated[None, Depends(validate_csrf_token)],
        repo: Annotated[Repository, Depends(get_repository_dependency)],
        exchange: Annotated[str | None, Query(description="Filter by exchange name")] = None,
        instrument_public_id: Annotated[
            str | None, Query(description="Filter by instrument public ID")
        ] = None,
        as_of: Annotated[datetime | None, Query(description="Point-in-time query (UTC)")] = None,
    ) -> InstrumentCapabilityListResponse:
        """Fetch instrument order capability matrix.

        Args:
            request: FastAPI request (provides REST tracker for provenance).
            _auth: Authenticated user with READ_MARKET_DATA permission.
            _csrf: CSRF token validation.
            repo: Database repository.
            exchange: Optional exchange name filter.
            instrument_public_id: Optional instrument UUID filter.
            as_of: Optional point-in-time query timestamp.

        Returns:
            InstrumentCapabilityListResponse wrapping capability rows.
        """
        processing_date = as_of or datetime.now(UTC)
        try:
            rows = await repo.get_instrument_capabilities(
                as_of=processing_date,
                exchange=exchange,
                instrument_public_id=instrument_public_id,
            )
            items = [InstrumentCapabilityData(**cast(dict[str, Any], r)) for r in rows]
            tracker: SequenceTracker = request.app.state.rest_tracker
            sid = tracker.session_id
            seq = tracker.next_sequence(_REST_DATA_STREAM)
            ts = dt.datetime.now(dt.UTC)
            pid = str(uuid7())
            return InstrumentCapabilityListResponse(
                session_id=sid,
                sequence_id=seq,
                public_id=pid,
                timestamp=ts,
                payload=items,
                count=len(items),
            )
        except HTTPException:
            raise
        except Exception as exc:
            logger.error(f"Failed to fetch instrument capabilities: {exc}")
            raise HTTPException(
                status_code=500, detail="Failed to fetch instrument capabilities"
            ) from exc

    @router.get(
        "/venue-fee-schedules",
        response_model=None,
        responses={
            200: {"model": VenueFeeScheduleListResponse},
            500: {"description": _INTERNAL_SERVER_ERROR_DESCRIPTION},
        },
    )
    async def get_venue_fee_schedules(
        request: Request,
        _auth: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_MARKET_DATA))],
        _csrf: Annotated[None, Depends(validate_csrf_token)],
        repo: Annotated[Repository, Depends(get_repository_dependency)],
        exchange: Annotated[str | None, Query(description="Filter by exchange name")] = None,
        as_of: Annotated[datetime | None, Query(description="Point-in-time query (UTC)")] = None,
    ) -> VenueFeeScheduleListResponse:
        """Fetch venue fee schedules.

        Args:
            request: FastAPI request (provides REST tracker for provenance).
            _auth: Authenticated user with READ_MARKET_DATA permission.
            _csrf: CSRF token validation.
            repo: Database repository.
            exchange: Optional exchange name filter.
            as_of: Optional point-in-time query timestamp.

        Returns:
            VenueFeeScheduleListResponse wrapping fee schedule rows.
        """
        processing_date = as_of or datetime.now(UTC)
        try:
            rows = await repo.get_venue_fee_schedules(
                as_of=processing_date,
                exchange=exchange,
            )
            items = [VenueFeeScheduleData(**cast(dict[str, Any], r)) for r in rows]
            tracker: SequenceTracker = request.app.state.rest_tracker
            sid = tracker.session_id
            seq = tracker.next_sequence(_REST_DATA_STREAM)
            ts = dt.datetime.now(dt.UTC)
            pid = str(uuid7())
            return VenueFeeScheduleListResponse(
                session_id=sid,
                sequence_id=seq,
                public_id=pid,
                timestamp=ts,
                payload=items,
                count=len(items),
            )
        except HTTPException:
            raise
        except Exception as exc:
            logger.error(f"Failed to fetch venue fee schedules: {exc}")
            raise HTTPException(
                status_code=500, detail="Failed to fetch venue fee schedules"
            ) from exc

    return router


def create_api_router(
    manager: WebSocketConnectionManager,
) -> APIRouter:
    """Create the main API router with all REST endpoints.

    Composes data-query and monitoring sub-routers into a single router.

    Args:
        manager: WebSocket connection manager for accessing ZMQ bridge.

    Returns:
        APIRouter with health, candles, orders, signals, executions,
        positions, WebSocket stats, and ZMQ health endpoints.
    """
    router = APIRouter()
    router.include_router(_create_candles_signals_router())
    router.include_router(_create_exchange_router())
    router.include_router(_create_underlying_router())
    router.include_router(_create_orders_executions_router())
    router.include_router(_create_capabilities_router())
    router.include_router(_create_liveness_router())
    router.include_router(_create_monitoring_endpoints_router(manager))
    router.include_router(live_halt_router)
    router.include_router(live_loss_router)
    return router


__all__ = ["create_app"]
app = create_app()
