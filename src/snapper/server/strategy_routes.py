"""REST API routes for strategy read-only status.

Provides a lightweight endpoint for viewing configured strategies
without requiring full process management permissions. This allows
callers with READ_STRATEGIES permission to see strategy status.

Endpoints:
    - ``GET /strategies`` - List configured strategy processes.

The endpoint requires only READ_STRATEGIES permission.
"""

import datetime as dt
from dataclasses import replace
from typing import Annotated
from uuid import uuid7

from fastapi import APIRouter
from fastapi import Depends
from fastapi import Request

from snapper.api.schemas.process import StrategyListResponse
from snapper.api.schemas.process import StrategyProcess
from snapper.application.process_manager.launcher import ProcessLauncherService
from snapper.auth.dependencies import require_permission
from snapper.auth.domain.permissions import Permission
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.core.types import ProcessRoleEnum
from snapper.data.repository import Repository
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.server.process_routes import _coordinator_label
from snapper.server.process_routes import _resolve_ownership
from snapper.server.process_routes import _visible_process_configs
from snapper.server.process_routes import get_remote_summary_cache
from snapper.server.process_routes import get_repository_for_processes
from snapper.strategies.factory import StrategyFactory

router = APIRouter(prefix="/strategies", tags=["strategies"])

_REST_STREAM = "rest.strategies"


def _resolve_strategy_class(tags: tuple[str, ...]) -> str | None:
    """Recover the exact StrategyFactory key from a strategy process's tags.

    Strategy processes are registered with tags
    ``("strategy", strategy_class.lower())`` (see ``create_strategy_process``),
    so the original registry key — the value the backtest create form needs to
    pre-select its strategy dropdown — is recovered by a case-insensitive match
    of the tags against the registry keys.

    Args:
        tags: The process config tags.

    Returns:
        The exact registered strategy_class key, or None when no tag matches.
    """
    by_lower = {key.casefold(): key for key in StrategyFactory.STRATEGY_CLASSES}
    for tag in tags:
        match = by_lower.get(tag.casefold())
        if match is not None:
            return match

    return None


@router.get("")
async def list_strategies(
    request: Request,
    repo: Annotated[Repository, Depends(get_repository_for_processes)],
    user: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_STRATEGIES))],
) -> StrategyListResponse:
    """List configured strategy processes with lightweight status.

    Returns effective strategy processes with read-only identity, lifecycle,
    strategy-class, and coordinator status fields. Running state
    unions the local launcher with the cross-coordinator summary cache
    (the ``_resolve_ownership`` contract shared with the processes
    routes), so a strategy owned by the dedicated strategies container
    reports ``running=True`` + ``managed_remotely=True`` with its
    coordinator slug instead of a stale local ``Stopped``.

    Desk-scoped callers see only effective strategy rows whose concrete persisted
    operator identity belongs to their authenticated desk set or whose label
    resolves uniquely in one active catalogue snapshot and then belongs to
    that set. An effective ``IMPERSONATE_OPERATOR`` principal sees every
    effective strategy row, including malformed owners, as a repair path.

    Args:
        request: FastAPI request containing app state.
        repo: Repository used for one active-operator snapshot.
        user: Authenticated user with READ_STRATEGIES permission.

    Returns:
        Strategy list with running status.
    """
    tracker: SequenceTracker = request.app.state.rest_tracker
    sid = tracker.session_id
    ts = dt.datetime.now(dt.UTC)
    factory: ProcessLauncherService = request.app.state.process_factory
    cache = get_remote_summary_cache(request)
    configs = await factory.get_process_configs()
    visible_configs = await _visible_process_configs(
        configs,
        user,
        repo,
        include_shared=False,
    )
    strategies: list[StrategyProcess] = []
    for config in visible_configs:
        ownership_config = replace(config, role=ProcessRoleEnum.STRATEGY)
        running, coordinator, managed_remotely = _resolve_ownership(
            factory,
            cache,
            ownership_config,
            local_running=config.name in factory.started_processes,
        )
        strategies.append(
            StrategyProcess(
                name=config.name,
                running=running,
                enabled=config.enabled,
                mode=config.mode,
                strategy_class=_resolve_strategy_class(config.tags),
                coordinator=coordinator,
                coordinator_label=_coordinator_label(
                    factory, cache, coordinator, managed_remotely=managed_remotely
                ),
                managed_remotely=managed_remotely,
                session_id=sid,
                sequence_id=tracker.next_sequence(_REST_STREAM),
                public_id=str(uuid7()),
                timestamp=ts,
            )
        )
    return StrategyListResponse(
        payload=strategies,
        count=len(strategies),
        session_id=sid,
        sequence_id=tracker.next_sequence(_REST_STREAM),
        public_id=str(uuid7()),
        timestamp=ts,
    )
