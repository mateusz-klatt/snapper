"""REST API routes for strategy read-only status and visibility.

Provides a lightweight endpoint for viewing configured strategies
without requiring full process management permissions, plus read/update
routes for the ``strategies_show_builtin`` visibility setting (#1314).

Endpoints:
    - ``GET /strategies`` - List configured strategy processes.
    - ``GET /strategies/visibility`` - Read built-in strategy visibility state.
    - ``POST /strategies/visibility`` - Toggle built-in strategy visibility.

Read endpoints require READ_STRATEGIES permission; updating visibility
requires CONFIGURE_STRATEGIES and a valid CSRF token.
"""

import datetime as dt
from typing import Annotated
from uuid import uuid7

from fastapi import APIRouter
from fastapi import Depends
from fastapi import Query
from fastapi import Request

from snapper.api.schemas.process import StrategyListResponse
from snapper.api.schemas.process import StrategyProcess
from snapper.api.schemas.process import StrategyVisibilityRead
from snapper.api.schemas.process import StrategyVisibilityResponse
from snapper.api.schemas.process import UpdateStrategyVisibilityCommand
from snapper.application.process_manager.launcher import ProcessLauncherService
from snapper.application.process_manager.models import ProcessConfigModel
from snapper.application.process_manager.registry import get_registered_processes
from snapper.application.process_manager.strategy_visibility import STRATEGIES_SHOW_BUILTIN_CATEGORY
from snapper.application.process_manager.strategy_visibility import (
    STRATEGIES_SHOW_BUILTIN_DESCRIPTION,
)
from snapper.application.process_manager.strategy_visibility import STRATEGIES_SHOW_BUILTIN_KEY
from snapper.application.process_manager.strategy_visibility import find_hidden_strategy_names
from snapper.application.process_manager.strategy_visibility import find_hidden_template_names
from snapper.application.process_manager.strategy_visibility import is_hidden_candidate
from snapper.application.process_manager.strategy_visibility import read_strategies_show_builtin
from snapper.application.process_manager.strategy_visibility import resolve_strategy_class_key
from snapper.application.services.settings import get_settings_service
from snapper.auth.dependencies import require_permission
from snapper.auth.dependencies import validate_csrf_token
from snapper.auth.domain.permissions import Permission
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.config.settings import get_settings
from snapper.core.types import ProcessRoleEnum
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.server.json_body import json_body
from snapper.server.json_body import openapi_schema
from snapper.server.process_routes import _coordinator_label
from snapper.server.process_routes import _resolve_ownership
from snapper.server.process_routes import get_remote_summary_cache
from snapper.server.process_routes import get_repository_for_processes
from snapper.server.remote_summary_cache import RemoteSummaryCache
from snapper.strategies.factory import StrategyFactory

router = APIRouter(prefix="/strategies", tags=["strategies"])

_REST_STREAM = "rest.strategies"


def _resolve_strategy_class(tags: tuple[str, ...]) -> str | None:
    """Recover the exact StrategyFactory key from a strategy process's tags.

    Args:
        tags: The process config tags.

    Returns:
        The exact registered strategy_class key, or None when no tag matches.
    """
    return resolve_strategy_class_key(tags, StrategyFactory.STRATEGY_CLASSES)


def _strategy_ownership_rows(
    factory: ProcessLauncherService,
    cache: RemoteSummaryCache | None,
    configs: list[ProcessConfigModel],
) -> list[tuple[ProcessConfigModel, bool, str | None, bool]]:
    """Collect strategy-role configs paired with their effective ownership."""
    rows: list[tuple[ProcessConfigModel, bool, str | None, bool]] = []
    for config in configs:
        if config.role is not ProcessRoleEnum.STRATEGY:
            continue
        running, coordinator, managed_remotely = _resolve_ownership(
            factory,
            cache,
            config,
            local_running=config.name in factory.started_processes,
        )
        rows.append((config, running, coordinator, managed_remotely))
    return rows


async def _hidden_names_for_rows(
    rows: list[tuple[ProcessConfigModel, bool, str | None, bool]],
    *,
    show_builtin: bool,
) -> set[str]:
    """Compute hidden strategy names, opening a repository only when needed."""
    registry = get_registered_processes()
    strategy_classes = StrategyFactory.STRATEGY_CLASSES
    items = [(config, running) for config, running, _coordinator, _remote in rows]
    needs_repo = any(
        is_hidden_candidate(
            config,
            running=running,
            show_builtin=show_builtin,
            registry=registry,
            strategy_classes=strategy_classes,
        )
        for config, running in items
    )
    repository = get_repository_for_processes() if needs_repo else None
    return await find_hidden_strategy_names(
        items,
        show_builtin=show_builtin,
        registry=registry,
        strategy_classes=strategy_classes,
        repository=repository,
    )


async def _build_visibility_response(
    request: Request,
    *,
    show_builtin: bool,
) -> StrategyVisibilityResponse:
    """Build a ``StrategyVisibilityResponse`` reflecting the current DB state."""
    tracker: SequenceTracker = request.app.state.rest_tracker
    sid = tracker.session_id
    ts = dt.datetime.now(dt.UTC)
    factory: ProcessLauncherService = request.app.state.process_factory
    cache = get_remote_summary_cache(request)
    configs = await factory.get_process_configs()
    rows = _strategy_ownership_rows(factory, cache, configs)
    hidden_strategies = sorted(await _hidden_names_for_rows(rows, show_builtin=show_builtin))
    hidden_templates = find_hidden_template_names(
        get_registered_processes(), show_builtin=show_builtin
    )
    return StrategyVisibilityResponse(
        session_id=sid,
        sequence_id=tracker.next_sequence(_REST_STREAM),
        public_id=str(uuid7()),
        timestamp=ts,
        payload=StrategyVisibilityRead(
            session_id=sid,
            sequence_id=tracker.next_sequence(_REST_STREAM),
            public_id=str(uuid7()),
            timestamp=ts,
            show_builtin=show_builtin,
            hidden_strategy_names=hidden_strategies,
            hidden_template_names=hidden_templates,
        ),
    )


@router.get("")
async def list_strategies(
    request: Request,
    _user: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_STRATEGIES))],
    include_hidden: Annotated[bool, Query()] = False,
) -> StrategyListResponse:
    """List configured strategy processes with lightweight status.

    Returns only strategy-role processes with minimal fields
    (name, running, enabled, mode) for read-only views. Running state
    unions the local launcher with the cross-coordinator summary cache
    (the ``_resolve_ownership`` contract shared with the processes
    routes), so a strategy owned by the dedicated strategies container
    reports ``running=True`` + ``managed_remotely=True`` with its
    coordinator slug instead of a stale local ``Stopped``.

    When ``strategies_show_builtin`` is false and ``include_hidden`` is
    false, idle built-in strategies without open live exposure are omitted.

    Args:
        request: FastAPI request containing app state.
        _user: Authenticated user with READ_STRATEGIES permission.
        include_hidden: Return hidden built-in strategies when true.

    Returns:
        Strategy list with running status.
    """
    tracker: SequenceTracker = request.app.state.rest_tracker
    sid = tracker.session_id
    ts = dt.datetime.now(dt.UTC)
    factory: ProcessLauncherService = request.app.state.process_factory
    cache = get_remote_summary_cache(request)
    configs = await factory.get_process_configs()
    rows = _strategy_ownership_rows(factory, cache, configs)
    show_builtin = read_strategies_show_builtin(
        getattr(request.app.state, "settings_service", None)
    )
    hidden_names = (
        set()
        if include_hidden or show_builtin
        else await _hidden_names_for_rows(rows, show_builtin=show_builtin)
    )
    strategies: list[StrategyProcess] = []
    for config, running, coordinator, managed_remotely in rows:
        if config.name in hidden_names:
            continue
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


@router.get("/visibility")
async def get_strategy_visibility(
    request: Request,
    _user: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_STRATEGIES))],
) -> StrategyVisibilityResponse:
    """Return built-in strategy visibility state and hidden process names.

    Args:
        request: FastAPI request containing app state.
        _user: Authenticated user with READ_STRATEGIES permission.

    Returns:
        Visibility flag alongside exact currently hidden strategy/template names.
    """
    show_builtin = read_strategies_show_builtin(
        getattr(request.app.state, "settings_service", None)
    )
    return await _build_visibility_response(request, show_builtin=show_builtin)


@router.post(
    "/visibility",
    openapi_extra=openapi_schema(UpdateStrategyVisibilityCommand),
)
async def set_strategy_visibility(
    request: Request,
    user: Annotated[AuthPrincipal, Depends(require_permission(Permission.CONFIGURE_STRATEGIES))],
    _csrf: Annotated[None, Depends(validate_csrf_token)],
    body: Annotated[
        UpdateStrategyVisibilityCommand,
        Depends(json_body(UpdateStrategyVisibilityCommand)),
    ],
) -> StrategyVisibilityResponse:
    """Persist ``strategies_show_builtin`` and immediately acknowledge the saved flag.

    Does not run process or open-exposure reads after committing so a slow
    exposure check can never turn a committed write into a client timeout.
    Callers refresh exact hidden names via ``GET /api/strategies/visibility``.

    Args:
        request: FastAPI request containing app state.
        user: Authenticated user with CONFIGURE_STRATEGIES permission.
        _csrf: CSRF validation dependency.
        body: Desired built-in visibility setting.

    Returns:
        Saved visibility flag with empty hidden-name lists.
    """
    show_builtin = body.payload.show_builtin
    settings = get_settings()
    settings_service = await get_settings_service(settings.db_url, settings.zmq_broker_xsub)
    await settings_service.update_setting(
        key=STRATEGIES_SHOW_BUILTIN_KEY,
        value="true" if show_builtin else "false",
        category=STRATEGIES_SHOW_BUILTIN_CATEGORY,
        description=STRATEGIES_SHOW_BUILTIN_DESCRIPTION,
        updated_by=user.username,
    )
    tracker: SequenceTracker = request.app.state.rest_tracker
    sid = tracker.session_id
    ts = dt.datetime.now(dt.UTC)
    return StrategyVisibilityResponse(
        session_id=sid,
        sequence_id=tracker.next_sequence(_REST_STREAM),
        public_id=str(uuid7()),
        timestamp=ts,
        payload=StrategyVisibilityRead(
            session_id=sid,
            sequence_id=tracker.next_sequence(_REST_STREAM),
            public_id=str(uuid7()),
            timestamp=ts,
            show_builtin=show_builtin,
            hidden_strategy_names=[],
            hidden_template_names=[],
        ),
    )
