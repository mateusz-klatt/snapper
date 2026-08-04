"""REST API routes for process lifecycle management.

This module provides FastAPI routes for managing background processes
in the Snapper trading platform. Processes include market data feeds,
trading strategies, executors, and other long-running services.

Endpoints:
    - ``GET /processes/available`` - List registered process templates.
    - ``GET /processes/configured`` - List configured process instances.
    - ``GET /processes/summary`` - Lightweight process category counts.
    - ``POST /processes`` - Create new process configuration.
    - ``GET /processes/schema/{name}`` - Get process parameter schema.
    - ``POST /processes/{name}/start`` - Start a configured process.
    - ``POST /processes/{name}/stop`` - Stop a running process.
    - ``GET /processes/runs`` - List historical process runs.

Process Types:
    - **Long-running**: Continuous services (feeds, executors)
    - **One-shot**: Tasks that complete (backfill, sync)

Read endpoints require READ_PROCESSES or READ_SYSTEM_STATUS. Lifecycle
mutations select START_STRATEGIES, STOP_STRATEGIES, CONFIGURE_STRATEGIES,
or MANAGE_PROCESSES from the classified process target and requested action.

Example:
    Start a process::

        POST /api/processes/my-strategy/start
        {"mode": "process"}
"""

import json
from collections.abc import Container
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from typing import Annotated
from typing import Any
from typing import Literal
from typing import Never
from typing import cast
from uuid import uuid7

from fastapi import APIRouter
from fastapi import Depends
from fastapi import HTTPException
from fastapi import Request
from sqlalchemy import select

from snapper.api.schemas.process import AvailableProcess
from snapper.api.schemas.process import AvailableProcessesResponse
from snapper.api.schemas.process import ConfiguredProcess
from snapper.api.schemas.process import ConfiguredProcessesResponse
from snapper.api.schemas.process import ProcessCategoryCount
from snapper.api.schemas.process import ProcessConfigScopeData
from snapper.api.schemas.process import ProcessConfigScopeRequest
from snapper.api.schemas.process import ProcessConfigScopeResponse
from snapper.api.schemas.process import ProcessCreateData
from snapper.api.schemas.process import ProcessCreatedInfo
from snapper.api.schemas.process import ProcessCreateRequest
from snapper.api.schemas.process import ProcessCreateResponse
from snapper.api.schemas.process import ProcessDesiredStateAction
from snapper.api.schemas.process import ProcessDesiredStateData
from snapper.api.schemas.process import ProcessDesiredStateRequest
from snapper.api.schemas.process import ProcessDesiredStateResponse
from snapper.api.schemas.process import ProcessRun
from snapper.api.schemas.process import ProcessRunsResponse
from snapper.api.schemas.process import ProcessSchemaData
from snapper.api.schemas.process import ProcessSchemaResponse
from snapper.api.schemas.process import ProcessStartData
from snapper.api.schemas.process import ProcessStartRequest
from snapper.api.schemas.process import ProcessStartResponse
from snapper.api.schemas.process import ProcessStopData
from snapper.api.schemas.process import ProcessStopResponse
from snapper.api.schemas.process import ProcessSummaryData
from snapper.api.schemas.process import ProcessSummaryResponse
from snapper.application.process_manager.config_resolver import resolve_mode
from snapper.application.process_manager.executor_naming import is_executor_instance
from snapper.application.process_manager.executor_naming import is_executor_template
from snapper.application.process_manager.executor_naming import parent_template_for_instance
from snapper.application.process_manager.launcher import ProcessLauncherService
from snapper.application.process_manager.models import ProcessConfigModel
from snapper.application.process_manager.models import ProcessRunScope
from snapper.application.process_manager.models import RegisterableProcess
from snapper.application.process_manager.process_conflicts import ProcessConfigVersionConflictError
from snapper.application.process_manager.process_conflicts import ProcessRunVersionConflictError
from snapper.application.process_manager.registry import get_registered_processes
from snapper.application.process_manager.strategy_scope import StrategyGrantScopeError
from snapper.application.process_manager.strategy_scope import StrategyIdentityScopeError
from snapper.application.process_manager.strategy_scope import StrategyOperatorScopeError
from snapper.application.process_manager.strategy_scope import StrategyOutputCoverageError
from snapper.application.process_manager.strategy_scope import StrategyProcessClassification
from snapper.application.process_manager.strategy_scope import StrategyScopeError
from snapper.application.process_manager.strategy_scope import classify_strategy_process
from snapper.application.process_manager.strategy_scope import (
    enforce_classified_strategy_scope_complete,
)
from snapper.application.process_manager.strategy_scope import enforce_strategy_outputs_covered
from snapper.application.process_manager.strategy_scope import enforce_wallet_grant_exists
from snapper.application.process_manager.strategy_scope import find_uncovered_outputs
from snapper.application.process_manager.strategy_scope import parse_persisted_process_role
from snapper.application.process_manager.strategy_scope import (
    reference_identity_params_for_registry_name,
)
from snapper.application.process_manager.strategy_scope import resolve_process_role_evidence
from snapper.application.process_manager.strategy_scope import resolve_role_for_class_path
from snapper.application.process_manager.strategy_scope import resolve_strategy_operator_public_id
from snapper.auth.dependencies import enforce_permission
from snapper.auth.dependencies import enforce_permissions
from snapper.auth.dependencies import require_any_permission
from snapper.auth.dependencies import require_permission
from snapper.auth.dependencies import validate_csrf_token
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.permissions import has_effective_permission
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.config.settings import AppSettings
from snapper.config.settings import get_settings
from snapper.core.json_types import JsonObject
from snapper.core.types import ProcessLifecycleEnum
from snapper.core.types import ProcessRoleEnum
from snapper.core.wallet_resolution import WalletAmbiguousError
from snapper.core.wallet_resolution import WalletUnresolvedError
from snapper.data.models import Setting
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import get_repository
from snapper.data.repository import where_active_now
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import ProcessSummaryItem
from snapper.server.command_ack_registry import ProcessCommandAckRegistry
from snapper.server.json_body import json_body
from snapper.server.json_body import openapi_schema
from snapper.server.remote_summary_cache import RemoteSummaryCache

_REST_STREAM = "rest.control"
_PROCESS_INVALID_REQUEST_DESCRIPTION = "Invalid process request"
_PROCESS_SCOPE_DENIED_DESCRIPTION = "Process scope denied"
_PROCESS_BAD_REQUEST_RESPONSE: dict[int | str, dict[str, Any]] = {
    400: {"description": _PROCESS_INVALID_REQUEST_DESCRIPTION}
}
_PROCESS_FORBIDDEN_RESPONSE: dict[int | str, dict[str, Any]] = {
    403: {"description": _PROCESS_SCOPE_DENIED_DESCRIPTION}
}
_PROCESS_START_RESPONSES: dict[int | str, dict[str, Any]] = {
    400: {"description": _PROCESS_INVALID_REQUEST_DESCRIPTION},
    403: {"description": _PROCESS_SCOPE_DENIED_DESCRIPTION},
    409: {"description": "Process configuration changed"},
    422: {"description": "Bare executor template — start a per-wallet instance instead"},
}
_PROCESS_DESIRED_STATE_RESPONSES: dict[int | str, dict[str, Any]] = {
    400: {"description": _PROCESS_INVALID_REQUEST_DESCRIPTION},
    403: {"description": _PROCESS_SCOPE_DENIED_DESCRIPTION},
    404: {"description": "Process desired-state target not found"},
    409: {"description": "Process state conflict"},
    422: {"description": "Invalid desired-state action request"},
}
_resolve_role_for_class_path = resolve_role_for_class_path
_enforce_wallet_grant_exists = enforce_wallet_grant_exists
_enforce_strategy_outputs_covered = enforce_strategy_outputs_covered
_find_uncovered_outputs = find_uncovered_outputs


def _mint_provenance(request: Request) -> tuple[str, int, str, datetime]:
    """Extract one sid/seq/pid/ts quad from the REST tracker.

    Called once per handler. All nested minted DTOs in the response
    tree share the same provenance quad.

    Args:
        request: FastAPI request with app.state.rest_tracker.

    Returns:
        Tuple of (session_id, sequence_id, public_id, timestamp).
    """
    tracker: SequenceTracker = request.app.state.rest_tracker
    return tracker.session_id, tracker.next_sequence(_REST_STREAM), str(uuid7()), datetime.now(UTC)


__all__ = [
    "router",
    "get_process_factory",
    "get_process_schema",
    "get_process_summary",
    "create_process_configuration",
]
router = APIRouter(prefix="/processes", tags=["processes"])


def _setting_version_or_conflict(config: ProcessConfigModel) -> int:
    """Return the internal Setting version required for a safe mutation."""
    if config.setting_version_id is None:
        raise HTTPException(
            status_code=409,
            detail=f"Process '{config.name}' configuration changed; refresh and retry",
        )
    return config.setting_version_id


def _raise_config_version_http_conflict(
    conflict: ProcessConfigVersionConflictError,
) -> Never:
    """Translate an internal Setting CAS miss to the public conflict response."""
    raise HTTPException(status_code=409, detail=str(conflict)) from conflict


def get_process_factory(request: Request) -> ProcessLauncherService:
    """FastAPI dependency to get the process launcher service.

    Args:
        request: FastAPI request containing app state.

    Returns:
        ProcessLauncherService instance from app state.
    """
    factory: ProcessLauncherService = request.app.state.process_factory
    return factory


def get_remote_summary_cache(request: Request) -> RemoteSummaryCache | None:
    """FastAPI dependency to get the cross-coordinator summary cache.

    Returns ``None`` when the cache failed to start (or was never wired,
    as in some tests), in which case callers fall back to the local-only
    running view.

    Args:
        request: FastAPI request containing app state.

    Returns:
        The :class:`RemoteSummaryCache` if attached, else ``None``.
    """
    cache: RemoteSummaryCache | None = getattr(request.app.state, "remote_summary_cache", None)
    return cache


def get_command_ack_registry(request: Request) -> ProcessCommandAckRegistry | None:
    """FastAPI dependency to get the process-command ack registry.

    Returns ``None`` when the registry failed to start (or was never wired, as
    in some tests), in which case the desired-state PATCH skips the nudge and
    falls back to reconcile-pending.

    Args:
        request: FastAPI request containing app state.

    Returns:
        The :class:`ProcessCommandAckRegistry` if attached, else ``None``.
    """
    registry: ProcessCommandAckRegistry | None = getattr(
        request.app.state, "command_ack_registry", None
    )
    return registry


async def _nudge_owner_and_describe(
    registry: ProcessCommandAckRegistry | None,
    factory: ProcessLauncherService,
    *,
    coordinator: str | None,
    managed_remotely: bool,
    name: str,
    action: str,
    issued_by: str,
) -> str:
    """Nudge the owning coordinator (if remote) and describe the outcome.

    A locally-owned process has nothing to nudge. For a remote one, this
    publishes a signed nudge and blocks briefly on the owning coordinator's
    signed ack: on ack the message reflects the coordinator's outcome; on
    timeout / no registry / no publisher it falls back to reconcile-pending
    (the periodic reconcile converges regardless).

    Args:
        registry: The ack registry, or ``None`` when unwired.
        factory: The process launcher (supplies the wired publisher).
        coordinator: The owning coordinator's slug, or ``None``.
        managed_remotely: Whether another container owns the process.
        name: The process name.
        action: The desired-state action.
        issued_by: The authenticated caller (audit).

    Returns:
        A human-readable outcome message for the PATCH response.
    """
    if not managed_remotely or coordinator is None:
        return "Desired state persisted"
    if registry is None:
        return f"Desired state persisted; {coordinator} will reconcile"
    ack = await registry.nudge(
        factory.message_publisher,
        coordinator=coordinator,
        process_name=name,
        action=action,
        issued_by=issued_by,
    )
    if ack is None:
        return f"Desired state persisted; {coordinator} will reconcile"
    detail = f": {ack.detail}" if ack.detail else ""
    return f"Desired state persisted; {coordinator} {ack.status} the {action}{detail}"


def _resolve_ownership(
    factory: ProcessLauncherService,
    cache: RemoteSummaryCache | None,
    config: ProcessConfigModel,
    *,
    local_running: bool,
) -> tuple[bool, str | None, bool]:
    """Union local and remote running-state for one process config.

    Processes the local autostart profile does not select (market-data
    publishers, when running in the ``API`` profile) are owned by a
    dedicated feed container; their running-state lives in the
    cross-coordinator summary cache, not this node's
    ``started_processes``.

    Args:
        factory: The local process launcher service.
        cache: Cross-coordinator summary cache, or ``None`` when the
            consumer failed to start (degrade to the local-only view).
        config: The process configuration under consideration.
        local_running: Whether this node's launcher tracks the process.

    A process that is actually running locally is always treated as
    locally owned, even when this node's autostart profile would not
    select it: that is the duplicate-publisher footgun state, and the UI
    MUST keep Start/Stop enabled so an operator can kill the rogue copy
    rather than see it frozen behind a "managed remotely" badge.

    Returns:
        Tuple ``(running, coordinator, managed_remotely)``:
        ``managed_remotely`` is True when this node neither runs nor owns
        the process; ``coordinator`` is the owning node slug (``None``
        when a remote owner has not yet been observed); ``running`` unions
        the local view with any fresh remote snapshot.
    """
    if local_running or factory.autostart_includes(config):
        return local_running, factory.coordinator_topic_slug(), False
    if cache is None:
        return False, None, True
    remote_running, remote_coordinator = cache.lookup(config.name)
    return remote_running, remote_coordinator, True


def _broker_running(local_running: bool, cache: RemoteSummaryCache | None) -> bool:
    """Return the dedicated broker's effective running state.

    The ``snapper-broker`` container is a pure XSUB/XPUB proxy: it runs
    no launcher and publishes no ``processes.events.summary`` frame, so
    no coordinator ever reports it ``running`` and :func:`_resolve_ownership`
    resolves it to stopped on the API node. Its only direct liveness is a
    docker TCP healthcheck the API cannot observe, which is why #overview
    rendered it "Stopped" despite a healthy container. A fresh snapshot
    from any remote coordinator proves the broker is forwarding (every
    summary frame transits its proxy), so transitive liveness stands in
    for a direct signal. When the broker runs embedded in this node
    (single-container / dev) the authoritative local view wins.

    Args:
        local_running: Whether this node's launcher tracks the broker.
        cache: Cross-coordinator summary cache, or ``None`` when absent.

    Returns:
        True when the broker runs locally or the bus is demonstrably live.
    """
    if local_running:
        return True
    return cache is not None and cache.has_fresh_snapshot()


def _resolve_configured_ownership(
    factory: ProcessLauncherService,
    cache: RemoteSummaryCache | None,
    config: ProcessConfigModel,
    *,
    local_running: bool,
) -> tuple[bool, str | None, bool]:
    """Resolve ``(running, coordinator, managed_remotely)`` for a configured row.

    Identical to :func:`_resolve_ownership` for ordinary processes, but the
    dedicated broker is infrastructure: it runs in the standalone
    ``snapper-broker`` container under no coordinator, so plain ownership
    resolution reports it ``stopped`` (no coordinator publishes a summary frame
    claiming it) AND misattributes it to whichever coordinator most recently
    listed it in a snapshot — the incidental ``coord-2`` the operator saw. This
    override gives the broker the transitive-liveness running-state used by
    ``/processes/summary`` and clears the phantom owner (``coordinator=None``)
    so the UI never frames it as controllable by an arbitrary coordinator.

    Args:
        factory: The local process launcher service.
        cache: Cross-coordinator summary cache, or ``None`` when absent.
        config: The process configuration under consideration.
        local_running: Whether this node's launcher tracks the process.

    Returns:
        Tuple ``(running, coordinator, managed_remotely)``.
    """
    running, coordinator, managed_remotely = _resolve_ownership(
        factory, cache, config, local_running=local_running
    )
    if config.name == "zmq_broker":
        return _broker_running(local_running, cache), None, managed_remotely
    return running, coordinator, managed_remotely


def _coordinator_label(
    factory: ProcessLauncherService,
    cache: RemoteSummaryCache | None,
    coordinator: str | None,
    *,
    managed_remotely: bool,
) -> str | None:
    """Resolve the human-readable label for a row's owning coordinator.

    A locally-owned row uses THIS node's own profile label; a managed-remotely
    row uses the remote coordinator's label, carried on its summary snapshot and
    surfaced by the cache. Lets the UI render "Feed" / "Strategies" instead of
    the raw ``coord-<id>`` slug.

    Args:
        factory: The local process launcher (supplies this node's own label).
        cache: Cross-coordinator summary cache, or ``None`` when absent.
        coordinator: The resolved owning slug, or ``None``.
        managed_remotely: Whether another container owns the row.

    Returns:
        The owner's label, or ``None`` when unknown / the ``ALL`` profile.
    """
    if coordinator is None:
        return None
    if not managed_remotely:
        return factory.coordinator_label()
    return cache.label_for(coordinator) if cache is not None else None


_BROKER_CONTAINER_LABEL = "snapper-broker"
"""Display label for the dedicated broker's standalone container.

The broker runs in its own ``snapper-broker`` container under no coordinator, so
it has no profile label; naming its container is friendlier than the generic
"managed by another container" fallback an empty label would render.
"""


def _configured_coordinator_label(
    factory: ProcessLauncherService,
    cache: RemoteSummaryCache | None,
    config: ProcessConfigModel,
    coordinator: str | None,
    *,
    managed_remotely: bool,
) -> str | None:
    """Resolve a configured row's owner label, naming the broker's container.

    Wraps :func:`_coordinator_label` but labels the dedicated broker with its
    standalone container name — it belongs to no coordinator, so the plain
    resolver returns ``None`` and the card would show only a generic notice.

    Args:
        factory: The local process launcher.
        cache: Cross-coordinator summary cache, or ``None``.
        config: The row's process configuration.
        coordinator: The resolved owning slug, or ``None``.
        managed_remotely: Whether another container owns the row.

    Returns:
        The owner label, ``snapper-broker`` for the broker, or ``None``.
    """
    if config.name == "zmq_broker":
        return _BROKER_CONTAINER_LABEL
    return _coordinator_label(factory, cache, coordinator, managed_remotely=managed_remotely)


@dataclass(slots=True)
class _ProcessSummaryCounters:
    """Mutable counters used while building ``/processes/summary``."""

    feeds_total: int = 0
    feeds_running: int = 0
    strategies_total: int = 0
    strategies_running: int = 0
    executors_total: int = 0
    executors_running: int = 0
    brokers_total: int = 0
    brokers_running: int = 0

    def feeds(self) -> ProcessCategoryCount:
        """Return the feed category response count."""
        return ProcessCategoryCount(running=self.feeds_running, total=self.feeds_total)

    def strategies(self) -> ProcessCategoryCount:
        """Return the strategy category response count."""
        return ProcessCategoryCount(
            running=self.strategies_running,
            total=self.strategies_total,
        )

    def executors(self) -> ProcessCategoryCount:
        """Return the executor category response count."""
        return ProcessCategoryCount(running=self.executors_running, total=self.executors_total)

    def brokers(self) -> ProcessCategoryCount:
        """Return the broker category response count."""
        return ProcessCategoryCount(running=self.brokers_running, total=self.brokers_total)


def _count_configured_process(
    counters: _ProcessSummaryCounters,
    factory: ProcessLauncherService,
    cache: RemoteSummaryCache | None,
    config: ProcessConfigModel,
    running_names: Container[str],
) -> None:
    """Fold one configured process into the category counters."""
    is_running, _coordinator, _managed_remotely = _resolve_ownership(
        factory, cache, config, local_running=config.name in running_names
    )
    if "feed_publisher" in config.name:
        counters.feeds_total += 1
        counters.feeds_running += int(is_running)
    elif config.role is ProcessRoleEnum.STRATEGY:
        counters.strategies_total += 1
        counters.strategies_running += int(is_running)
    elif is_executor_template(config.name):
        return
    elif config.name == "zmq_broker":
        counters.brokers_total += 1
        counters.brokers_running += int(_broker_running(config.name in running_names, cache))


def _build_process_summary_counts(
    factory: ProcessLauncherService,
    cache: RemoteSummaryCache | None,
    configs: Sequence[ProcessConfigModel],
    running_names: Container[str],
) -> _ProcessSummaryCounters:
    """Count process categories for the lightweight summary payload."""
    counters = _ProcessSummaryCounters()
    for config in configs:
        _count_configured_process(counters, factory, cache, config, running_names)
    for instance_name in factory.instance_configs:
        if is_executor_instance(instance_name):
            counters.executors_total += 1
            counters.executors_running += int(instance_name in running_names)
    return counters


def _summary_config_by_name(
    configs: Sequence[ProcessConfigModel],
    instance_configs: dict[str, ProcessConfigModel],
) -> dict[str, ProcessConfigModel]:
    """Index configured and synthesized instance configs by process name."""
    config_by_name: dict[str, ProcessConfigModel] = {config.name: config for config in configs}
    for instance_name, instance_config in instance_configs.items():
        config_by_name.setdefault(instance_name, instance_config)
    return config_by_name


def _union_process_summary_items(
    factory: ProcessLauncherService,
    cache: RemoteSummaryCache | None,
    configs: Sequence[ProcessConfigModel],
    local_items: Sequence[ProcessSummaryItem],
) -> list[ProcessSummaryItem]:
    """Union local per-process rows with remote running-state."""
    config_by_name = _summary_config_by_name(configs, factory.instance_configs)
    items: list[ProcessSummaryItem] = []
    for item in local_items:
        row_config = config_by_name.get(item.name)
        if row_config is None:
            items.append(item)
            continue
        unioned_running, _coordinator, _managed_remotely = _resolve_ownership(
            factory, cache, row_config, local_running=item.running
        )
        if item.name == "zmq_broker":
            unioned_running = _broker_running(item.running, cache)
        items.append(
            item
            if unioned_running == item.running
            else item.model_copy(update={"running": unioned_running})
        )
    return items


def get_repository_for_processes() -> Repository:
    """FastAPI dependency for repository access in strategy permission checks.

    Defined locally to avoid an import cycle with ``snapper.server.app``
    (which imports this module to mount the process router). Returns the
    same repository instance as ``get_repository_dependency`` in
    ``snapper.server.app`` because both call ``get_repository`` against
    the bootstrap settings db_url.
    """
    settings = get_settings()
    return get_repository(settings.db_url)


async def _read_persisted_strategy_parameters(
    repo: Repository, name: str
) -> dict[str, object] | None:
    """Read the persisted process configuration for ``name``.

    Returns a dict with ``class_path``, ``parameters``, ``role``, and
    ``template`` keys when the persisted ``process_<name>`` settings row
    exists, otherwise None. Mirrors the launcher's ``start_process_by_name``
    DB read so the start endpoint can re-validate the same effective
    parameters the launcher will hand to the process constructor. The
    ``template`` (source registry name a UI-created instance was cloned
    from) lets scope resolution look declared identity metadata up by
    registry name even when the instance name is not itself registered.
    """
    if not isinstance(repo, SQLAlchemyRepository):
        return None

    config_key = f"process_{name}"
    async with repo.session() as session:
        result = await session.execute(
            select(Setting).where(Setting.key == config_key, *where_active_now(Setting))
        )
        setting = result.scalar_one_or_none()
        if setting is None:
            return None
        try:
            config_dict = json.loads(setting.value)
        except json.JSONDecodeError:
            return None
    if not isinstance(config_dict, dict):
        return None
    parameters = config_dict.get("parameters") or {}
    class_path = config_dict.get("class") or config_dict.get("class_path") or ""
    role = config_dict.get("role")
    template = config_dict.get("template")
    return {
        "class_path": class_path,
        "parameters": parameters,
        "role": role,
        "template": template,
        "setting_version_id": setting.id,
    }


def _reject_executor_template_start(name: str) -> None:
    """Reject starts against bare executor templates."""
    if not is_executor_template(name):
        return
    raise HTTPException(
        status_code=422,
        detail=(
            f"'{name}' is an executor template — start "
            f"'{name}_w<wallet_short>' for a specific wallet"
        ),
    )


async def _classify_persisted_process_for_start(
    repo: Repository, name: str
) -> tuple[StrategyProcessClassification | None, dict[str, object] | None]:
    """Classify the persisted process row used by the start endpoint."""
    persisted = await _read_persisted_strategy_parameters(repo, name)
    if persisted is None:
        return None, None
    raw_role = persisted.get("role")
    raw_params = persisted.get("parameters")
    class_path = persisted.get("class_path")
    persisted_template = persisted.get("template")
    registry_name = (
        persisted_template if isinstance(persisted_template, str) and persisted_template else name
    )
    try:
        classification = classify_strategy_process(
            raw_role=raw_role,
            class_path=class_path,
            raw_parameters=raw_params,
            registry_name=registry_name,
            process_name=name,
            template=persisted_template,
            setting_version_id=cast(int, persisted.get("setting_version_id")),
        )
    except StrategyScopeError as exc:
        raise HTTPException(
            status_code=400,
            detail=exc.detail,
        ) from exc
    raw_params_dict = cast(dict[str, object], raw_params) if isinstance(raw_params, dict) else None
    return classification, raw_params_dict


async def _find_configured_process(
    factory: ProcessLauncherService,
    name: str,
) -> ProcessConfigModel | None:
    """Find one process in the launcher's read-only configured catalogue.

    Args:
        factory: Process launcher whose persisted catalogue is queried.
        name: Process name to locate.

    Returns:
        Matching configuration, or ``None`` when the name is not configured.
    """
    configs = await factory.get_process_configs()
    return next((config for config in configs if config.name == name), None)


async def _classify_process_for_start(
    repo: Repository,
    factory: ProcessLauncherService,
    name: str,
) -> tuple[StrategyProcessClassification | None, dict[str, object] | None]:
    """Classify a start target using persisted data, then launcher data.

    The repository row is authoritative when available. A launcher-catalogue
    fallback covers non-SQL repositories and live configurations. Both paths
    use the same fail-closed strategy-shape classifier.

    Args:
        repo: Repository used for the direct persisted-row read.
        factory: Launcher used for the read-only catalogue fallback.
        name: Process name being started.

    Returns:
        Strategy classification and mutable parameter copy when the target is
        known, otherwise ``(None, None)``.

    Raises:
        HTTPException: 400 when a process has an ambiguous strategy shape.
    """
    classification, raw_params = await _classify_persisted_process_for_start(repo, name)
    if classification is not None:
        return classification, raw_params
    config = await _find_configured_process(factory, name)
    if config is None:
        return None, None
    fallback_params: dict[str, object] = dict(config.parameters)
    try:
        fallback_classification = classify_strategy_process(
            raw_role=config.role,
            class_path=config.class_path,
            raw_parameters=fallback_params,
            registry_name=config.template or name,
            process_name=name,
            template=config.template,
            setting_version_id=config.setting_version_id,
        )
    except StrategyScopeError as exc:
        raise HTTPException(status_code=400, detail=exc.detail) from exc
    return fallback_classification, fallback_params


@dataclass(frozen=True)
class _ProcessStopTarget:
    """Role and immutable run evidence used to authorize one stop."""

    role: ProcessRoleEnum | None
    config: ProcessConfigModel | None
    run_scope: ProcessRunScope | None
    expected_run_public_id: str | None
    has_live_target: bool


async def _resolve_process_target_for_stop(
    factory: ProcessLauncherService,
    repo: Repository,
    name: str,
) -> _ProcessStopTarget:
    """Resolve a stop target's role and persisted configuration.

    A strategy signal from either live tracking or persisted configuration is
    authoritative so stale or inconsistent live state cannot downgrade a
    desk-bound target to shared infrastructure. Other live roles remain
    authoritative for running and task-only survivors. An unknown target stays
    unclassified so the caller must hold the generic process-management
    capability before receiving the launcher's normal not-running result.

    Args:
        factory: Process launcher whose live and configured state is queried.
        repo: Repository used to classify the physical persisted Setting.
        name: Process name being stopped.

    Returns:
        Resolved process role plus its configured catalogue row. The row may
        be absent for a live-only target.
    """
    config = await _find_configured_process(factory, name)
    persisted_classification, _raw_parameters = await _classify_persisted_process_for_start(
        repo,
        name,
    )
    live_role = factory.process_roles.get(name)
    expected_run_public_id = factory.active_runs.get(name)
    run_scope = (
        await factory.get_active_process_run_scope(name)
        if isinstance(expected_run_public_id, str) and expected_run_public_id
        else None
    )
    role = resolve_process_role_evidence(
        (
            run_scope.role if run_scope is not None else None,
            live_role,
            (
                persisted_classification.effective_role
                if persisted_classification is not None
                else None
            ),
            config.role if config is not None else None,
        ),
        invalid_detail="invalid process stop target role",
        ambiguous_detail="ambiguous process stop target role",
    )
    return _ProcessStopTarget(
        role=role,
        config=config,
        run_scope=run_scope,
        expected_run_public_id=(
            expected_run_public_id
            if isinstance(expected_run_public_id, str) and expected_run_public_id
            else None
        ),
        has_live_target=(
            isinstance(live_role, ProcessRoleEnum)
            or isinstance(expected_run_public_id, str)
            and bool(expected_run_public_id)
        ),
    )


async def _enforce_strategy_stop_ownership(
    target: _ProcessStopTarget,
    principal: AuthPrincipal,
    repo: Repository,
    name: str,
) -> None:
    """Authorize a strategy stop against run scope or current stopped config."""
    if not target.has_live_target and target.config is not None:
        await _enforce_strategy_target_ownership(target.config, principal, repo)
        return
    if _has_global_desk_scope(principal):
        return
    operator_public_id = (
        target.run_scope.operator_public_id if target.run_scope is not None else None
    )
    if operator_public_id and operator_public_id in principal.operator_public_ids:
        return
    raise HTTPException(
        status_code=403,
        detail=f"Strategy '{name}' has no active run ownership in caller scope",
    )


def _classification_treats_as_strategy(
    classification: StrategyProcessClassification | None,
) -> bool:
    """Return True when a start request targets a strategy process."""
    if classification is None:
        return False
    return classification.treat_as_strategy


def _reject_strategy_start_parameter_overrides(
    treat_as_strategy: bool,
    overrides: JsonObject,
) -> None:
    """Reject any start-time overrides for persisted strategy processes."""
    if not treat_as_strategy:
        return
    if not overrides:
        return
    raise HTTPException(
        status_code=400,
        detail=(
            "Strategy processes do not accept start-time parameter overrides; "
            "update the persisted process configuration via the create endpoint "
            "instead so the operator/wallet/output scope check runs against the "
            "exact parameters that will launch."
        ),
    )


def _reject_start_scope_overrides(overrides: JsonObject) -> None:
    """Reject start-time operator and wallet overrides."""
    forbidden = {"operator_public_id", "wallet_public_id"}.intersection(overrides.keys())
    if not forbidden:
        return
    raise HTTPException(
        status_code=400,
        detail=(
            "Cannot override "
            f"{sorted(forbidden)} at start time; update the persisted "
            "process configuration via the create endpoint instead."
        ),
    )


async def _resolve_strategy_start_launch_parameters(
    repo: Repository,
    user: AuthPrincipal,
    classification: StrategyProcessClassification,
    raw_params: dict[str, object] | None,
) -> dict[str, object]:
    """Resolve persisted strategy launch parameters after scope enforcement."""
    has_global_scope = _has_global_desk_scope(user)
    operator_public_ids = None if has_global_scope else user.operator_public_ids
    try:
        scope = await enforce_classified_strategy_scope_complete(
            repo,
            classification=classification,
            principal_operator_public_ids=operator_public_ids,
            allow_admin_lookup_without_operator=False,
            allow_unscoped_paper=has_global_scope,
            require_operator_for_explicit_wallet=True,
        )
    except StrategyOperatorScopeError as exc:
        raise HTTPException(
            status_code=403,
            detail=f"User '{user.username}' has no membership on operator '{exc.detail}'",
        ) from exc
    except (WalletAmbiguousError, WalletUnresolvedError) as exc:
        raise HTTPException(
            status_code=400,
            detail=f"specify wallet_public_id; {len(exc.candidates)} wallets accessible",
        ) from exc
    except (
        StrategyGrantScopeError,
        StrategyIdentityScopeError,
        StrategyOutputCoverageError,
    ) as exc:
        raise HTTPException(
            status_code=403,
            detail=exc.detail,
        ) from exc
    except StrategyScopeError as exc:
        raise HTTPException(
            status_code=400,
            detail=exc.detail,
        ) from exc
    persisted_params = cast(dict[str, object], scope.parameters)
    if raw_params is not None:
        raw_params.clear()
        raw_params.update(persisted_params)
    return persisted_params


async def _resolve_start_launch_parameters(
    repo: Repository,
    user: AuthPrincipal,
    request_parameters: JsonObject | None,
    classification: StrategyProcessClassification | None,
    raw_params: dict[str, object] | None,
) -> dict[str, object] | JsonObject | None:
    """Return effective launch parameters for the start endpoint."""
    if classification is None:
        return request_parameters
    if not classification.treat_as_strategy:
        return request_parameters
    return await _resolve_strategy_start_launch_parameters(
        repo,
        user,
        classification,
        raw_params,
    )


async def _enforce_strategy_scope(
    parameters: dict[str, object],
    role: ProcessRoleEnum,
    principal: AuthPrincipal,
    repo: Repository,
    registry_name: str | None = None,
) -> None:
    """Validate operator/wallet scope for a strategy process launch.

    Non-strategy process templates are skipped because their
    parameters do not carry trading operator/wallet scope. Strategy
    configs require both a concrete operator and wallet, including paper
    strategies. A wallet without an operator is invalid. A populated operator must
    already be present on ``principal.operator_public_ids`` unless the
    principal has the effective global ``IMPERSONATE_OPERATOR`` capability.
    When the wallet is empty but the operator is present, the operator-scoped
    wallet set must contain exactly one matching wallet for the strategy's
    exchange mode and that resolved ID is written back into ``parameters``. SQL
    repositories must show an active grant for the final pair and every
    configured live-exchange output instrument must be covered by that
    grant set. Non-SQL repositories skip the DB-backed grant checks after
    the wallet-resolution gate.

    Raises:
        HTTPException: 403 on operator mismatch or missing grant; 400
            when a wallet is supplied without an operator or when
            autolookup cannot resolve exactly one wallet.
    """
    if role is not ProcessRoleEnum.STRATEGY:
        return
    operator_public_ids = (
        None if _has_global_desk_scope(principal) else principal.operator_public_ids
    )
    try:
        classification = classify_strategy_process(
            raw_role=role,
            class_path="",
            raw_parameters=parameters,
            registry_name=registry_name,
            process_name=registry_name,
        )
        scope = await enforce_classified_strategy_scope_complete(
            repo,
            classification=classification,
            principal_operator_public_ids=operator_public_ids,
            allow_admin_lookup_without_operator=False,
            allow_unscoped_paper=False,
            require_operator_for_explicit_wallet=True,
        )
    except StrategyOperatorScopeError as exc:
        raise HTTPException(
            status_code=403,
            detail=f"User '{principal.username}' has no membership on operator '{exc.detail}'",
        ) from exc
    except (WalletAmbiguousError, WalletUnresolvedError) as exc:
        raise HTTPException(
            status_code=400,
            detail=f"specify wallet_public_id; {len(exc.candidates)} wallets accessible",
        ) from exc
    except (
        StrategyGrantScopeError,
        StrategyIdentityScopeError,
        StrategyOutputCoverageError,
    ) as exc:
        raise HTTPException(
            status_code=403,
            detail=exc.detail,
        ) from exc
    except StrategyScopeError as exc:
        raise HTTPException(
            status_code=400,
            detail=exc.detail,
        ) from exc
    parameters.clear()
    parameters.update(cast(dict[str, object], scope.parameters))


def _has_global_desk_scope(principal: AuthPrincipal) -> bool:
    """Return whether the principal may target every desk."""
    return has_effective_permission(
        principal.role,
        principal.permissions,
        principal.permission_scope_version,
        Permission.IMPERSONATE_OPERATOR,
    )


async def _enforce_strategy_target_ownership(
    config: ProcessConfigModel,
    principal: AuthPrincipal,
    repo: Repository,
) -> None:
    """Require membership in the desk owning a strategy configuration.

    Core infrastructure is intentionally not desk-bound. Legacy paper
    strategies with an empty operator are global-admin-only; every concrete
    or ``label:`` operator reference must resolve inside the caller's desk set.
    The check deliberately ignores wallet grants so a revoked grant cannot
    prevent a caller from stopping or disabling a strategy they still own.
    """
    if config.role is not ProcessRoleEnum.STRATEGY:
        return
    has_global_scope = _has_global_desk_scope(principal)
    if has_global_scope and isinstance(config.parameters.get("operator_public_id", ""), str):
        return
    try:
        operator_public_id = await resolve_strategy_operator_public_id(
            repo,
            config.parameters,
            None if has_global_scope else principal.operator_public_ids,
        )
        if not operator_public_id:
            raise StrategyScopeError("legacy strategy has no operator provenance")
    except StrategyScopeError as exc:
        raise HTTPException(
            status_code=403,
            detail=f"Strategy '{config.name}' is outside the caller's desk scope",
        ) from exc


async def _strategy_config_visible_to_principal(
    config: ProcessConfigModel,
    principal: AuthPrincipal,
    repo: Repository,
) -> bool:
    """Return whether a configured row may appear on a desk-scoped read."""
    if config.role is not ProcessRoleEnum.STRATEGY:
        return True
    try:
        await _enforce_strategy_target_ownership(config, principal, repo)
    except HTTPException:
        return False
    return True


async def _visible_process_configs(
    configs: Sequence[ProcessConfigModel],
    principal: AuthPrincipal,
    repo: Repository,
) -> list[ProcessConfigModel]:
    """Return globally shared rows plus strategies owned by the caller's desks."""
    visible: list[ProcessConfigModel] = []
    for config in configs:
        if await _strategy_config_visible_to_principal(config, principal, repo):
            visible.append(config)
    return visible


def _filter_process_summary_items(
    items: Sequence[ProcessSummaryItem],
    configs: Sequence[ProcessConfigModel],
    visible_configs: Sequence[ProcessConfigModel],
    *,
    has_global_scope: bool,
) -> list[ProcessSummaryItem]:
    """Hide foreign and ownerless strategy status rows from scoped callers."""
    if has_global_scope:
        return list(items)
    config_by_name = {config.name: config for config in configs}
    visible_strategy_names = {
        config.name for config in visible_configs if config.role is ProcessRoleEnum.STRATEGY
    }
    visible_items: list[ProcessSummaryItem] = []
    for item in items:
        config = config_by_name.get(item.name)
        try:
            role = resolve_process_role_evidence(
                (item.role, config.role if config is not None else None),
                invalid_detail="invalid process summary role",
                ambiguous_detail="ambiguous process summary role",
            )
        except StrategyScopeError:
            continue
        if role is ProcessRoleEnum.STRATEGY and item.name not in visible_strategy_names:
            continue
        visible_items.append(item)
    return visible_items


def _process_run_visible_to_principal(
    run: Mapping[str, object],
    principal: AuthPrincipal,
) -> bool:
    """Authorize a run only from its immutable first-class desk provenance."""
    role = parse_persisted_process_role(run.get("role"))
    if role is None:
        return False
    if role is not ProcessRoleEnum.STRATEGY:
        return True
    if _has_global_desk_scope(principal):
        return True
    operator_public_id = run.get("operator_public_id")
    return (
        isinstance(operator_public_id, str)
        and bool(operator_public_id)
        and operator_public_id in principal.operator_public_ids
    )


def _process_run_response_payload(run: Mapping[str, object]) -> dict[str, object]:
    """Strip internal desk-wallet provenance from the stable REST wire shape."""
    payload = dict(run)
    payload.pop("operator_public_id", None)
    payload.pop("wallet_public_id", None)
    return payload


@router.get("/available")
async def list_available_processes(
    request: Request,
    _user: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_PROCESSES))],
) -> AvailableProcessesResponse:
    sid, seq, pid, ts = _mint_provenance(request)
    registry = get_registered_processes()
    processes: list[AvailableProcess] = []
    for name, entry in registry.items():
        processes.append(
            AvailableProcess(
                session_id=sid,
                sequence_id=seq,
                public_id=str(uuid7()),
                timestamp=ts,
                name=name,
                class_path=entry.class_path,
                method=entry.method,
                description=entry.description,
                lifecycle=entry.lifecycle,
                role=entry.role,
                tags=list(entry.tags),
                parameters_schema=entry.parameters_schema,
            )
        )
    return AvailableProcessesResponse(
        session_id=sid,
        sequence_id=seq,
        public_id=pid,
        timestamp=ts,
        payload=processes,
        count=len(processes),
    )


@router.get("/configured")
async def list_configured_processes(
    request: Request,
    factory: Annotated[ProcessLauncherService, Depends(get_process_factory)],
    cache: Annotated[RemoteSummaryCache | None, Depends(get_remote_summary_cache)],
    repo: Annotated[Repository, Depends(get_repository_for_processes)],
    _user: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_PROCESSES))],
) -> ConfiguredProcessesResponse:
    """List configured processes — DB templates plus runtime per-wallet instances.

    Two row shapes share the response:

    - **Template rows** come from the ``Setting`` table and represent
      executor templates (``executor_<exchange>``) plus regular
      processes (broker, feeds, strategies). Executor templates have
      ``kind="template"`` with ``running=False`` (they are config-only
      and never run directly). All other DB rows have ``kind="instance"``.
    - **Synthetic per-wallet rows** are pulled from
      ``factory.instance_configs`` and represent live per-wallet
      executor instances (``executor_<exchange>_w<wallet_short>``).
      They carry ``kind="instance"`` plus the ``wallet_public_id`` and
      ``parent_template`` discriminators so the UI can render them
      grouped under their template.

    Each row carries ``coordinator`` + ``managed_remotely`` so the UI can
    render feed-container-owned publishers as running (via the
    cross-coordinator summary cache) and disable Start/Stop on them
    instead of spawning a duplicate publisher in the API container.

    Only role-STRATEGY configurations are desk-bound and filtered through
    their persisted ``operator_public_id``. Broker, feed, executor template,
    synthetic executor instance, and other core rows are shared infrastructure
    and remain visible globally to principals holding READ_PROCESSES.
    """
    sid, seq, pid, ts = _mint_provenance(request)
    configs = await factory.get_process_configs()
    processes: list[ConfiguredProcess] = []
    for config in configs:
        if not await _strategy_config_visible_to_principal(config, _user, repo):
            continue
        is_template_row = is_executor_template(config.name)
        kind: Literal["template", "instance"] = "template" if is_template_row else "instance"
        local_running = False if is_template_row else config.name in factory.started_processes
        running, coordinator, managed_remotely = _resolve_configured_ownership(
            factory, cache, config, local_running=local_running
        )
        active_public_id = None if is_template_row else factory.active_runs.get(config.name)
        processes.append(
            ConfiguredProcess(
                session_id=sid,
                sequence_id=seq,
                public_id=str(uuid7()),
                timestamp=ts,
                name=config.name,
                enabled=config.enabled,
                mode=config.mode,
                class_path=config.class_path,
                method=config.method,
                parameters=config.parameters,
                note=config.note,
                lifecycle=config.lifecycle,
                role=config.role,
                tags=list(config.tags),
                parameters_schema=config.parameters_schema,
                running=running,
                is_one_shot=config.lifecycle is ProcessLifecycleEnum.ONE_SHOT,
                active_public_id=active_public_id,
                kind=kind,
                wallet_public_id=None,
                parent_template=None,
                template=config.template or config.name,
                coordinator=coordinator,
                coordinator_label=_configured_coordinator_label(
                    factory, cache, config, coordinator, managed_remotely=managed_remotely
                ),
                managed_remotely=managed_remotely,
            )
        )
    for instance_name, instance_config in factory.instance_configs.items():
        if not is_executor_instance(instance_name):
            continue
        wallet_param = instance_config.parameters.get("wallet_public_id")
        wallet_id = wallet_param if isinstance(wallet_param, str) else None
        local_running = instance_name in factory.started_processes
        running, coordinator, managed_remotely = _resolve_ownership(
            factory, cache, instance_config, local_running=local_running
        )
        processes.append(
            ConfiguredProcess(
                session_id=sid,
                sequence_id=seq,
                public_id=str(uuid7()),
                timestamp=ts,
                name=instance_name,
                enabled=instance_config.enabled,
                mode=instance_config.mode,
                class_path=instance_config.class_path,
                method=instance_config.method,
                parameters=instance_config.parameters,
                note=instance_config.note,
                lifecycle=instance_config.lifecycle,
                role=instance_config.role,
                tags=list(instance_config.tags),
                parameters_schema=instance_config.parameters_schema,
                running=running,
                is_one_shot=instance_config.lifecycle is ProcessLifecycleEnum.ONE_SHOT,
                active_public_id=factory.active_runs.get(instance_name),
                kind="instance",
                wallet_public_id=wallet_id,
                parent_template=parent_template_for_instance(instance_name),
                template=instance_config.template,
                coordinator=coordinator,
                coordinator_label=_coordinator_label(
                    factory, cache, coordinator, managed_remotely=managed_remotely
                ),
                managed_remotely=managed_remotely,
            )
        )
    return ConfiguredProcessesResponse(
        session_id=sid,
        sequence_id=seq,
        public_id=pid,
        timestamp=ts,
        payload=processes,
        count=len(processes),
    )


@router.get("/summary")
async def get_process_summary(
    request: Request,
    factory: Annotated[ProcessLauncherService, Depends(get_process_factory)],
    cache: Annotated[RemoteSummaryCache | None, Depends(get_remote_summary_cache)],
    repo: Annotated[Repository, Depends(get_repository_for_processes)],
    _user: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_SYSTEM_STATUS))],
) -> ProcessSummaryResponse:
    """Lightweight process summary returning category counts.

    Returns running/total counts per category (feeds, strategies,
    executors, brokers) for the overview dashboard. Requires only
    READ_SYSTEM_STATUS permission so read-only callers can see process
    health.

    Feed publishers run in a dedicated container, so their running-state
    is unioned from the cross-coordinator summary cache; without it the
    API's local view would always report ``feeds_running = 0``.

    Args:
        request: FastAPI request (provides REST tracker for provenance).
        factory: Process launcher service.
        cache: Cross-coordinator summary cache (``None`` degrades to local).
        repo: Repository used to resolve persisted strategy ownership.
        _user: Authenticated user with READ_SYSTEM_STATUS permission.

    Returns:
        Process summary with counts per category.
    """
    configs = await factory.get_process_configs()
    visible_configs = await _visible_process_configs(configs, _user, repo)
    running = factory.started_processes

    counters = _build_process_summary_counts(factory, cache, visible_configs, running)
    local_items = await factory.build_process_summary_items()
    visible_items = _filter_process_summary_items(
        local_items,
        configs,
        visible_configs,
        has_global_scope=_has_global_desk_scope(_user),
    )
    items = _union_process_summary_items(factory, cache, visible_configs, visible_items)
    sid, seq, pid, ts = _mint_provenance(request)
    data = ProcessSummaryData(
        session_id=sid,
        sequence_id=seq,
        public_id=str(uuid7()),
        timestamp=ts,
        coordinator=factory.coordinator_topic_slug(),
        coordinator_label=factory.coordinator_label(),
        processes=items,
        feeds=counters.feeds(),
        strategies=counters.strategies(),
        executors=counters.executors(),
        brokers=counters.brokers(),
    )
    return ProcessSummaryResponse(
        session_id=sid,
        sequence_id=seq,
        public_id=pid,
        timestamp=ts,
        payload=data,
    )


@router.post(
    "",
    status_code=201,
    responses={
        400: {"description": _PROCESS_INVALID_REQUEST_DESCRIPTION},
        403: {"description": _PROCESS_SCOPE_DENIED_DESCRIPTION},
        404: {"description": "Template not found"},
        409: {"description": "Process name already exists"},
    },
    openapi_extra=openapi_schema(ProcessCreateRequest),
)
async def create_process_configuration(
    http_request: Request,
    factory: Annotated[ProcessLauncherService, Depends(get_process_factory)],
    settings: Annotated[AppSettings, Depends(get_settings)],
    user: Annotated[
        AuthPrincipal,
        Depends(
            require_any_permission(
                Permission.CONFIGURE_STRATEGIES,
                Permission.MANAGE_PROCESSES,
            )
        ),
    ],
    repo: Annotated[Repository, Depends(get_repository_for_processes)],
    _csrf: Annotated[None, Depends(validate_csrf_token)],
    body: Annotated[ProcessCreateRequest, Depends(json_body(ProcessCreateRequest))],
) -> ProcessCreateResponse:
    """Create a new process configuration from a template.

    Strategy creation validates the final merged parameters against the
    caller's desk membership and active operator-wallet grant before either a
    disabled configuration or an enabled/autostart configuration is persisted.
    Core infrastructure creation remains governed solely by MANAGE_PROCESSES.

    Args:
        http_request: FastAPI request (provides REST tracker for provenance).
        body: Process creation request with template name and config.
        factory: Process launcher service.
        settings: Application settings.
        user: Authenticated user with a process-configuration capability.
        repo: Repository dependency for route consistency.
        _csrf: CSRF token validation.

    Returns:
        Process creation response with status.

    Raises:
        HTTPException: If template not found or name already exists.
    """
    payload = body.payload
    registry = get_registered_processes()
    entry = registry.get(payload.template)
    if entry is None:
        raise HTTPException(status_code=404, detail=f"Template '{payload.template}' not found")
    cls: type[RegisterableProcess] = entry.class_ref
    try:
        base_parameters = cls.get_default_parameters(settings)
    except Exception:
        base_parameters = {}
    if payload.parameters:
        base_parameters.update(payload.parameters)
    final_mode = payload.mode or resolve_mode(entry.mode, payload.name)
    final_enabled = entry.enabled if payload.enabled is None else payload.enabled
    if entry.role is ProcessRoleEnum.STRATEGY:
        enforce_permission(user, Permission.CONFIGURE_STRATEGIES)
        if final_enabled:
            enforce_permission(user, Permission.START_STRATEGIES)
        await _enforce_strategy_scope(
            base_parameters,
            entry.role,
            user,
            repo,
            payload.template,
        )
    else:
        enforce_permission(user, Permission.MANAGE_PROCESSES)
    try:
        await factory.create_process_config(
            name=payload.name,
            class_path=entry.class_path,
            method=entry.method,
            enabled=bool(final_enabled),
            mode=final_mode,
            parameters=base_parameters,
            lifecycle=entry.lifecycle,
            role=entry.role,
            tags=entry.tags,
            parameters_schema=entry.parameters_schema,
            note=payload.note,
            template=payload.template,
        )
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    sid, seq, pid, ts = _mint_provenance(http_request)
    data = ProcessCreateData(
        session_id=sid,
        sequence_id=seq,
        public_id=str(uuid7()),
        timestamp=ts,
        status="created",
        process=ProcessCreatedInfo(
            name=payload.name,
            template=payload.template,
        ),
    )
    return ProcessCreateResponse(
        session_id=sid,
        sequence_id=seq,
        public_id=pid,
        timestamp=ts,
        payload=data,
    )


@router.get(
    "/schema/{name}",
    responses={404: {"description": "Process not found in registry"}},
)
async def get_process_schema(
    request: Request,
    name: str,
    settings: Annotated[AppSettings, Depends(get_settings)],
    _user: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_PROCESSES))],
) -> ProcessSchemaResponse:
    """Get the configuration schema for a registered process.

    Args:
        request: FastAPI request (provides REST tracker for provenance).
        name: Process name from registry.
        settings: Application settings.
        _user: Authenticated user with MANAGE_PROCESSES permission.

    Returns:
        Schema response with defaults and configuration options.

    Raises:
        HTTPException: If process not found in registry.
    """
    registry = get_registered_processes()
    if name not in registry:
        raise HTTPException(status_code=404, detail=f"Process '{name}' not found in registry")
    entry = registry[name]
    cls: type[RegisterableProcess] = entry.class_ref
    try:
        default_parameters = cls.get_default_parameters(settings)
    except Exception:
        default_parameters = {}
    sid, seq, pid, ts = _mint_provenance(request)
    data = ProcessSchemaData(
        session_id=sid,
        sequence_id=seq,
        public_id=str(uuid7()),
        timestamp=ts,
        name=name,
        description=entry.description,
        class_path=entry.class_path,
        method=entry.method,
        default_enabled=entry.enabled,
        default_mode=resolve_mode(entry.mode, name),
        default_parameters=default_parameters,
        reference_identity_params=dict(entry.reference_identity_params),
        seeded_identity_params=list(entry.seeded_identity_params),
        lifecycle=entry.lifecycle,
    )
    return ProcessSchemaResponse(
        session_id=sid,
        sequence_id=seq,
        public_id=pid,
        timestamp=ts,
        payload=data,
    )


@router.post(
    "/{name}/start",
    openapi_extra=openapi_schema(ProcessStartRequest),
    responses=_PROCESS_START_RESPONSES,
)
async def start_process(
    http_request: Request,
    name: str,
    factory: Annotated[ProcessLauncherService, Depends(get_process_factory)],
    user: Annotated[
        AuthPrincipal,
        Depends(
            require_any_permission(
                Permission.START_STRATEGIES,
                Permission.MANAGE_PROCESSES,
            )
        ),
    ],
    repo: Annotated[Repository, Depends(get_repository_for_processes)],
    _csrf: Annotated[None, Depends(validate_csrf_token)],
    body: Annotated[ProcessStartRequest, Depends(json_body(ProcessStartRequest))],
) -> ProcessStartResponse:
    """Start a previously created process configuration.

    ``payload.parameters`` cannot
    override ``operator_public_id`` or ``wallet_public_id`` at start
    time — those fields are pinned to whatever ``_enforce_strategy_scope``
    validated at create time. If the caller wants to switch wallets or
    operators they must update the persisted process configuration
    through the create / configure path so the scope check runs again.

    For strategy templates, this handler ALSO re-runs
    ``_enforce_strategy_scope`` against the persisted parameters before
    starting the process, so a strategy whose grant has been revoked
    between create-time and start-time fails closed instead of running
    on a wallet the caller no longer controls.
    """
    _reject_executor_template_start(name)
    payload = body.payload
    overrides = payload.parameters or {}
    classification, raw_params = await _classify_process_for_start(repo, factory, name)
    treat_as_strategy = _classification_treats_as_strategy(classification)
    enforce_permission(
        user,
        Permission.START_STRATEGIES if treat_as_strategy else Permission.MANAGE_PROCESSES,
    )
    _reject_strategy_start_parameter_overrides(treat_as_strategy, overrides)
    _reject_start_scope_overrides(overrides)
    launch_parameters = await _resolve_start_launch_parameters(
        repo,
        user,
        payload.parameters,
        classification,
        raw_params,
    )
    try:
        setting_version_id = (
            classification.setting_version_id if classification is not None else None
        )
        if setting_version_id is None:
            result = await factory.start_process_by_name(
                name=name,
                mode=payload.mode,
                parameters=launch_parameters,
            )
        else:
            result = await factory.start_process_by_name(
                name=name,
                mode=payload.mode,
                parameters=launch_parameters,
                expected_setting_version_id=setting_version_id,
            )
    except ProcessConfigVersionConflictError as exc:
        _raise_config_version_http_conflict(exc)
    sid, seq, pid, ts = _mint_provenance(http_request)
    data = ProcessStartData(
        session_id=sid,
        sequence_id=seq,
        public_id=str(uuid7()),
        timestamp=ts,
        status=result.status,
        name=name,
        process_public_id=result.public_id,
        message=result.message,
    )
    return ProcessStartResponse(
        session_id=sid,
        sequence_id=seq,
        public_id=pid,
        timestamp=ts,
        payload=data,
    )


@router.post("/{name}/stop")
async def stop_process(
    request: Request,
    name: str,
    factory: Annotated[ProcessLauncherService, Depends(get_process_factory)],
    user: Annotated[
        AuthPrincipal,
        Depends(
            require_any_permission(
                Permission.STOP_STRATEGIES,
                Permission.MANAGE_PROCESSES,
            )
        ),
    ],
    repo: Annotated[Repository, Depends(get_repository_for_processes)],
    _csrf: Annotated[None, Depends(validate_csrf_token)],
) -> ProcessStopResponse:
    """Stop a process after capability and persisted target-ownership checks.

    A strategy requires STOP_STRATEGIES plus membership in its persisted desk;
    a non-global caller cannot stop a live-only strategy whose ownership cannot
    be proven from configuration. Core infrastructure is not desk-bound and
    retains the MANAGE_PROCESSES contract.
    """
    try:
        target = await _resolve_process_target_for_stop(factory, repo, name)
    except StrategyScopeError as exc:
        raise HTTPException(status_code=400, detail=exc.detail) from exc
    enforce_permission(
        user,
        (
            Permission.STOP_STRATEGIES
            if target.role is ProcessRoleEnum.STRATEGY
            else Permission.MANAGE_PROCESSES
        ),
    )
    if target.role is ProcessRoleEnum.STRATEGY:
        await _enforce_strategy_stop_ownership(target, user, repo, name)
    try:
        if target.expected_run_public_id is None:
            result = await factory.stop_process_by_name(name)
        else:
            result = await factory.stop_process_by_name(
                name,
                expected_run_public_id=target.expected_run_public_id,
            )
    except ProcessRunVersionConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    sid, seq, pid, ts = _mint_provenance(request)
    data = ProcessStopData(
        session_id=sid,
        sequence_id=seq,
        public_id=str(uuid7()),
        timestamp=ts,
        status=result.status,
        name=name,
        message=result.message,
    )
    return ProcessStopResponse(
        session_id=sid,
        sequence_id=seq,
        public_id=pid,
        timestamp=ts,
        payload=data,
    )


def _enforce_desired_state_permission(
    config: ProcessConfigModel,
    action: ProcessDesiredStateAction,
    principal: AuthPrincipal,
) -> bool:
    """Enforce the action-specific permission and return strategy classification."""
    is_strategy = config.role is ProcessRoleEnum.STRATEGY
    if not is_strategy:
        enforce_permission(principal, Permission.MANAGE_PROCESSES)
        return False
    if action == "enable":
        enforce_permission(principal, Permission.START_STRATEGIES)
    elif action == "disable":
        enforce_permission(principal, Permission.STOP_STRATEGIES)
    else:
        enforce_permissions(
            principal,
            Permission.START_STRATEGIES,
            Permission.STOP_STRATEGIES,
        )
    return True


async def _desired_state_values(
    config: ProcessConfigModel,
    action: ProcessDesiredStateAction,
    restart_nonce: str | None,
) -> tuple[bool | None, str | None]:
    """Resolve the persisted enabled flag and restart generation."""
    if action == "enable":
        return True, None
    if action == "disable":
        return False, None
    if not config.enabled:
        raise HTTPException(
            status_code=409,
            detail=f"Process '{config.name}' is disabled; enable it before requesting a restart",
        )
    if not restart_nonce:
        raise HTTPException(
            status_code=422,
            detail="A restart action requires a client-minted restart_nonce",
        )
    return None, restart_nonce


@router.patch(
    "/{name}/desired-state",
    openapi_extra=openapi_schema(ProcessDesiredStateRequest),
    responses=_PROCESS_DESIRED_STATE_RESPONSES,
)
async def set_process_desired_state(
    http_request: Request,
    name: str,
    factory: Annotated[ProcessLauncherService, Depends(get_process_factory)],
    cache: Annotated[RemoteSummaryCache | None, Depends(get_remote_summary_cache)],
    registry: Annotated[ProcessCommandAckRegistry | None, Depends(get_command_ack_registry)],
    repo: Annotated[Repository, Depends(get_repository_for_processes)],
    principal: Annotated[
        AuthPrincipal,
        Depends(
            require_any_permission(
                Permission.START_STRATEGIES,
                Permission.STOP_STRATEGIES,
                Permission.MANAGE_PROCESSES,
            )
        ),
    ],
    _csrf: Annotated[None, Depends(validate_csrf_token)],
    body: Annotated[ProcessDesiredStateRequest, Depends(json_body(ProcessDesiredStateRequest))],
) -> ProcessDesiredStateResponse:
    """Set a process's persistent desired state: enable, disable, or restart.

    This mutates the DB desired-state (``enabled`` / a ``restart_nonce``) of
    the ``process_<name>`` config — the source of truth — and NEVER starts or
    stops anything locally, so it is safe for a process owned by a different
    container. The owning coordinator's reconcile loop converges the actual
    running state to what is written here. Strategy actions require their
    corresponding START_STRATEGIES / STOP_STRATEGIES capabilities; generic
    process actions require MANAGE_PROCESSES. CSRF is always enforced.

    Targets that have no controllable desired-state row are rejected: a
    per-wallet executor instance has no ``process_<name>`` Setting (404), and
    a bare executor template is config-only and never runnable (422). A
    ``restart`` requires the process to be enabled (409) and a client-minted
    ``restart_nonce`` (422) so a retried request cannot double-bounce.
    Every strategy action first proves ownership of the persisted target desk.
    Enable and restart additionally re-run the full operator/wallet/grant scope
    check before the write. Disable intentionally requires desk ownership only,
    so revoking a wallet grant cannot strand an unsafe strategy in enabled
    state. Non-strategy infrastructure remains governed solely by
    MANAGE_PROCESSES and is not desk-bound.

    Args:
        http_request: FastAPI request (provenance).
        name: Process name to control.
        factory: Process launcher service (desired-state write + ownership).
        cache: Cross-coordinator summary cache (owning-coordinator lookup).
        registry: Command-ack registry for the sub-second nudge/await (``None``
            when unwired — the PATCH then falls back to reconcile-pending).
        repo: Repository for the strategy scope check.
        principal: Authenticated caller (recorded as the editor).
        _csrf: CSRF guard (Bearer callers bypass).
        body: The desired-state action.

    Returns:
        The applied action with the owning coordinator and whether it is
        managed remotely.

    Raises:
        HTTPException: 404 (instance / unknown), 422 (template / missing
            nonce), 409 (restart of a disabled process), 403/400 (strategy
            scope).
    """
    action = body.payload.action
    if is_executor_instance(name):
        raise HTTPException(
            status_code=404,
            detail=f"'{name}' is a per-wallet executor instance with no desired-state config",
        )
    _reject_executor_template_start(name)
    configs = await factory.get_process_configs()
    config = next((candidate for candidate in configs if candidate.name == name), None)
    if config is None:
        raise HTTPException(status_code=404, detail=f"Process '{name}' is not configured")
    is_strategy = _enforce_desired_state_permission(config, action, principal)
    if is_strategy:
        await _enforce_strategy_target_ownership(config, principal, repo)
        if action in {"enable", "restart"}:
            await _enforce_strategy_scope(
                dict(config.parameters),
                config.role,
                principal,
                repo,
                config.template or name,
            )
    enabled, restart_nonce = await _desired_state_values(
        config,
        action,
        body.payload.restart_nonce,
    )
    try:
        await factory.update_process_config(
            name=name,
            expected_setting_version_id=_setting_version_or_conflict(config),
            enabled=enabled,
            restart_nonce=restart_nonce,
            updated_by=principal.username,
            is_strategy=is_strategy,
        )
    except ProcessConfigVersionConflictError as exc:
        _raise_config_version_http_conflict(exc)
    _, coordinator, managed_remotely = _resolve_ownership(
        factory, cache, config, local_running=name in factory.started_processes
    )
    message = await _nudge_owner_and_describe(
        registry,
        factory,
        coordinator=coordinator,
        managed_remotely=managed_remotely,
        name=name,
        action=action,
        issued_by=principal.username,
    )
    sid, seq, pid, ts = _mint_provenance(http_request)
    data = ProcessDesiredStateData(
        session_id=sid,
        sequence_id=seq,
        public_id=str(uuid7()),
        timestamp=ts,
        name=name,
        action=action,
        coordinator=coordinator,
        managed_remotely=managed_remotely,
        message=message,
    )
    return ProcessDesiredStateResponse(
        session_id=sid,
        sequence_id=seq,
        public_id=pid,
        timestamp=ts,
        payload=data,
    )


def _reject_undeclared_reference_params(
    submitted: dict[str, str], registry_name: str | None, name: str
) -> None:
    """Reject reference-identity keys the target strategy does not declare.

    The scope editor may only set a strategy's DECLARED reference-identity
    params (e.g. ``ai_review_user_public_id``); it is NOT a general parameters
    editor. Whitelisting the submitted keys against the registry's declared set
    stops a CONFIGURE_STRATEGIES caller from reaching non-scope runtime knobs
    (thresholds, sizing, deadlines) under ``parameters.params`` through the
    audited "scope" endpoint.

    Args:
        submitted: The caller's ``reference_identity_params`` mapping.
        registry_name: The strategy's registry name (``template or name``)
            used to resolve its declared reference identities.
        name: Process name, for the error detail.

    Raises:
        HTTPException: 400 listing every submitted key the strategy does not
            declare as a reference identity.
    """
    allowed = reference_identity_params_for_registry_name(registry_name)
    undeclared = sorted(key for key in submitted if key not in allowed)
    if undeclared:
        raise HTTPException(
            status_code=400,
            detail=(
                f"Process '{name}' does not declare reference-identity "
                f"param(s): {', '.join(undeclared)}"
            ),
        )


@router.patch(
    "/{name}/config",
    openapi_extra=openapi_schema(ProcessConfigScopeRequest),
    responses=_PROCESS_DESIRED_STATE_RESPONSES,
)
async def update_process_scope_config(
    http_request: Request,
    name: str,
    factory: Annotated[ProcessLauncherService, Depends(get_process_factory)],
    repo: Annotated[Repository, Depends(get_repository_for_processes)],
    principal: Annotated[
        AuthPrincipal,
        Depends(require_permission(Permission.CONFIGURE_STRATEGIES)),
    ],
    _csrf: Annotated[None, Depends(validate_csrf_token)],
    body: Annotated[ProcessConfigScopeRequest, Depends(json_body(ProcessConfigScopeRequest))],
) -> ProcessConfigScopeResponse:
    """Retarget an existing STRATEGY config's scope (operator / wallet / reviewer).

    Replaces the scope-bearing parameters of the ``process_<name>`` config so an
    operator can retarget a strategy WITHOUT hand-editing the config JSON. The
    endpoint does NOT restart the process — the change applies on the next
    (re)start — but it FULLY enforces the caller's authorization AT EDIT TIME.
    Gated by CONFIGURE_STRATEGIES + CSRF.

    Enforcement, all fail-closed against the CALLER's principal:
    - Only STRATEGY-role configs are editable (executor instance 404, unknown
      404, non-strategy 400).
    - The existing target's persisted operator is checked first, so membership
      in a new desk cannot be used to seize and retarget another desk's config.
    - ``reference_identity_params`` keys are whitelisted against the strategy's
      DECLARED reference identities (400 on an undeclared key) so the endpoint
      cannot reach arbitrary runtime params.
    - The merged parameters are run through :func:`_enforce_strategy_scope`
      (operator membership, wallet grant, output coverage); a non-member
      operator or ungranted wallet raises 403/400. Existing persisted
      ``label:`` references resolve through the active catalogue and remain
      subject to the same old-target and new-target desk checks.

    Args:
        http_request: FastAPI request (provenance).
        name: Strategy process name whose scope to edit.
        factory: Process launcher service (config read + bitemporal write).
        repo: Repository for the operator/wallet/grant scope check.
        principal: Authenticated caller (recorded as the editor).
        _csrf: CSRF guard (Bearer callers bypass).
        body: The new scope (operator / wallet / reference-identity params);
            each field is optional — omitted fields are left unchanged.

    Returns:
        :class:`ProcessConfigScopeResponse` echoing the persisted parameters
        subtree with ``restart_required=True``.

    Raises:
        HTTPException: 404 (executor instance / unknown / not configured),
            400 (not a strategy / undeclared reference param / wallet
            resolution), 403 (operator not a member / missing grant /
            output not covered).
    """
    if is_executor_instance(name):
        raise HTTPException(
            status_code=404,
            detail=f"'{name}' is a per-wallet executor instance with no editable config",
        )
    _reject_executor_template_start(name)
    configs = await factory.get_process_configs()
    config = next((candidate for candidate in configs if candidate.name == name), None)
    if config is None:
        raise HTTPException(status_code=404, detail=f"Process '{name}' is not configured")
    if config.role is not ProcessRoleEnum.STRATEGY:
        raise HTTPException(
            status_code=400,
            detail=f"Process '{name}' is not a strategy; only strategy scope is editable",
        )
    enforce_permission(principal, Permission.CONFIGURE_STRATEGIES)
    await _enforce_strategy_target_ownership(config, principal, repo)
    scope = body.payload
    new_parameters: dict[str, object] = dict(config.parameters)
    if scope.operator_public_id is not None:
        new_parameters["operator_public_id"] = scope.operator_public_id
    if scope.wallet_public_id is not None:
        new_parameters["wallet_public_id"] = scope.wallet_public_id
    if scope.reference_identity_params is not None:
        _reject_undeclared_reference_params(
            scope.reference_identity_params, config.template or name, name
        )
        existing_nested = new_parameters.get("params")
        nested: dict[str, object] = (
            dict(existing_nested) if isinstance(existing_nested, dict) else {}
        )
        nested.update(scope.reference_identity_params)
        new_parameters["params"] = nested
    validated_parameters = dict(new_parameters)
    await _enforce_strategy_scope(
        validated_parameters,
        config.role,
        principal,
        repo,
        config.template or name,
    )
    for field in ("operator_public_id", "wallet_public_id"):
        current_value = new_parameters.get(field)
        if not isinstance(current_value, str) or not current_value.strip():
            new_parameters[field] = validated_parameters[field]
    try:
        persisted = await factory.update_process_config_parameters(
            name=name,
            expected_setting_version_id=_setting_version_or_conflict(config),
            parameters=new_parameters,
            updated_by=principal.username,
        )
    except ProcessConfigVersionConflictError as exc:
        _raise_config_version_http_conflict(exc)
    sid, seq, pid, ts = _mint_provenance(http_request)
    data = ProcessConfigScopeData(
        session_id=sid,
        sequence_id=seq,
        public_id=str(uuid7()),
        timestamp=ts,
        name=name,
        parameters=cast(JsonObject, persisted),
        restart_required=True,
    )
    return ProcessConfigScopeResponse(
        session_id=sid,
        sequence_id=seq,
        public_id=pid,
        timestamp=ts,
        payload=data,
    )


@router.get("/runs")
async def list_process_runs(
    request: Request,
    factory: Annotated[ProcessLauncherService, Depends(get_process_factory)],
    _user: Annotated[AuthPrincipal, Depends(require_permission(Permission.READ_PROCESSES))],
    limit: int = 50,
    name: str | None = None,
) -> ProcessRunsResponse:
    """List core runs globally and strategy runs belonging to the caller's desks."""
    strategy_operator_public_ids = (
        None if _has_global_desk_scope(_user) else _user.operator_public_ids
    )
    runs_data = await factory.get_recent_runs(
        strategy_operator_public_ids=strategy_operator_public_ids,
        limit=limit,
        name=name,
    )
    visible_runs = [run for run in runs_data if _process_run_visible_to_principal(run, _user)]
    runs = [ProcessRun.model_validate(_process_run_response_payload(run)) for run in visible_runs]
    sid, seq, pid, ts = _mint_provenance(request)
    return ProcessRunsResponse(
        session_id=sid,
        sequence_id=seq,
        public_id=pid,
        timestamp=ts,
        payload=runs,
        count=len(runs),
    )
