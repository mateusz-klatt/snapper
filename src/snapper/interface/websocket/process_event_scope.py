"""Desk-scoped projection for process and strategy WebSocket events."""

import json
import logging
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import cast

from pydantic import ValidationError
from sqlalchemy import select

from snapper.application.process_manager.strategy_scope import StrategyScopeError
from snapper.application.process_manager.strategy_scope import classify_strategy_process
from snapper.application.process_manager.strategy_scope import parse_persisted_process_role
from snapper.application.process_manager.strategy_scope import resolve_process_role_evidence
from snapper.application.process_manager.strategy_scope import resolve_strategy_operator_public_id
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.permissions import has_effective_permission
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.config.settings import AppSettings
from snapper.core.json_types import JsonValue
from snapper.core.types import ProcessRoleEnum
from snapper.data.models import ProcessRun
from snapper.data.models import Setting
from snapper.data.repository import get_repository
from snapper.data.repository import where_active
from snapper.messaging.schemas.data import ProcessConfiguredEventData
from snapper.messaging.schemas.data import ProcessRunEventData
from snapper.messaging.schemas.data import ProcessSummaryEventData
from snapper.messaging.schemas.data import StrategyListEventData

logger = logging.getLogger(__name__)

PROCESS_SUMMARY_TOPIC_PREFIX = "processes.events.summary."
PROCESS_CONFIGURED_TOPIC_PREFIX = "processes.events.configured."
PROCESS_RUN_TOPIC_PREFIX = "processes.events.runs."
STRATEGY_LIST_TOPIC_PREFIX = "strategies.events.list."

type DeskScopedProcessEvent = (
    ProcessSummaryEventData
    | ProcessConfiguredEventData
    | ProcessRunEventData
    | StrategyListEventData
)


@dataclass(frozen=True)
class ProcessEventVisibility:
    """Immutable desk evidence used to decide one process identity."""

    role: ProcessRoleEnum | None
    operator_public_id: str | None


@dataclass(frozen=True)
class DeskScopedProcessEventFrame:
    """Validated public event plus server-only scope evidence."""

    raw_message: str
    event: DeskScopedProcessEvent
    summary_visibility: Mapping[str, ProcessEventVisibility]
    summary_evidence_complete: bool
    run_visibility: ProcessEventVisibility | None


def is_desk_scoped_process_event_topic(topic: str) -> bool:
    """Return whether ``topic`` belongs to a desk-scoped event family.

    Args:
        topic: Subscription or received topic to classify.

    Returns:
        True for the four protected process and strategy event families.
    """
    return topic.startswith(
        (
            PROCESS_SUMMARY_TOPIC_PREFIX,
            PROCESS_CONFIGURED_TOPIC_PREFIX,
            PROCESS_RUN_TOPIC_PREFIX,
            STRATEGY_LIST_TOPIC_PREFIX,
        )
    )


def _parse_event(received_topic: str, raw_message: str) -> DeskScopedProcessEvent | None:
    """Strictly parse the schema selected by the received topic."""
    try:
        if received_topic.startswith(PROCESS_SUMMARY_TOPIC_PREFIX):
            summary_event = ProcessSummaryEventData.model_validate_json(raw_message)
            if (
                received_topic != f"{PROCESS_SUMMARY_TOPIC_PREFIX}{summary_event.coordinator}"
                or not _payload_topic_matches(summary_event.topic, received_topic)
            ):
                return None
            return summary_event
        if received_topic.startswith(PROCESS_CONFIGURED_TOPIC_PREFIX):
            configured_event = ProcessConfiguredEventData.model_validate_json(raw_message)
            if not _payload_topic_matches(configured_event.topic, received_topic):
                return None
            return configured_event
        if received_topic.startswith(PROCESS_RUN_TOPIC_PREFIX):
            run_event = ProcessRunEventData.model_validate_json(raw_message)
            if (
                received_topic != f"{PROCESS_RUN_TOPIC_PREFIX}{run_event.process_name}"
                or not _payload_topic_matches(run_event.topic, received_topic)
            ):
                return None
            return run_event
        if received_topic.startswith(STRATEGY_LIST_TOPIC_PREFIX):
            strategy_event = StrategyListEventData.model_validate_json(raw_message)
            if not _payload_topic_matches(strategy_event.topic, received_topic):
                return None
            return strategy_event
    except ValidationError:
        return None
    return None


def _payload_topic_matches(payload_topic: str | None, received_topic: str) -> bool:
    """Accept exact topic provenance plus legacy frames that omit it."""
    return payload_topic is None or payload_topic == received_topic


def _group_summary_wire_roles(
    event: ProcessSummaryEventData,
) -> dict[str, tuple[object, ...]]:
    """Keep every wire-role signal for each process name."""
    grouped: dict[str, list[object]] = {}
    for item in event.processes:
        grouped.setdefault(item.name, []).append(item.role)
    return {name: tuple(raw_roles) for name, raw_roles in grouped.items()}


def _runtime_summary_visibility(
    wire_roles: Mapping[str, tuple[object, ...]],
) -> dict[str, ProcessEventVisibility]:
    """Resolve runtime-only role evidence without last-write-wins downgrades."""
    visibility: dict[str, ProcessEventVisibility] = {}
    for name, raw_roles in wire_roles.items():
        try:
            role = resolve_process_role_evidence(
                raw_roles,
                invalid_detail="invalid process summary role",
                ambiguous_detail="ambiguous process summary role",
            )
        except StrategyScopeError:
            role = None
        visibility[name] = ProcessEventVisibility(role, None)
    return visibility


async def _setting_visibility(
    setting: Setting,
    *,
    process_name: str,
    wire_roles: tuple[object, ...],
    repository_url: str,
    as_of: datetime,
) -> ProcessEventVisibility:
    """Resolve one persisted setting to its role and concrete desk owner."""
    try:
        raw_config = cast(JsonValue, json.loads(setting.value))
    except json.JSONDecodeError:
        return ProcessEventVisibility(None, None)
    if not isinstance(raw_config, dict):
        return ProcessEventVisibility(None, None)
    raw_template = raw_config.get("template")
    registry_name = raw_template if isinstance(raw_template, str) and raw_template else process_name
    try:
        classification = classify_strategy_process(
            raw_role=raw_config.get("role"),
            class_path=raw_config.get("class") or raw_config.get("class_path"),
            raw_parameters=raw_config.get("parameters"),
            registry_name=registry_name,
            process_name=process_name,
            template=raw_template,
        )
        role = resolve_process_role_evidence(
            (*wire_roles, classification.effective_role),
            invalid_detail="invalid process summary role",
            ambiguous_detail="ambiguous process summary role",
        )
    except StrategyScopeError:
        return ProcessEventVisibility(None, None)
    if role is not ProcessRoleEnum.STRATEGY:
        return ProcessEventVisibility(role, None)
    parameters = classification.parameters
    if parameters is None and classification.effective_role is not ProcessRoleEnum.STRATEGY:
        raw_parameters = raw_config.get("parameters")
        parameters = (
            cast(dict[str, object], raw_parameters) if isinstance(raw_parameters, dict) else None
        )
    if parameters is None:
        return ProcessEventVisibility(ProcessRoleEnum.STRATEGY, None)
    repository = get_repository(repository_url)
    try:
        operator_public_id = await resolve_strategy_operator_public_id(
            repository,
            parameters,
            None,
            as_of=as_of,
        )
    except StrategyScopeError:
        operator_public_id = ""
    return ProcessEventVisibility(
        ProcessRoleEnum.STRATEGY,
        operator_public_id or None,
    )


async def _load_summary_visibility(
    settings: AppSettings,
    event: ProcessSummaryEventData,
) -> tuple[Mapping[str, ProcessEventVisibility], bool]:
    """Load point-in-time role and owner evidence for a summary event."""
    wire_roles = _group_summary_wire_roles(event)
    fallback = _runtime_summary_visibility(wire_roles)
    if not fallback:
        return fallback, True
    keys = tuple(f"process_{name}" for name in fallback)
    try:
        repository = get_repository(settings.db_url)
        async with repository.session() as session:
            result = await session.execute(
                select(Setting).where(
                    Setting.key.in_(keys),
                    *where_active(Setting, event.snapshot_at),
                )
            )
            rows = result.scalars().all()
    except Exception:
        logger.exception("Failed to load process-summary desk evidence")
        return {}, False
    visibility = dict(fallback)
    try:
        for setting in rows:
            process_name = setting.key.removeprefix("process_")
            visibility[process_name] = await _setting_visibility(
                setting,
                process_name=process_name,
                wire_roles=wire_roles.get(process_name, ()),
                repository_url=settings.db_url,
                as_of=event.snapshot_at,
            )
    except Exception:
        logger.exception("Failed to resolve process-summary desk evidence")
        return {}, False
    return visibility, True


async def _load_run_visibility(
    settings: AppSettings,
    event: ProcessRunEventData,
) -> ProcessEventVisibility | None:
    """Load immutable role and operator provenance for one run id."""
    try:
        repository = get_repository(settings.db_url)
        async with repository.session() as session:
            result = await session.execute(
                select(ProcessRun).where(
                    ProcessRun.public_id == event.run_id,
                    *where_active(ProcessRun, event.timestamp),
                )
            )
            run = result.scalar_one_or_none()
    except Exception:
        logger.exception("Failed to load process-run desk evidence")
        return None
    if run is None or run.process_name != event.process_name:
        return None
    return ProcessEventVisibility(
        role=parse_persisted_process_role(run.role),
        operator_public_id=run.operator_public_id,
    )


async def load_desk_scoped_process_event_frame(
    settings: AppSettings,
    received_topic: str,
    raw_message: str,
) -> DeskScopedProcessEventFrame | None:
    """Validate an event and attach server-only desk evidence once per frame.

    Args:
        settings: Application settings carrying the repository URL.
        received_topic: Exact topic delivered by the ZMQ frame.
        raw_message: Original public JSON payload.

    Returns:
        A validated frame with server-only scope evidence, or None when the
        topic and payload do not form a valid protected event.
    """
    event = _parse_event(received_topic, raw_message)
    if event is None:
        return None
    summary_visibility: Mapping[str, ProcessEventVisibility] = {}
    summary_evidence_complete = True
    run_visibility: ProcessEventVisibility | None = None
    if isinstance(event, ProcessSummaryEventData):
        summary_visibility, summary_evidence_complete = await _load_summary_visibility(
            settings,
            event,
        )
    elif isinstance(event, ProcessRunEventData):
        run_visibility = await _load_run_visibility(settings, event)
    return DeskScopedProcessEventFrame(
        raw_message=raw_message,
        event=event,
        summary_visibility=summary_visibility,
        summary_evidence_complete=summary_evidence_complete,
        run_visibility=run_visibility,
    )


def _has_global_operator_scope(principal: AuthPrincipal) -> bool:
    """Return whether a principal retains effective global desk authority."""
    return has_effective_permission(
        principal.role,
        principal.permissions,
        principal.permission_scope_version,
        Permission.IMPERSONATE_OPERATOR,
    )


def _visibility_allows(
    visibility: ProcessEventVisibility | None,
    principal: AuthPrincipal,
) -> bool:
    """Apply core-global and strategy-owner visibility semantics."""
    if visibility is None or visibility.role is None:
        return False
    if visibility.role is not ProcessRoleEnum.STRATEGY:
        return True
    return bool(
        visibility.operator_public_id
        and visibility.operator_public_id in principal.operator_public_ids
    )


def render_desk_scoped_process_event(
    frame: DeskScopedProcessEventFrame,
    principal: AuthPrincipal | None,
) -> str | None:
    """Return the exact public-schema projection allowed for one socket.

    Args:
        frame: Validated event and server-only scope evidence.
        principal: Principal currently authenticated on the destination socket.

    Returns:
        Public-schema JSON allowed for the principal, or None when the event
        must be dropped for that destination.
    """
    if principal is None:
        return None
    if _has_global_operator_scope(principal):
        return frame.raw_message
    event = frame.event
    if isinstance(event, ProcessSummaryEventData):
        processes = (
            [
                item
                for item in event.processes
                if _visibility_allows(frame.summary_visibility.get(item.name), principal)
            ]
            if frame.summary_evidence_complete
            else []
        )
        return event.model_copy(update={"processes": processes}).model_dump_json()
    if isinstance(event, ProcessConfiguredEventData):
        return event.model_copy(update={"process_names": []}).model_dump_json()
    if isinstance(event, StrategyListEventData):
        return event.model_copy(update={"strategy_classes": []}).model_dump_json()
    if isinstance(event, ProcessRunEventData) and _visibility_allows(
        frame.run_visibility,
        principal,
    ):
        return frame.raw_message
    return None


__all__ = [
    "DeskScopedProcessEventFrame",
    "ProcessEventVisibility",
    "is_desk_scoped_process_event_topic",
    "load_desk_scoped_process_event_frame",
    "render_desk_scoped_process_event",
]
