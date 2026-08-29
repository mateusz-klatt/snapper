"""Process launcher service module.

This module provides the main process lifecycle management service.
It handles:
- Starting processes as threads or subprocesses
- Tracking process runs in database
- Monitoring and cleanup of completed processes
- Graceful shutdown of all processes

Configuration resolution is delegated to config_resolver module.
Registry synchronization is delegated to registry_syncer module.
Run record persistence is delegated to run_recorder module.
"""

import asyncio
import contextlib
import functools
import hashlib
import inspect
import json
import re
import time
import zlib
from collections.abc import Iterable
from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from enum import StrEnum
from typing import Any
from typing import Final
from typing import cast
from uuid import uuid7

import psutil
from loguru import logger
from sqlalchemy import select

from snapper.application.process_manager.config_resolver import VALID_PROCESS_MODES
from snapper.application.process_manager.config_resolver import build_process_config_from_dict
from snapper.application.process_manager.config_resolver import get_process_configs
from snapper.application.process_manager.config_resolver import import_process_class
from snapper.application.process_manager.config_resolver import resolve_lifecycle
from snapper.application.process_manager.config_resolver import resolve_mode
from snapper.application.process_manager.config_resolver import resolve_parameters_schema
from snapper.application.process_manager.config_resolver import resolve_process_config_setting
from snapper.application.process_manager.config_resolver import resolve_restart_policy
from snapper.application.process_manager.config_resolver import resolve_role
from snapper.application.process_manager.config_resolver import resolve_tags
from snapper.application.process_manager.delegate_config_guard import (
    validate_delegate_config_references,
)
from snapper.application.process_manager.executor_naming import is_executor_instance
from snapper.application.process_manager.executor_naming import is_executor_runtime_class
from snapper.application.process_manager.executor_naming import is_executor_template
from snapper.application.process_manager.executor_naming import parse_executor_instance
from snapper.application.process_manager.executor_naming import uses_executor_template_runtime
from snapper.application.process_manager.executor_topology import ExecutorCredentialDisposition
from snapper.application.process_manager.executor_topology import ExecutorTopology
from snapper.application.process_manager.executor_topology import resolve_executor_topology
from snapper.application.process_manager.models import ProcessConfigModel
from snapper.application.process_manager.models import ProcessInstanceInfo
from snapper.application.process_manager.models import ProcessRegistryEntry
from snapper.application.process_manager.models import ProcessStartAttestation
from snapper.application.process_manager.models import ProcessStartResult
from snapper.application.process_manager.models import ProcessStatusResult
from snapper.application.process_manager.models import ProcessStopResult
from snapper.application.process_manager.models import RegisterableProcess
from snapper.application.process_manager.models import process_configuration_digest
from snapper.application.process_manager.registry import get_registered_processes
from snapper.application.process_manager.registry_syncer import ProcessRegistrySyncer
from snapper.application.process_manager.run_recorder import ProcessRunRecorder
from snapper.application.process_manager.spawner import ProcessSpawnerService
from snapper.application.process_manager.strategy_scope import StrategyProcessClassification
from snapper.application.process_manager.strategy_scope import StrategyProcessRegistryCatalog
from snapper.application.process_manager.strategy_scope import StrategyProcessRegistryContext
from snapper.application.process_manager.strategy_scope import StrategyScopeError
from snapper.application.process_manager.strategy_scope import (
    build_strategy_process_registry_catalog,
)
from snapper.application.process_manager.strategy_scope import classify_strategy_process
from snapper.application.process_manager.strategy_scope import (
    enforce_classified_strategy_scope_complete,
)
from snapper.application.services.market_persist_policy import MarketPersistPolicy
from snapper.config.settings import AppSettings
from snapper.core.json_types import JsonObject
from snapper.core.types import HealthStatus
from snapper.core.types import HealthStatusEnum
from snapper.core.types import ProcessAutostartProfileEnum
from snapper.core.types import ProcessLifecycleEnum
from snapper.core.types import ProcessMode
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRestartPolicyEnum
from snapper.core.types import ProcessRoleEnum
from snapper.core.types import ProcessRunStatusEnum
from snapper.core.types import StartProcessStatusEnum
from snapper.core.types import StopProcessStatusEnum
from snapper.core.wallet_resolution import WalletAmbiguousError
from snapper.core.wallet_resolution import WalletUnresolvedError
from snapper.core.wallet_short import compute_wallet_short
from snapper.data.models import Setting
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import get_repository
from snapper.data.repository import where_active_now
from snapper.data.repository_types import WalletCredentialRow
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.schemas.data import HeartbeatData
from snapper.messaging.schemas.data import ProcessConfiguredEventData
from snapper.messaging.schemas.data import ProcessRunEventData
from snapper.messaging.schemas.data import ProcessSummaryEventData
from snapper.messaging.schemas.data import ProcessSummaryItem
from snapper.messaging.schemas.data import StrategyListEventData
from snapper.messaging.topics.builders import heartbeat_topic

_PROCESSES_SUMMARY_STREAM = "processes.events.summary"
_PROCESSES_CONFIGURED_STREAM = "processes.events.configured"
_PROCESSES_RUNS_STREAM = "processes.events.runs"
_STRATEGIES_LIST_STREAM = "strategies.events.list"
_BROADCAST_FAILURE_TEMPLATE = "Failed to broadcast {}: {}"
_CORE_HEALTH_CACHE_TTL_S: Final[float] = 5.0
_MARKET_DATA_PUBLISHER_TAGS: Final[frozenset[str]] = frozenset({"market-data", "publisher"})
_DELEGATE_PROCESS_TAGS: Final[frozenset[str]] = frozenset({"delegate", "runner"})
_ZMQ_BROKER_TAGS: Final[frozenset[str]] = frozenset({"zmq", "broker"})

_RESTART_BASE_DELAY_S: Final[float] = 1.0
_RESTART_FACTOR: Final[float] = 2.0
_RESTART_MAX_DELAY_S: Final[float] = 60.0
_RESTART_JITTER_FRACTION: Final[float] = 0.25
_RESTART_HEALTHY_UPTIME_S: Final[float] = 120.0
_TOTAL_RESET_UPTIME_S: Final[float] = 1200.0
_MAX_RESTART_ATTEMPTS: Final[int] = 6

_PARK_REBURST_PERIOD_S: Final[float] = 3600.0
"""Pause between repeated park bursts while a name stays parked.

A one-shot burst could be lost forever: the notify sidecar holds its
3-consecutive window only in memory, so a restart that swallows even one
burst frame would silently drop the only page a parked executor ever
gets. Re-bursting hourly makes parked alerting level-triggered (it
survives sidecar restarts) while the rule's dedup caps pages at about
one per hour; an accepted parking stops the loop via the per-frame gate
and the unpark cancellation."""

_RECONCILE_START_FAILURE_BUDGET: Final[int] = 5
"""Consecutive failed reconcile-driven starts before a config is parked.

Damps the ~10s convergence churn of a permanently failing enabled
config: without a ceiling every reconcile tick spawns, fails, INSERTs
and finalizes a FAILED ``process_runs`` row and error-logs — forever
(``_handle_start_failure`` neither parks nor counts toward the watchdog
restart budget, because a reconcile start never reaches the watchdog's
completion path). Five attempts ≈ 50 s of retries, enough to ride out a
transient (DB blip, slow dependency) while bounding the damage of a
genuinely broken config to a handful of rows before the level-triggered
parked signal takes over."""

_RECONCILE_ONE_TIMEOUT_S: Final[float] = 120.0
"""Ceiling for converging ONE process inside a reconcile pass.

``reconcile_desired_state`` holds ``_reconcile_lock`` across the whole
pass, and the P2 nudge listener awaits the same lock — so a single
wedged ``instance.stop()`` (which has no timeout of its own) would
otherwise stall every future periodic tick AND every nudge on this
coordinator, silently disabling the control plane. ``asyncio.wait_for``
cancels the stuck convergence and the pass moves on; 120 s is far above
any healthy stop/start so a cancellation here always indicates a wedged
process, which the log line then surfaces."""

_REAP_PREDECESSOR_TIMEOUT_S: Final[float] = 10.0
"""Ceiling for reaping a live predecessor before starting a successor.

:meth:`start_process` refuses to register a successor while a live
predecessor instance still holds the per-name tracking slots — the
2026-07-08 zombie incident began exactly there: a second start
overwrote ``process_tasks[name]`` / ``started_processes[name]`` and
dropped the ONLY handles to a still-running strategy, leaving it
unreachable by every stop path. A predecessor that survives
cancellation for this long is wedged (a healthy strategy task unwinds
in milliseconds); the start then fails loudly instead of double-running
the name, and the retained handles keep the wedged instance stoppable."""

_FINALIZED_RUN_IDS_CAP: Final[int] = 512
"""Bound on the remembered finalized-run-id set.

The set exists to make run finalization idempotent across the two
finalizers (the by-name pop in :meth:`_finalize_process_run` and the
per-run :meth:`_finalize_superseded_run` used by stale completions), so
a superseded instance's late completion callback can never re-finalize
a row the stop path already closed and never emits a duplicate terminal
run event. Insertion-ordered eviction at this cap bounds memory for the
process's lifetime; 512 far exceeds any plausible number of in-flight
terminal races between restarts. Accepted residual: an id evicted past
the cap COULD be double-finalized if its completion callback were still
pending after 512 newer finalizations — that requires an event-loop
stall spanning hundreds of terminal transitions, and the worst case is
one duplicate terminal run event on an already-closed row, never a
tracking corruption."""

_PARK_HEARTBEAT_SPACING_S: Final[float] = 2.0
"""Spacing between synthetic park-heartbeat frames.

Must exceed the bridge-side 1s throttle on ``system.heartbeats.`` —
tighter spacing would drop frames 2-3 and the critical-system-error
rule's 3-consecutive gate would never trip for a parked executor."""

_EXECUTOR_INSTANCE_RE: Final[re.Pattern[str]] = re.compile(
    r"^executor_(?P<exchange>[a-z0-9_]+)_w(?P<wallet_short>[0-9a-f]+)$"
)
"""Per-wallet executor instance names as minted by spawn_per_wallet_executors."""
_MAX_TOTAL_FAILED_RESTARTS: Final[int] = 20


class _DesiredState(StrEnum):
    """Operator-intended state for a managed process.

    The watchdog reconciles the actual process state toward this
    single source of truth on every death. ``RUNNING`` means the
    process should be (re)spawned on an unexpected death per its
    restart policy; ``STOPPED`` means a deliberate stop owns the
    process and the watchdog must not respawn it.
    """

    RUNNING = "running"
    STOPPED = "stopped"


def _monotonic() -> float:
    """Return a monotonic clock reading for uptime/backoff accounting.

    A module-level indirection so tests can patch the clock and drive
    deterministic uptime/escalation scenarios without real sleeps.

    Returns:
        The current monotonic time in seconds.
    """
    return time.monotonic()


def _jitter(name: str, base: float) -> float:
    """Return an additive, per-name de-correlated jitter for a backoff.

    The jitter is ADDITIVE-only (never shrinks the base delay) and is
    de-correlated across process names via ``zlib.crc32`` so a fleet of
    publishers dying together does not stampede with identical backoffs.
    A given name always yields the same fraction, which keeps tests
    deterministic.

    Args:
        name: Process name driving the de-correlation.
        base: Base backoff delay the jitter is computed against.

    Returns:
        A non-negative jitter in ``[0, base * _RESTART_JITTER_FRACTION)``.
    """
    fraction = zlib.crc32(name.encode()) % 1000 / 1000.0
    return base * _RESTART_JITTER_FRACTION * fraction


def _compute_backoff_delay(name: str, attempts: int) -> float:
    """Return the backoff delay for the n-th consecutive restart attempt.

    Exponential backoff (``base * factor ** attempts``) capped at
    ``_RESTART_MAX_DELAY_S``, plus the additive per-name jitter so the
    final delay never drops below the capped exponential term.

    Args:
        name: Process name (drives the de-correlated jitter).
        attempts: Consecutive restart-triggering deaths so far.

    Returns:
        The backoff delay in seconds.
    """
    exponential = _RESTART_BASE_DELAY_S * _RESTART_FACTOR**attempts
    capped = min(exponential, _RESTART_MAX_DELAY_S)
    return capped + _jitter(name, capped)


def is_market_data_publisher(tags: Iterable[str]) -> bool:
    """Return whether a process's tags mark it as a market-data publisher.

    A market-data publisher carries BOTH the ``market-data`` and
    ``publisher`` tags (the venue tag, e.g. ``kraken_equities``, is
    additional). This is the predicate the ``feed``/``api`` autostart
    profiles split on so the ingest tier can run in its own container.

    Args:
        tags: The registered tags of a process.

    Returns:
        True when the tag set is a superset of ``market-data`` +
        ``publisher``, False otherwise.
    """
    return _MARKET_DATA_PUBLISHER_TAGS.issubset(set(tags))


def is_delegate_process(tags: Iterable[str]) -> bool:
    """Return whether tags identify a generic delegate runner workload.

    Args:
        tags: The registered tags of a process.

    Returns:
        True when both the ``delegate`` and ``runner`` tags are present.
    """
    return _DELEGATE_PROCESS_TAGS.issubset(set(tags))


def is_zmq_broker(tags: Iterable[str]) -> bool:
    """Return whether a process's tags mark it as the ZMQ broker.

    The broker registration carries BOTH the ``zmq`` and ``broker``
    tags (``messaging/infrastructure/broker.py``). This is the
    predicate the ``zmq_broker_embedded=False`` opt-out excludes from
    autostart so a dedicated broker container can own the bus without
    the backend starting a duplicate.

    Args:
        tags: The registered tags of a process.

    Returns:
        True when the tag set is a superset of ``zmq`` + ``broker``,
        False otherwise.
    """
    return _ZMQ_BROKER_TAGS.issubset(set(tags))


def _copy_process_config_with_mode(
    config: ProcessConfigModel, mode: ProcessMode
) -> ProcessConfigModel:
    """Return a process config copy with a different execution mode.

    Args:
        config: Process configuration to copy.
        mode: Execution mode for the returned configuration.

    Returns:
        ProcessConfigModel with all fields preserved except ``mode``.
    """
    return ProcessConfigModel(
        name=config.name,
        enabled=config.enabled,
        mode=mode,
        class_path=config.class_path,
        method=config.method,
        parameters=config.parameters,
        note=config.note,
        lifecycle=config.lifecycle,
        role=config.role,
        restart_policy=config.restart_policy,
        tags=config.tags,
        parameters_schema=config.parameters_schema,
        template=config.template,
        restart_nonce=config.restart_nonce,
        stop_only=config.stop_only,
    )


def _copy_process_config_with_parameters(
    config: ProcessConfigModel,
    parameters: JsonObject,
    *,
    role: ProcessRoleEnum | None = None,
) -> ProcessConfigModel:
    """Return a process config copy with parameters and an optional role.

    Args:
        config: Process configuration to copy.
        parameters: Constructor parameters for the returned configuration.
        role: Effective runtime role, or None to preserve the persisted role.

    Returns:
        ProcessConfigModel with parameters replaced and, when supplied, role.
    """
    return ProcessConfigModel(
        name=config.name,
        enabled=config.enabled,
        mode=config.mode,
        class_path=config.class_path,
        method=config.method,
        parameters=parameters,
        note=config.note,
        lifecycle=config.lifecycle,
        role=config.role if role is None else role,
        restart_policy=config.restart_policy,
        tags=config.tags,
        parameters_schema=config.parameters_schema,
        template=config.template,
        restart_nonce=config.restart_nonce,
        stop_only=config.stop_only,
    )


def _mark_process_config_stop_only(
    config: ProcessConfigModel,
    reason: str,
) -> ProcessConfigModel:
    """Retain a disabled forbidden row solely for reconcile stop convergence."""
    logger.warning(
        "Retaining disabled process config '{}' only for stop convergence: {}",
        config.name,
        reason,
    )
    return replace(config, stop_only=True)


def _normalize_executor_template_for_catalog(
    config: ProcessConfigModel,
    registry: Mapping[str, ProcessRegistryEntry],
) -> ProcessConfigModel:
    """Project a config-only executor template onto trusted catalogue metadata."""
    entry = registry.get(config.name)
    class_path = config.class_path
    method = config.method
    lifecycle = config.lifecycle
    role = config.role
    restart_policy = config.restart_policy
    tags = config.tags
    parameters_schema = config.parameters_schema
    if entry is not None:
        class_path = entry.class_path
        method = entry.method
        lifecycle = entry.lifecycle
        role = entry.role
        restart_policy = entry.restart_policy
        tags = entry.tags
        if not isinstance(config.parameters_schema, dict):
            parameters_schema = entry.parameters_schema
    elif not isinstance(config.parameters_schema, dict):
        parameters_schema = None
    note = config.note if isinstance(config.note, str) else None
    if not isinstance(config.parameters, dict):
        parameters: JsonObject = {}
    else:
        parameters = {
            key: value for key, value in config.parameters.items() if key != "wallet_public_id"
        }
    return replace(
        config,
        enabled=False,
        class_path=class_path,
        method=method,
        parameters=parameters,
        note=note,
        lifecycle=lifecycle,
        role=role,
        restart_policy=restart_policy,
        tags=tags,
        parameters_schema=parameters_schema,
    )


def _normalize_persisted_executor_boundary(
    config: ProcessConfigModel,
    registry: Mapping[str, ProcessRegistryEntry],
) -> ProcessConfigModel | None:
    """Return a safe catalogue row, or None for a forbidden enabled row."""
    if is_executor_instance(config.name):
        logger.error(
            "Ignoring persisted process config '{}': executor instance names are "
            "reserved for synthetic credential-backed processes",
            config.name,
        )
        return None
    if is_executor_template(config.name):
        return _normalize_executor_template_for_catalog(config, registry)
    if config.stop_only:
        return config
    reserved_template_clone = isinstance(config.template, str) and (
        is_executor_template(config.template) or is_executor_instance(config.template)
    )
    if reserved_template_clone:
        if config.enabled:
            logger.error(
                "Ignoring persisted process config '{}': executor template clones "
                "are reserved for synthetic credential-backed processes",
                config.name,
            )
            return None
        return _mark_process_config_stop_only(
            config,
            "its executor template source is reserved",
        )
    if not uses_executor_template_runtime(
        config.name,
        config.template,
        config.class_path,
        registry,
    ):
        return config
    if config.enabled:
        logger.error(
            "Ignoring persisted process config '{}': ordinary processes cannot "
            "resolve to a credential-backed executor runtime",
            config.name,
        )
        return None
    return _mark_process_config_stop_only(
        config,
        "ordinary processes cannot resolve to a credential-backed executor runtime",
    )


def _validate_startable_process_config(
    config: ProcessConfigModel,
    registry: Mapping[str, ProcessRegistryEntry],
) -> None:
    """Reject stop-only and mismatched executor identities before side effects."""
    if config.stop_only:
        raise ValueError(
            f"Process '{config.name}' has a damaged disabled configuration "
            "retained only for stop convergence"
        )
    if not isinstance(config.class_path, str) or not config.class_path.strip():
        raise ValueError(f"Process '{config.name}' class must be a non-blank string")
    if not isinstance(config.method, str) or not config.method.strip():
        raise ValueError(f"Process '{config.name}' method must be a non-blank string")
    if not isinstance(config.parameters, dict):
        raise ValueError(f"Process '{config.name}' parameters must be an object")
    if is_executor_template(config.name):
        raise ValueError(f"Process '{config.name}' is a config-only executor template")
    executor_runtime = uses_executor_template_runtime(
        config.name,
        config.template,
        config.class_path,
        registry,
    )
    if executor_runtime == is_executor_instance(config.name):
        return
    detail = (
        "cannot use a credential-backed executor runtime"
        if executor_runtime
        else "requires a credential-backed executor runtime"
    )
    raise ValueError(f"Process '{config.name}' {detail}")


def _classify_effective_process_config(
    config: ProcessConfigModel,
    registry_catalog: StrategyProcessRegistryCatalog | None = None,
) -> tuple[ProcessConfigModel, StrategyProcessClassification]:
    """Classify a config and normalize a trusted strategy role for runtime.

    Registry classification can strengthen a persisted non-strategy self-claim.
    Every launcher boundary must carry that effective role into ownership,
    runtime tracking, subprocess metadata, and lifecycle event selection.

    Args:
        config: Persisted or synthesized process configuration.
        registry_catalog: Optional loop-local immutable registry snapshot.

    Returns:
        Effective config plus the classification that produced it.

    Raises:
        StrategyScopeError: Runtime registry identities are inconsistent.
    """
    classification = classify_strategy_process(
        raw_role=config.role,
        class_path=config.class_path,
        raw_parameters=config.parameters,
        registry_context=StrategyProcessRegistryContext(
            registry_name=config.name,
            registry_fallback_name=config.template,
            registry_catalog=registry_catalog,
        ),
    )
    if not classification.treat_as_strategy or config.role is ProcessRoleEnum.STRATEGY:
        return config, classification
    return (
        _copy_process_config_with_parameters(
            config,
            config.parameters,
            role=ProcessRoleEnum.STRATEGY,
        ),
        classification,
    )


def _with_effective_process_role(
    config: ProcessConfigModel,
    registry_catalog: StrategyProcessRegistryCatalog | None = None,
) -> ProcessConfigModel:
    """Return a config with its trusted effective role normalized.

    Args:
        config: Persisted or synthesized process configuration.
        registry_catalog: Optional loop-local immutable registry snapshot.

    Returns:
        Original config or a STRATEGY-role copy.

    Raises:
        StrategyScopeError: Runtime registry identities are inconsistent.
    """
    effective_config, _classification = _classify_effective_process_config(
        config,
        registry_catalog,
    )
    return effective_config


def _with_effective_process_role_for_read(
    config: ProcessConfigModel,
    registry_catalog: StrategyProcessRegistryCatalog,
) -> ProcessConfigModel:
    """Project a conservative effective role for status-only surfaces.

    Runtime lifecycle paths reject conflicting identities. Read paths instead
    preserve visibility while projecting every independent strategy signal as
    STRATEGY, including one carried by a conflicting identity, so a malformed
    strategy row cannot masquerade as shared CORE infrastructure. A conflict
    containing only CORE signals remains shared CORE on the read projection.

    Args:
        config: Persisted or synthesized process configuration.
        registry_catalog: Immutable registry snapshot shared by the read.

    Returns:
        Original config or a conservative STRATEGY-role copy.
    """
    if is_executor_template(config.name) or is_executor_instance(config.name):
        return config
    try:
        effective_config, _classification = _classify_effective_process_config(
            config,
            registry_catalog,
        )
        return effective_config
    except StrategyScopeError:
        try:
            classification = classify_strategy_process(
                raw_role=config.role,
                class_path=config.class_path,
                raw_parameters=config.parameters,
                registry_context=StrategyProcessRegistryContext(
                    registry_name=config.name,
                    registry_fallback_name=config.template,
                    registry_catalog=registry_catalog,
                ),
                conservative_read_projection=True,
            )
        except StrategyScopeError:
            return config
        if not classification.treat_as_strategy or config.role is ProcessRoleEnum.STRATEGY:
            return config
        return _copy_process_config_with_parameters(
            config,
            config.parameters,
            role=ProcessRoleEnum.STRATEGY,
        )


def _process_start_attestation_matches(
    expected: ProcessStartAttestation,
    actual: ProcessStartAttestation,
) -> bool:
    """Return whether a launch reload matches its authorized snapshot.

    SQL-backed preflights carry an exact persisted-value digest. The limited
    identity comparison remains only for non-SQL catalogue fallbacks, which do
    not expose a serialized Setting row.
    """
    if expected.exists != actual.exists or expected.treat_as_strategy != actual.treat_as_strategy:
        return False
    if expected.configuration_digest is not None:
        return expected.configuration_digest == actual.configuration_digest
    return (
        expected.class_path == actual.class_path
        and expected.method == actual.method
        and expected.template == actual.template
    )


def _configuration_changed_result(name: str) -> ProcessStartResult:
    """Return the stable refusal for a stale authorized process snapshot."""
    return ProcessStartResult(
        status=StartProcessStatusEnum.ERROR,
        message=(
            f"Process '{name}' configuration changed after authorization; retry the start request"
        ),
    )


def _stopped_during_start_result(name: str) -> ProcessStartResult:
    """Return the stable refusal when a newer stop overtook a start."""
    return ProcessStartResult(
        status=StartProcessStatusEnum.ERROR,
        message=f"Process '{name}' was stopped during start",
    )


def _persisted_snapshot_changed(
    expected: ProcessStartAttestation | None,
    actual_digest: str,
) -> bool:
    """Return whether an exact SQL-backed preflight observed different bytes."""
    if expected is None:
        return False
    if not expected.exists:
        return True
    return (
        expected.configuration_digest is not None and expected.configuration_digest != actual_digest
    )


def _decode_process_config(
    name: str,
    serialized_config: str,
) -> dict[str, Any] | ProcessStartResult:
    """Decode one persisted process object into a controlled result."""
    try:
        decoded = json.loads(serialized_config)
    except json.JSONDecodeError:
        return ProcessStartResult(
            status=StartProcessStatusEnum.ERROR,
            message=f"Process '{name}' has invalid persisted configuration",
        )
    if not isinstance(decoded, dict):
        return ProcessStartResult(
            status=StartProcessStatusEnum.ERROR,
            message=f"Process '{name}' has invalid persisted configuration",
        )
    return cast(dict[str, Any], decoded)


def _build_persisted_source_for_manual_start(
    name: str,
    config_dict: dict[str, Any],
) -> ProcessConfigModel | ProcessStartResult:
    """Validate the raw persisted row before any runtime override is applied."""
    try:
        return build_process_config_from_dict(
            name,
            config_dict,
            get_registered_processes().get(name),
        )
    except (KeyError, TypeError, ValueError) as exc:
        if config_dict.get("enabled") is False:
            return ProcessStartResult(
                status=StartProcessStatusEnum.ERROR,
                message=(
                    f"Process '{name}' has a damaged disabled configuration "
                    "retained only for stop convergence"
                ),
            )
        return ProcessStartResult(
            status=StartProcessStatusEnum.ERROR,
            message=f"Process '{name}' has invalid persisted configuration: {exc}",
        )


class CoreProcessStartupError(RuntimeError):
    """Raised when one or more enabled CORE processes fail to start."""

    def __init__(self, failed_processes: list[str]) -> None:
        """Initialize with list of failed CORE process names."""
        self.failed_processes = failed_processes
        names = ", ".join(failed_processes)
        super().__init__(f"CORE process startup failed: {names}")


@dataclass
class _PerWalletSpawnOutcome:
    """Per-credential outcome from :meth:`_spawn_one_per_wallet_instance`.

    Carries the resolved instance metadata so the spawn-loop can
    decide whether a failure escalates to
    :class:`CoreProcessStartupError`. ``error=None`` means the spawn
    succeeded.
    """

    instance_name: str
    entry: ProcessRegistryEntry
    error: Exception | None


@dataclass
class _PerWalletStartTarget:
    """Resolved registry target for a per-wallet manual start."""

    exchange: str
    wallet_short: str
    template_name: str
    entry: ProcessRegistryEntry


@dataclass(frozen=True, slots=True)
class _PersistedRestartSource:
    """Persisted desired snapshot associated with a cached watchdog config."""

    configuration_digest: str | None
    effective_generation: str


@dataclass(frozen=True, slots=True)
class _PersistedProcessSnapshot:
    """Exact active Setting value and its normalized process projection."""

    serialized_value: str
    config: ProcessConfigModel | None


@dataclass(frozen=True, slots=True)
class _PersistedRestartRefresh:
    """Fresh ownership decision and launch input for one watchdog respawn."""

    launch_config: ProcessConfigModel
    persisted_config: ProcessConfigModel
    source: _PersistedRestartSource


class ProcessLauncherService:
    """Service for launching and managing application processes.

    Provides comprehensive process lifecycle management:
    - Starts processes based on priority order
    - Monitors process completion and handles failures
    - Coordinates graceful shutdown

    Delegates to specialized services:
    - ProcessRunRecorder for run record persistence
    - ProcessRegistrySyncer for registry-database synchronization
    - config_resolver module for configuration parsing

    Watchdog concurrency model (desired-state reconciler):
        Each managed process carries an explicit desired state
        (``RUNNING`` | ``STOPPED``) in :attr:`_desired_state` — the
        single source of truth. On every death the watchdog reconciles
        the actual state toward the desired one under a per-name
        ``asyncio.Lock`` obtained from :meth:`_restart_lock_for`.
        Single-loop asyncio makes a synchronous check-and-set atomic.

        NO-REENTRANCY RULE: lifecycle entrypoints and reconcile/watchdog
        transactions acquire ``_restart_lock_for`` before calling their
        lock-owned primitives. :meth:`start_process`,
        :meth:`_stop_process_by_name_locked`, and
        :meth:`_start_resolved_reconcile_locked` used INSIDE a locked region
        MUST NOT acquire it (the lock is not reentrant). The backoff
        ``asyncio.sleep`` in :meth:`_delayed_restart` stays OUTSIDE the
        lock so a stop can cancel it cleanly. No path acquires two
        different name-locks, so there is no cross-name deadlock.

    Attributes:
        settings: Application settings.
        started_processes: Dict of running process instances.
        process_tasks: Dict of asyncio tasks for async processes.
        process_lifecycles: Dict tracking lifecycle type per process.
        process_roles: Dict tracking role per process.
        active_runs: Dict mapping process name to public_id.
        spawner: ProcessSpawnerService for subprocess management.
        expected_terminations: Set of processes expected to stop.
    """

    def __init__(self, settings: AppSettings) -> None:
        """Initialize the launcher service.

        Args:
            settings: Application settings for database URL etc.
        """
        self.settings = settings
        self.started_processes: dict[str, RegisterableProcess] = {}
        self.process_tasks: dict[str, asyncio.Task[object]] = {}
        self.process_lifecycles: dict[str, ProcessLifecycleEnum] = {}
        self.process_roles: dict[str, ProcessRoleEnum] = {}
        self.instance_configs: dict[str, ProcessConfigModel] = {}
        self.active_runs: dict[str, str] = {}
        self.active_run_started_at: dict[str, datetime] = {}
        self.spawner = ProcessSpawnerService()
        self.expected_terminations: set[str] = set()
        self._feed_failed_publisher: str = ""
        self._feed_failure_event = asyncio.Event()
        self._desired_state: dict[str, _DesiredState] = {}
        self._restart_attempts: dict[str, int] = {}
        self._total_failed_restarts: dict[str, int] = {}
        self._restart_uptime_start: dict[str, float] = {}
        self._restart_configs: dict[str, ProcessConfigModel] = {}
        self._persisted_restart_sources: dict[str, _PersistedRestartSource] = {}
        self._restart_tasks: dict[str, asyncio.Task[None]] = {}
        self._restart_locks: dict[str, asyncio.Lock] = {}
        self._stop_request_generation: dict[str, int] = {}
        self._psutil_handles: dict[str, psutil.Process] = {}
        self._process_metrics: dict[str, tuple[int | None, float | None]] = {}
        self._run_recorder = ProcessRunRecorder(settings)
        self._registry_syncer = ProcessRegistrySyncer(settings)
        self._market_persist_policy: MarketPersistPolicy | None = None
        self._msg_publisher: MessagePublisher | None = None
        self._parked_processes: set[str] = set()
        self._park_heartbeat_tasks: dict[str, asyncio.Task[None]] = {}
        self._core_health_cache: tuple[float, HealthStatus] | None = None
        self._reconcile_lock = asyncio.Lock()
        self._last_applied_restart_nonce: dict[str, str] = {}
        self._reconcile_start_failures: dict[str, int] = {}
        self._reconcile_attempted_nonce: dict[str, str] = {}
        self._terminal_no_restart_generation: dict[str, str] = {}
        self._finalized_run_ids: dict[str, None] = {}
        self._launch_generation: dict[str, int] = {}
        self._launch_commit_generation: dict[str, int] = {}

    def set_msg_publisher(self, publisher: MessagePublisher | None) -> None:
        """Inject the bus publisher used for processes/strategies fanout.

        Mirrors :class:`ScopeGrantService.set_msg_publisher` exactly so
        the FastAPI lifespan can share the existing
        ``user_service_publisher`` socket — no second PUB socket is
        opened. Called once after launcher construction and BEFORE
        :meth:`start_all_processes` so autostart emits go out on the
        first start cycle.

        Args:
            publisher: Configured ``MessagePublisher`` or ``None`` to clear.
        """
        self._msg_publisher = publisher

    @property
    def message_publisher(self) -> MessagePublisher | None:
        """Return the wired bus publisher (``None`` until :meth:`set_msg_publisher`).

        Read at emit time by the control-plane command listener
        (:class:`ProcessCommandListener`) so it can publish a signed ack on the
        same shared socket the launcher uses for its snapshot fanout.

        Returns:
            The injected publisher, or ``None`` when none is wired.
        """
        return self._msg_publisher

    def coordinator_topic_slug(self) -> str:
        """Return a topic-safe slug for ``coordinator_instance_id``.

        Wraps the int ``coordinator_instance_id`` (zero-based, default ``0``)
        with a literal ``coord-`` prefix so the result satisfies the
        ``processes.events.*`` and ``strategies.events.list.*`` validator
        pattern ``[A-Za-z][A-Za-z0-9_-]*``. Without the prefix a bare
        ``"0"`` suffix fails the validator's leading-letter constraint
        and the emit-site send raises ``TopicValidationError``. Public so
        the REST ``/processes/summary`` handler can stamp the same node
        slug onto its response that the launcher emits on the bus.

        Returns:
            The ``coord-<id>`` slug for this node, safe as a topic suffix.
        """
        return f"coord-{self.settings.coordinator_instance_id}"

    def coordinator_label(self) -> str | None:
        """Return this node's human-readable container label, or ``None``.

        Derived from the autostart profile (``API`` -> "API", ``FEED`` ->
        "Feed", ``STRATEGY`` -> "Strategies"); ``None`` for the single-container
        ``ALL`` profile. Emitted alongside :meth:`coordinator_topic_slug` on the
        summary snapshot so cross-container consumers can render the friendly
        container name instead of the raw ``coord-<id>`` slug.

        Returns:
            The container label, or ``None`` for the ``ALL`` profile.
        """
        return self.settings.coordinator_label

    async def build_process_summary_items(self) -> list[ProcessSummaryItem]:
        """Compose a snapshot of every tracked process row.

        Joins persisted configs from :meth:`get_process_configs` (the
        source of truth for ``enabled``) with runtime per-wallet
        instances held in ``instance_configs``. The result is the
        launcher's authoritative "what exists right now" view —
        consumers invalidate their cache against this signal and
        re-fetch via REST for full detail. Public because the REST
        ``/processes/summary`` handler reuses it to surface this node's
        per-process RSS/CPU rows in its response payload.

        Returns:
            Per-process status rows joining persisted configs with runtime
            per-wallet instances, each carrying any sampled RSS/CPU.
        """
        configs = await self.get_process_configs()
        registry_catalog = build_strategy_process_registry_catalog()
        items: list[ProcessSummaryItem] = []
        seen: set[str] = set()
        for persisted_config in configs:
            config = _with_effective_process_role_for_read(
                persisted_config,
                registry_catalog,
            )
            name = config.name
            rss, cpu = self._process_metrics.get(name, (None, None))
            items.append(
                ProcessSummaryItem(
                    name=name,
                    running=name in self.started_processes,
                    enabled=config.enabled,
                    role=config.role.value,
                    lifecycle=config.lifecycle.value,
                    active_public_id=self.active_runs.get(name),
                    rss_bytes=rss,
                    cpu_percent=cpu,
                    owned=self.autostart_includes(config) or name in self.started_processes,
                )
            )
            seen.add(name)
        for name, persisted_instance_config in self.instance_configs.items():
            if name in seen:
                continue
            instance_config = _with_effective_process_role_for_read(
                persisted_instance_config,
                registry_catalog,
            )
            rss, cpu = self._process_metrics.get(name, (None, None))
            items.append(
                ProcessSummaryItem(
                    name=name,
                    running=name in self.started_processes,
                    enabled=instance_config.enabled,
                    role=instance_config.role.value,
                    lifecycle=instance_config.lifecycle.value,
                    active_public_id=self.active_runs.get(name),
                    rss_bytes=rss,
                    cpu_percent=cpu,
                    owned=self.autostart_includes(instance_config)
                    or name in self.started_processes,
                )
            )
        return items

    async def emit_summary_snapshot(self) -> None:
        """Emit one cross-coordinator summary snapshot now (public wrapper).

        Container entrypoints whose current workload has no PROCESS child
        drive a periodic loop through this wrapper. In particular, the
        strategies engine honors each strategy's persisted mode, so it may
        have only THREAD children. The loop keeps the API-side
        ``RemoteSummaryCache`` (15s TTL) fresh when the native-process monitor
        has no subprocess from which to trigger snapshots.
        """
        await self._emit_summary_snapshot()

    async def _emit_summary_snapshot(self) -> None:
        """Publish ``processes.events.summary.{instance_id}`` snapshot.

        Best-effort: a missing publisher silently no-ops (the launcher
        may be used in test harnesses or process-only modes that don't
        wire one), and a send failure logs the exception at exception
        level. Matches the :class:`ScopeGrantService` resilience
        contract — emit failures must not propagate into the launcher's
        start / stop control flow.

        The publisher is CAPTURED INTO A LOCAL before the guard and used
        from that local afterwards, never re-read off ``self``. There is
        an ``await`` between the two, and :meth:`set_msg_publisher` is
        called with ``None`` during shutdown, so re-reading the attribute
        after the await raised ``'NoneType' object has no attribute
        'tracker'`` in production on 2026-07-28 — the guard had passed
        and the field was cleared while this coroutine was suspended.
        Keep the local; the guard alone does not survive the await.
        """
        publisher = self._msg_publisher
        if publisher is None:
            return
        slug = self.coordinator_topic_slug()
        topic = f"{_PROCESSES_SUMMARY_STREAM}.{slug}"
        try:
            items = await self.build_process_summary_items()
            tracker = publisher.tracker
            payload = ProcessSummaryEventData(
                session_id=tracker.session_id,
                sequence_id=tracker.next_sequence(topic),
                public_id=str(uuid7()),
                timestamp=datetime.now(UTC),
                coordinator=slug,
                coordinator_label=self.coordinator_label(),
                processes=items,
                snapshot_at=datetime.now(UTC),
            )
            await publisher.send(topic, payload)
        except Exception as exc:
            logger.exception(_BROADCAST_FAILURE_TEMPLATE, topic, exc)

    async def _emit_configured_snapshot(self) -> None:
        """Publish ``processes.events.configured.{instance_id}`` snapshot.

        Fired when the persisted configuration set mutates
        (``create_process_config``) or when runtime per-wallet executor
        instances appear after :meth:`spawn_per_wallet_executors`.
        """
        publisher = self._msg_publisher
        if publisher is None:
            return
        topic = f"{_PROCESSES_CONFIGURED_STREAM}.{self.coordinator_topic_slug()}"
        try:
            configs = await self.get_process_configs()
            names = sorted({config.name for config in configs} | set(self.instance_configs.keys()))
            tracker = publisher.tracker
            payload = ProcessConfiguredEventData(
                session_id=tracker.session_id,
                sequence_id=tracker.next_sequence(topic),
                public_id=str(uuid7()),
                timestamp=datetime.now(UTC),
                process_names=names,
                snapshot_at=datetime.now(UTC),
            )
            await publisher.send(topic, payload)
        except Exception as exc:
            logger.exception(_BROADCAST_FAILURE_TEMPLATE, topic, exc)

    async def _emit_strategy_list_snapshot(self) -> None:
        """Publish ``strategies.events.list.{instance_id}`` snapshot.

        Carries the canonical class paths of every persisted
        strategy-role process. Frontend invalidates against this
        signal — payload identity fields are informational only.
        """
        publisher = self._msg_publisher
        if publisher is None:
            return
        topic = f"{_STRATEGIES_LIST_STREAM}.{self.coordinator_topic_slug()}"
        try:
            configs = await self.get_process_configs()
            registry_catalog = build_strategy_process_registry_catalog()
            strategy_class_paths: set[str] = set()
            for config in configs:
                effective_config = _with_effective_process_role_for_read(
                    config,
                    registry_catalog,
                )
                if effective_config.role is ProcessRoleEnum.STRATEGY:
                    strategy_class_paths.add(effective_config.class_path)
            class_paths = sorted(strategy_class_paths)
            tracker = publisher.tracker
            payload = StrategyListEventData(
                session_id=tracker.session_id,
                sequence_id=tracker.next_sequence(topic),
                public_id=str(uuid7()),
                timestamp=datetime.now(UTC),
                strategy_classes=class_paths,
                snapshot_at=datetime.now(UTC),
            )
            await publisher.send(topic, payload)
        except Exception as exc:
            logger.exception(_BROADCAST_FAILURE_TEMPLATE, topic, exc)

    async def _emit_run_event(
        self,
        *,
        process_name: str,
        run_id: str,
        status: ProcessRunStatusEnum,
        started_at: datetime,
        completed_at: datetime | None,
        error: str | None,
        exit_code: int | None = None,
    ) -> None:
        """Publish ``processes.events.runs.{process_name}`` lifecycle event.

        Unlike the summary topic, run events are per-run (not full
        snapshots) so consumers can append to their run-history view
        without re-fetching. ``exit_code`` is populated for native
        subprocess termination (folded out of the ``error`` string by
        :meth:`_finalize_process_run` callers) and left ``None`` for
        asyncio-task processes which have no equivalent exit code.
        """
        publisher = self._msg_publisher
        if publisher is None:
            return
        topic = f"{_PROCESSES_RUNS_STREAM}.{process_name}"
        try:
            tracker = publisher.tracker
            payload = ProcessRunEventData(
                session_id=tracker.session_id,
                sequence_id=tracker.next_sequence(topic),
                public_id=str(uuid7()),
                timestamp=datetime.now(UTC),
                process_name=process_name,
                run_id=run_id,
                status=status.value,
                started_at=started_at,
                completed_at=completed_at,
                exit_code=exit_code,
            )
            if error is not None:
                logger.debug("run-event error for {} run {}: {}", process_name, run_id, error)
            await publisher.send(topic, payload)
        except Exception as exc:
            logger.exception(_BROADCAST_FAILURE_TEMPLATE, topic, exc)

    def set_market_persist_policy(self, policy: MarketPersistPolicy | None) -> None:
        """Inject the :class:`MarketPersistPolicy` for publisher gating.

        Called from the FastAPI lifespan after the policy has been
        rebuilt + the admin listener has started, but BEFORE
        :meth:`start_all_processes` so every publisher launched
        in-process receives the same policy reference. Subprocess
        publishers reconstruct the policy from settings independently;
        the launcher-side injection only covers thread / in-process mode
        per the deployment contract.

        Args:
            policy: Configured policy singleton or ``None`` to clear.
        """
        self._market_persist_policy = policy

    def _inject_market_persist_policy(
        self, process_instance: RegisterableProcess, config_name: str
    ) -> None:
        """Wire ``self._market_persist_policy`` into a publisher instance.

        Walks the duck-type contract instead of importing
        :class:`MarketDataPublisherService` so the launcher does not
        introduce a circular dependency (``base.py`` already imports
        the policy module). A publisher exposes ``set_persist_policy``;
        any other process type silently no-ops.

        Args:
            process_instance: Just-instantiated process object.
            config_name: Process name (for log readability).
        """
        if self._market_persist_policy is None:
            return
        setter = getattr(process_instance, "set_persist_policy", None)
        if not callable(setter):
            return
        setter(self._market_persist_policy)
        logger.debug(
            "MarketPersistPolicy injected into {} (in-process)",
            config_name,
        )

    async def _create_process_run_record(
        self,
        config: ProcessConfigModel,
        parameters: JsonObject | None,
    ) -> str:
        """Delegate to run_recorder.create_run_record."""
        return await self._run_recorder.create_run_record(config, parameters)

    async def _update_process_run_record(
        self,
        public_id: str,
        status: ProcessRunStatusEnum,
        *,
        result: JsonObject | None = None,
        error: str | None = None,
    ) -> None:
        """Delegate to run_recorder.update_run_record."""
        await self._run_recorder.update_run_record(public_id, status, result=result, error=error)

    async def _finalize_process_run(
        self,
        name: str,
        status: ProcessRunStatusEnum,
        *,
        result: JsonObject | None = None,
        error: str | None = None,
        exit_code: int | None = None,
    ) -> None:
        """Finalize a process run by updating its record.

        Removes run from active_runs, delegates DB update to
        run_recorder, then emits a terminal ``processes.events.runs``
        frame so consumers can drop the run from their in-flight view.

        Args:
            name: Process name.
            status: Final status.
            result: Optional result data.
            error: Optional error message.
            exit_code: Native subprocess exit code when applicable;
                forwarded onto the run event so direct event consumers
                can reconstruct termination details without joining the
                stringified ``error`` field.
        """
        public_id = self.active_runs.pop(name, None)
        started_at = self.active_run_started_at.pop(name, None)
        if public_id is None:
            return
        if public_id in self._finalized_run_ids:
            return
        self._mark_run_finalized(public_id)
        try:
            await self._run_recorder.update_run_record(
                public_id, status, result=result, error=error
            )
        except BaseException:
            self._finalized_run_ids.pop(public_id, None)
            raise
        completed_at = datetime.now(UTC)
        await self._emit_run_event(
            process_name=name,
            run_id=public_id,
            status=status,
            started_at=started_at if started_at is not None else completed_at,
            completed_at=completed_at,
            error=error,
            exit_code=exit_code,
        )

    def _mark_run_finalized(self, public_id: str) -> None:
        """Remember a run id as finalized, evicting the oldest past the cap.

        Shared bookkeeping between :meth:`_finalize_process_run` (the
        by-name pop) and :meth:`_finalize_superseded_run` (the per-run
        stale path) so whichever finalizer runs FIRST wins and the other
        becomes a no-op — a superseded instance's late completion
        callback can never re-close a row or duplicate a terminal run
        event. A plain insertion-ordered dict bounded by
        ``_FINALIZED_RUN_IDS_CAP`` keeps the memory constant.

        Args:
            public_id: The run public id that just reached a terminal
                status.
        """
        self._finalized_run_ids[public_id] = None
        while len(self._finalized_run_ids) > _FINALIZED_RUN_IDS_CAP:
            self._finalized_run_ids.pop(next(iter(self._finalized_run_ids)))

    async def _finalize_superseded_run(
        self,
        name: str,
        run_public_id: str | None,
        status: ProcessRunStatusEnum,
        error: str | None = None,
    ) -> None:
        """Finalize the EXACT run of a superseded (no longer tracked) instance.

        The per-run counterpart of the by-name :meth:`_finalize_process_run`:
        a completion callback that lost its tracking slot to a successor must
        never touch ``active_runs`` (which now belongs to the successor) —
        the 2026-07-08 incident's forever-``running`` orphan row came from a
        stop finalizing the successor's row by name while the superseded
        run's row was never closed. Idempotent via the finalized-run-id set,
        so a row the stop or reap path already closed is not re-closed and no
        duplicate terminal event is emitted. A ``None`` run id (legacy caller
        or a run whose record never persisted) is a no-op.

        Args:
            name: Logical process name, for the run event only.
            run_public_id: The superseded run's public id, captured at
                start time.
            status: Terminal status resolved from the dead task/child.
            error: Optional error detail.
        """
        if run_public_id is None or run_public_id in self._finalized_run_ids:
            return
        self._mark_run_finalized(run_public_id)
        try:
            await self._run_recorder.update_run_record(run_public_id, status, error=error)
        except BaseException:
            self._finalized_run_ids.pop(run_public_id, None)
            raise
        completed_at = datetime.now(UTC)
        await self._emit_run_event(
            process_name=name,
            run_id=run_public_id,
            status=status,
            started_at=completed_at,
            completed_at=completed_at,
            error=error,
        )

    async def _stop_superseded_predecessor_instance(
        self,
        name: str,
        instance: RegisterableProcess,
    ) -> None:
        """Stop a detached predecessor instance and restore it on failure.

        Args:
            name: Logical process name being superseded.
            instance: Captured predecessor instance to stop.

        Returns:
            None.

        Raises:
            RuntimeError: If stopping fails with an ordinary exception.
            BaseException: If stopping is interrupted by cancellation or
                another non-Exception control-flow failure.
        """
        try:
            await instance.stop()
        except BaseException as exc:
            self.started_processes[name] = instance
            if isinstance(exc, Exception):
                raise RuntimeError(
                    f"Live predecessor instance of '{name}' failed to stop: {exc}; "
                    f"refusing to start a successor"
                ) from exc
            raise

    async def _reap_superseded_instance(self, name: str) -> None:
        """Stop and finalize a live predecessor before a successor starts.

        The lock-owned replace-safely-or-refuse guard at the top of
        :meth:`start_process` (every caller holds
        ``_restart_lock_for(name)``, so this never races another starter).
        Without it a second start silently overwrites
        ``process_tasks[name]`` / ``started_processes[name]`` /
        ``active_runs[name]`` — dropping the ONLY handles to a
        still-running instance, which is exactly how the 2026-07-08
        zombie strategy survived every stop/disable/reconcile.

        The predecessor's tracking slots are popped BEFORE its task is
        cancelled / its instance stopped — INCLUDING a done-but-still
        tracked task slot, whose pending done-callback could otherwise
        classify itself as the slot owner during the reap awaits and
        CHAIN a fresh live task into a slot the successor is about to
        overwrite. With the slots detached, the predecessor's completion
        callback classifies itself as SUPERSEDED and can only finalize
        its own run — it can never take the current-completion path,
        chain, reach the watchdog under the released lock, or tombstone
        the SUCCESSOR's config. A cancellation-timeout refusal restores
        the popped task slot, so the wedge stays stoppable.

        A live predecessor task is cancelled and awaited for
        ``_REAP_PREDECESSOR_TIMEOUT_S``; one that survives (a
        cancellation-absorbing wedge) makes the start FAIL with the
        handles retained, so the wedged instance stays stoppable and the
        name is never double-run. A tracked instance object is stopped
        via ``instance.stop()`` (identity-guarded spawner teardown for
        native children); a stop failure likewise refuses the start.
        EVERY abandonment path restores the popped handle it was holding
        — including an outer CANCELLATION of the reap awaits (the
        reconcile pass bounds each convergence with ``asyncio.wait_for``,
        whose cancel would otherwise strand a detached-but-live
        predecessor that ``stop_process_by_name`` reports NOT_RUNNING).
        The predecessor's dangling run row is finalized by name BEFORE
        the successor mints its own record, so the by-name pop is still
        unambiguous here (idempotent against a completion callback that
        already closed the row mid-reap).

        Args:
            name: Logical process name about to be (re)started.

        Raises:
            RuntimeError: If the predecessor survives cancellation or its
                instance stop fails — the successor must not start.
        """
        task = self.process_tasks.get(name)
        instance = self.started_processes.get(name)
        if task is None and instance is None:
            return
        live_task = task is not None and not task.done()
        logger.warning(
            "start_process: live predecessor of '{}' still tracked; reaping before successor",
            name,
        )
        if task is not None:
            del self.process_tasks[name]
        if task is not None and live_task:
            task.cancel()
            try:
                done, _pending = await asyncio.wait({task}, timeout=_REAP_PREDECESSOR_TIMEOUT_S)
            except BaseException:
                self.process_tasks[name] = task
                raise
            if not done:
                self.process_tasks[name] = task
                raise RuntimeError(
                    f"Live predecessor task of '{name}' survived cancellation for "
                    f"{_REAP_PREDECESSOR_TIMEOUT_S}s; refusing to start a successor"
                )
        if instance is not None:
            self.started_processes.pop(name, None)
            await self._stop_superseded_predecessor_instance(name, instance)
        await self._finalize_process_run(
            name, ProcessRunStatusEnum.CANCELLED, error="superseded by a newer start"
        )
        self.started_processes.pop(name, None)
        self.process_lifecycles.pop(name, None)
        self.process_roles.pop(name, None)

    @staticmethod
    def _resolve_lifecycle(
        raw: Any,
        process_name: str,
    ) -> ProcessLifecycleEnum:
        """Delegate to config_resolver.resolve_lifecycle."""
        return resolve_lifecycle(raw, process_name)

    @staticmethod
    def _resolve_role(
        raw: Any,
        process_name: str,
    ) -> ProcessRoleEnum:
        """Delegate to config_resolver.resolve_role."""
        return resolve_role(raw, process_name)

    @staticmethod
    def _resolve_tags(raw: Any) -> tuple[str, ...]:
        """Delegate to config_resolver.resolve_tags."""
        return resolve_tags(raw)

    @staticmethod
    def _resolve_parameters_schema(
        config_dict: dict[str, Any],
        entry: ProcessRegistryEntry | None,
    ) -> JsonObject | None:
        """Delegate to config_resolver.resolve_parameters_schema."""
        return resolve_parameters_schema(config_dict, entry)

    async def get_process_configs(self) -> list[ProcessConfigModel]:
        """Load process configurations from database.

        Persisted rows occupying a synthetic per-wallet executor identity are
        omitted with an error log. Executor templates have ``enabled`` forced
        to ``False`` at read time and any ``wallet_public_id`` leak is stripped
        from ``parameters``. Templates are config-only — never directly
        runnable — so the persisted ``enabled=True`` flag from the legacy
        single-wallet era must not flow back into :meth:`start_all_processes`
        (which would try to launch the template directly, defeating the
        per-wallet design). Stripping the wallet leak keeps the template a
        clean source of operator defaults shared across all wallets on that
        exchange.

        Returns:
            Safe ProcessConfigModel instances with executor templates
            normalized and reserved synthetic identities omitted.
        """
        configs = await get_process_configs(self.settings)
        registry = get_registered_processes()
        safe_configs: list[ProcessConfigModel] = []
        for config in configs:
            safe_config = _normalize_persisted_executor_boundary(config, registry)
            if safe_config is not None:
                safe_configs.append(safe_config)
        return safe_configs

    def import_class(
        self,
        class_path: str,
        process_name: str | None = None,
        template_name: str | None = None,
    ) -> type:
        """Import a class by its fully qualified path.

        Args:
            class_path: Fully qualified class path.
            process_name: Optional process name to check registry first.
            template_name: Optional source-template registry name checked
                when the process name is not registered.

        Returns:
            The imported class type.
        """
        return import_process_class(class_path, process_name, template_name)

    async def _start_as_async_task(self, config: ProcessConfigModel, method: Any) -> None:
        """Start an async method as an asyncio task.

        Args:
            config: Process configuration.
            method: Async method to run.

        Raises:
            Exception: Re-raised if task fails within startup grace period.
        """
        task = asyncio.create_task(method())
        self.process_tasks[config.name] = task
        self._register_task_completion(
            config.name,
            task,
            self.active_runs.get(config.name),
            self._launch_generation.get(config.name),
        )
        self._record_launch_commit(config.name)
        logger.info(f"Process '{config.name}' started as async task")
        await asyncio.sleep(0.1)
        if not task.done():
            return
        if task.cancelled():
            raise asyncio.CancelledError(
                f"Process '{config.name}' cancelled during startup grace window"
            )
        exception = task.exception()
        if exception is not None:
            raise exception

    async def _run_sync_method_in_executor(self, method: Any) -> None:
        """Run one synchronous process method in the default executor.

        Args:
            method: Synchronous bound process method.
        """
        loop = asyncio.get_event_loop()
        await loop.run_in_executor(None, method)

    async def _start_as_sync_executor(self, config: ProcessConfigModel, method: Any) -> None:
        """Start a sync method in a thread executor.

        Args:
            config: Process configuration.
            method: Sync method to run.
        """
        task = asyncio.create_task(self._run_sync_method_in_executor(method))
        self.process_tasks[config.name] = task
        self._register_task_completion(
            config.name,
            task,
            self.active_runs.get(config.name),
            self._launch_generation.get(config.name),
        )
        self._record_launch_commit(config.name)
        await asyncio.shield(task)
        logger.info(f"Process '{config.name}' started in thread executor")

    def _record_launch_commit(self, name: str) -> None:
        """Commit an exact launch only after its retained owner is installed.

        Args:
            name: Process name whose task or native instance now owns launch.
        """
        self._launch_commit_generation[name] = self._launch_generation[name]
        self._terminal_no_restart_generation.pop(name, None)

    def _has_exact_launch_commit(
        self,
        config: ProcessConfigModel,
        launch_generation: int,
    ) -> bool:
        """Return whether an exact launch retains a live or terminal owner.

        Args:
            config: Effective launch configuration.
            launch_generation: Exact launch counter value to attest.

        Returns:
            True when that exact generation crossed the retained-owner boundary.
        """
        name = config.name
        if self._launch_commit_generation.get(name) != launch_generation:
            return False
        return self._launch_generation.get(name) == launch_generation

    async def _start_process_across_commit(self, config: ProcessConfigModel) -> None:
        """Start one process without misclassifying a committed tail failure.

        The raw start primitive can still await summary or run-record work after
        it installs the retained task or subprocess owner. An ordinary failure
        in that tail is therefore a successful dispatch, not a failed spawn.
        Cancellation and other control-flow exceptions always propagate after
        the committed native monitor is armed.

        Args:
            config: Effective configuration to launch.

        Raises:
            BaseException: Any pre-commit failure or control-flow exception.
        """
        observed_launch_generation = self._launch_generation.get(config.name, 0)
        try:
            await self.start_process(config)
        except BaseException as exc:
            current_generation = self._launch_generation.get(config.name, 0)
            committed = current_generation > observed_launch_generation and (
                self._has_exact_launch_commit(config, current_generation)
            )
            if not committed:
                raise
            self._start_native_process_monitoring()
            if not isinstance(exc, Exception):
                raise
            logger.warning(
                "Process '{}' crossed its launch commit before post-start failure: {}",
                config.name,
                exc,
            )
            return
        current_generation = self._launch_generation.get(config.name, 0)
        if current_generation > observed_launch_generation and self._has_exact_launch_commit(
            config,
            current_generation,
        ):
            self._start_native_process_monitoring()

    def _cleanup_failed_start(self, config_name: str) -> None:
        """Remove process from all tracking dicts after a failed start.

        Args:
            config_name: Process name to clean up.
        """
        self.process_lifecycles.pop(config_name, None)
        self.process_tasks.pop(config_name, None)
        self.started_processes.pop(config_name, None)
        self.process_roles.pop(config_name, None)
        self.instance_configs.pop(config_name, None)

    def _validate_parameters(self, config: ProcessConfigModel) -> dict[str, Any]:
        """Validate process parameters against the registered model.

        If a parameters_model is registered for this process or its source
        template, validates the parameters dict against it. Otherwise returns
        parameters as-is.

        Args:
            config: Process configuration with parameters to validate.

        Returns:
            Validated parameters dict ready for process_class instantiation.
        """
        registry = get_registered_processes()
        entry = registry.get(config.name)
        if entry is None and config.template is not None:
            entry = registry.get(config.template)
        parameters_dict: dict[str, Any] = dict(config.parameters)
        if entry and entry.parameters_model:
            validated = entry.parameters_model.model_validate(parameters_dict)
            parameters_dict = validated.model_dump()
        return parameters_dict

    def _start_as_subprocess(self, config: ProcessConfigModel) -> None:
        """Spawn a native subprocess and register it.

        Args:
            config: Process configuration.
        """
        validated_params = self._validate_parameters(config)
        process_info = self.spawner.spawn(
            name=config.name,
            class_path=config.class_path,
            method=config.method,
            parameters=validated_params,
            template_name=config.template,
            role=config.role,
        )
        logger.info(f"Process '{config.name}' started with PID {process_info.pid}")
        process_info.run_public_id = self.active_runs.get(config.name)
        process_info.launch_generation = self._launch_generation.get(config.name)
        self.started_processes[config.name] = process_info
        self._record_launch_commit(config.name)

    async def _start_in_process(self, config: ProcessConfigModel) -> None:
        """Instantiate the class and launch as async task or thread executor.

        Args:
            config: Process configuration.
        """
        process_class = self.import_class(config.class_path, config.name, config.template)
        executor_runtime = is_executor_runtime_class(
            process_class,
            get_registered_processes(),
        )
        if executor_runtime != is_executor_instance(config.name):
            detail = (
                "cannot use a credential-backed executor runtime"
                if executor_runtime
                else "requires a credential-backed executor runtime"
            )
            raise ValueError(f"Process '{config.name}' {detail}")
        validated_params = self._validate_parameters(config)
        process_instance = process_class(**validated_params)
        self._inject_market_persist_policy(process_instance, config.name)
        method = getattr(process_instance, config.method)
        self.started_processes[config.name] = process_instance
        if inspect.iscoroutinefunction(method):
            await self._start_as_async_task(config, method)
        else:
            await self._start_as_sync_executor(config, method)

    def _is_one_shot_completed(self, config: ProcessConfigModel) -> bool:
        """Check whether a one-shot process has already completed.

        Args:
            config: Process configuration.

        Returns:
            True if the process is one-shot, not tracked as a task,
            and not running as a subprocess.
        """
        return (
            config.lifecycle is ProcessLifecycleEnum.ONE_SHOT
            and config.name not in self.process_tasks
            and config.mode != ProcessModeEnum.PROCESS
        )

    async def _try_create_run_record(self, config: ProcessConfigModel) -> str | None:
        """Attempt to create a database run record.

        On success the started_at clock is stamped into
        ``active_run_started_at`` so the matching ``processes.events.runs``
        emit on finalize carries the correct duration. A ``started``
        run event is emitted best-effort right after the DB insert so
        consumers see the run before its terminal status arrives.

        Args:
            config: Process configuration.

        Returns:
            The public_id string, or None if persistence failed.
        """
        validate_delegate_config_references(config.name, config.template, config.parameters)
        run_parameters: JsonObject = {
            "mode": config.mode,
            "parameters": config.parameters,
        }
        try:
            public_id = await self._create_process_run_record(config, run_parameters)
            started_at = datetime.now(UTC)
            self.active_runs[config.name] = public_id
            self.active_run_started_at[config.name] = started_at
            await self._emit_run_event(
                process_name=config.name,
                run_id=public_id,
                status=ProcessRunStatusEnum.RUNNING,
                started_at=started_at,
                completed_at=None,
                error=None,
            )
            return public_id
        except Exception as run_error:
            logger.warning(
                "Unable to persist run record for process '{}': {}",
                config.name,
                run_error,
            )
            return None

    async def _handle_start_failure(
        self, config_name: str, public_id: str | None, exc: Exception
    ) -> None:
        """Handle process startup failure by cleaning up and recording.

        Emits a terminal ``processes.events.runs`` frame so consumers
        see the failed run alongside the started frame published by
        :meth:`_try_create_run_record`.

        Args:
            config_name: Name of the failed process.
            public_id: Database run record public ID, or None if not persisted.
            exc: The exception that caused the failure.
        """
        self._cleanup_failed_start(config_name)
        started_at = self.active_run_started_at.pop(config_name, None)
        if public_id is not None:
            await self._update_process_run_record(
                public_id,
                ProcessRunStatusEnum.FAILED,
                error=str(exc),
            )
            self.active_runs.pop(config_name, None)
            completed_at = datetime.now(UTC)
            await self._emit_run_event(
                process_name=config_name,
                run_id=public_id,
                status=ProcessRunStatusEnum.FAILED,
                started_at=started_at if started_at is not None else completed_at,
                completed_at=completed_at,
                error=str(exc),
            )

    async def _finalize_one_shot(self, config: ProcessConfigModel) -> None:
        """Finalize a one-shot process that has already completed.

        Clears the watchdog markers :meth:`start_process` armed before
        spawning so a completed non-native ONE_SHOT never leaks
        desired-state/config/uptime entries (it must never be
        watchdog-restarted). Native ONE_SHOT subprocesses do not reach
        this branch (the :meth:`_is_one_shot_completed` guard excludes
        PROCESS mode) and are cleared via their completion handler.

        Args:
            config: Process configuration.
        """
        if not self._is_one_shot_completed(config):
            return
        self.started_processes.pop(config.name, None)
        self.process_lifecycles.pop(config.name, None)
        self.process_roles.pop(config.name, None)
        self._record_terminal_no_restart(config)
        self._clear_watchdog_state(config.name)
        await self._finalize_process_run(config.name, ProcessRunStatusEnum.SUCCEEDED)

    async def start_process(self, config: ProcessConfigModel) -> None:
        """Start a single process from configuration.

        Handles both thread and subprocess modes:
        - Thread mode: Instantiates class, calls method as task
        - Process mode: Spawns subprocess via ProcessSpawnerService

        Creates database run record and handles completion tracking.
        On success the launcher emits a ``processes.events.summary``
        snapshot — and a ``strategies.events.list`` snapshot when the
        config carries the STRATEGY role — so subscribers can refresh
        their cached views without polling.

        This is the LOCK-FREE start primitive. It synchronously records
        the respawn config snapshot and the uptime origin BEFORE its
        first await so a death that arrives later can be reconciled. It
        does NOT own the desired-state RUNNING transition: the
        ``desired=RUNNING`` write belongs to the lock-holding callers
        (:meth:`start_process_by_name`,
        :meth:`start_per_wallet_instance_by_name`,
        :meth:`_delayed_restart`) and to the boot-time spawners, which
        all set it via :meth:`_arm_desired_running` before invoking this
        primitive. Starting a name also clears it from
        ``_parked_processes`` — a successful (re)start ends the parked
        episode, recovering the ``/health`` flip. Were ``start_process`` to set RUNNING itself, a manual
        start racing a stop's pre-lock window could clobber the stop's
        ``STOPPED`` marker. It NEVER clears the watchdog
        desired-state/config/uptime on a startup failure: ownership of
        those markers belongs to the watchdog and to a deliberate stop,
        so a respawn failure cannot clobber a concurrent stop's
        ``STOPPED`` marker. The lock-taking manual callers
        (:meth:`start_process_by_name`,
        :meth:`start_per_wallet_instance_by_name`) own the first-start
        leak cleanup for names they themselves armed. The ``try`` opens
        BEFORE the run-record creation await so its ``finally`` covers
        ``_try_create_run_record`` too. On ANY non-clean exit (including
        ``CancelledError``, which is a ``BaseException`` that bypasses
        the ``except Exception`` cleanup), the ``finally`` finalizes a
        still-dangling active run record so a cancel landing inside
        run-record creation, or between it and the spawn, never leaks a
        RUNNING run. The ``finally`` guards on
        ``config.name in self.active_runs`` so the normal ``except``
        path (which already pops ``active_runs`` via
        :meth:`_handle_start_failure`) is never double-finalized. Per
        the NO-REENTRANCY RULE it never acquires
        ``_restart_lock_for``; callers that need serialization
        (:meth:`start_process_by_name`, :meth:`_delayed_restart`) hold
        the lock around their call.

        Args:
            config: Process configuration to start.

        Raises:
            Exception: Re-raised from process startup failures, and
                ``RuntimeError`` from :meth:`_reap_superseded_instance`
                when a live predecessor cannot be reaped — the successor
                must not start while the name is still live.
        """
        _validate_startable_process_config(config, get_registered_processes())
        config = _with_effective_process_role(config)
        if (
            config.role is not ProcessRoleEnum.STRATEGY
            and is_delegate_process(config.tags)
            and config.mode != ProcessModeEnum.PROCESS
        ):
            raise ValueError(f"Delegate process '{config.name}' requires process mode")
        await self._reap_superseded_instance(config.name)
        self._launch_generation[config.name] = self._launch_generation.get(config.name, 0) + 1
        self.process_lifecycles[config.name] = config.lifecycle
        self.process_roles[config.name] = config.role
        self._restart_configs[config.name] = config
        self._restart_uptime_start[config.name] = _monotonic()
        started = False
        public_id: str | None = None
        launch_generation = self._launch_generation[config.name]
        try:
            public_id = await self._try_create_run_record(config)
            logger.info(
                f"Starting process '{config.name}' in {config.mode} mode "
                f"(class: {config.class_path}, method: {config.method})"
            )
            if config.mode == ProcessModeEnum.PROCESS:
                self._start_as_subprocess(config)
            elif config.mode == ProcessModeEnum.THREAD:
                await self._start_in_process(config)
            else:
                raise ValueError(
                    f"Invalid mode '{config.mode}' for process '{config.name}'. "
                    f"Valid modes: {sorted(VALID_PROCESS_MODES)}"
                )
            if config.note:
                logger.info(f"Note for '{config.name}': {config.note}")
            started = True
            self._unpark(config.name)
            self._reconcile_start_failures.pop(config.name, None)
        except Exception as exc:
            if not self._has_exact_launch_commit(config, launch_generation):
                await self._handle_start_failure(config.name, public_id, exc)
            raise
        finally:
            launch_committed = self._has_exact_launch_commit(config, launch_generation)
            if not started and not launch_committed and config.name in self.active_runs:
                self._cleanup_failed_start(config.name)
                await self._finalize_process_run(
                    config.name,
                    ProcessRunStatusEnum.FAILED,
                    error="start cancelled before spawn",
                )
        await self._finalize_one_shot(config)
        await self._emit_summary_snapshot()
        if config.role is ProcessRoleEnum.STRATEGY:
            await self._emit_strategy_list_snapshot()

    def autostart_includes(self, config: ProcessConfigModel) -> bool:
        """Return whether ``config`` belongs to this node's autostart profile.

        Splits the ingest tier off the FastAPI loop via
        :attr:`AppSettings.process_autostart_profile`:

        - ``ALL``: every process is included (single-container / dev).
        - ``API``: every process EXCEPT market-data publishers and delegate
          workloads (backend).
        - ``FEED``: ONLY market-data publishers (dedicated feed container).
        - ``DELEGATE``: ONLY generic delegate runner workloads.

        Identity uses :func:`is_market_data_publisher` on the config tags.
        Comparison is by ``is`` against the enum singletons so a mocked
        settings object (whose attribute is not an enum member) falls
        through to the permissive ``ALL`` behaviour.

        ``STRATEGY`` selects ONLY role-STRATEGY processes — the
        dedicated strategies container's profile.

        After the dedicated FEED/STRATEGY/DELEGATE profiles, effective
        STRATEGY role takes precedence over incidental publisher, delegate,
        or broker tags. API/ALL own it exactly when
        ``strategies_embedded`` is not false; otherwise the dedicated
        strategies container owns it. Non-strategy broker routing then honors
        ``zmq_broker_embedded=False``. Both flags use ``is False`` so mocked
        settings fall through to the embedded (permissive) behaviour.

        Args:
            config: The process configuration under consideration.

        Returns:
            True when the process should autostart on this node.
        """
        profile = self.settings.process_autostart_profile
        if profile is ProcessAutostartProfileEnum.FEED:
            return config.role is not ProcessRoleEnum.STRATEGY and is_market_data_publisher(
                config.tags
            )
        if profile is ProcessAutostartProfileEnum.STRATEGY:
            return config.role is ProcessRoleEnum.STRATEGY
        if profile is ProcessAutostartProfileEnum.DELEGATE:
            return config.role is not ProcessRoleEnum.STRATEGY and is_delegate_process(config.tags)
        if config.role is ProcessRoleEnum.STRATEGY:
            return getattr(self.settings, "strategies_embedded", True) is not False
        if getattr(self.settings, "zmq_broker_embedded", True) is False and is_zmq_broker(
            config.tags
        ):
            return False
        if profile is ProcessAutostartProfileEnum.API:
            return not is_market_data_publisher(config.tags) and not is_delegate_process(
                config.tags
            )
        return True

    async def _resolve_autostart_strategy_scope(
        self,
        config: ProcessConfigModel,
        classification: StrategyProcessClassification | None = None,
        registry_catalog: StrategyProcessRegistryCatalog | None = None,
    ) -> ProcessConfigModel:
        """Return ``config`` with boot-time strategy wallet scope resolved.

        Non-strategy configs return unchanged. Strategy configs use their
        persisted operator when present; otherwise boot resolves against
        the admin active-wallet catalogue. Explicit persisted wallet IDs
        pass through unchanged.

        Args:
            config: Enabled process configuration selected for autostart.
            classification: Optional classification already computed for this config.
            registry_catalog: Optional loop-local immutable registry snapshot.

        Returns:
            Original or copied config with resolved strategy wallet params.

        Raises:
            StrategyScopeError: Strategy classification or validation failed.
            WalletUnresolvedError: No wallet matched the boot lookup scope.
            WalletAmbiguousError: More than one wallet matched the boot lookup scope.
        """
        if classification is None:
            classification = classify_strategy_process(
                raw_role=config.role,
                class_path=config.class_path,
                raw_parameters=config.parameters,
                registry_context=StrategyProcessRegistryContext(
                    registry_name=config.name,
                    registry_fallback_name=config.template,
                    registry_catalog=registry_catalog,
                ),
            )
        if not classification.treat_as_strategy:
            return config
        effective_config = (
            config
            if config.role is ProcessRoleEnum.STRATEGY
            else _copy_process_config_with_parameters(
                config,
                config.parameters,
                role=ProcessRoleEnum.STRATEGY,
            )
        )
        repository = get_repository(self.settings.db_url)
        scope = await enforce_classified_strategy_scope_complete(
            repository,
            classification=classification,
            principal_operator_public_ids=None,
            allow_admin_lookup_without_operator=True,
            allow_unscoped_paper=False,
            require_operator_for_explicit_wallet=True,
        )
        parameters = cast(JsonObject, dict(cast(dict[str, object], scope.parameters)))
        return _copy_process_config_with_parameters(
            effective_config,
            parameters,
        )

    async def _apply_boot_persisted_config(
        self,
        persisted_config: ProcessConfigModel,
        launch_config: ProcessConfigModel,
        registry_catalog: StrategyProcessRegistryCatalog,
    ) -> bool:
        """Arm and apply one boot launch from an exact persisted source.

        Args:
            persisted_config: Configuration row loaded from durable settings.
            launch_config: Effective scope- and mode-resolved launch config.
            registry_catalog: Immutable registry snapshot for source identity.

        Returns:
            True when the launch committed, False when a concurrent stop won.
        """
        self._arm_desired_running(launch_config.name)
        source = self._persisted_restart_source(
            persisted_config,
            registry_catalog=registry_catalog,
        )
        resolved = _PersistedRestartRefresh(
            launch_config=launch_config,
            persisted_config=persisted_config,
            source=source,
        )
        return await self._apply_persisted_launch_transaction(
            resolved,
            self._stop_request_generation.get(persisted_config.name, 0),
        )

    async def start_all_processes(self) -> None:
        """Start all enabled processes in priority order.

        Loads configurations, sorts by priority (lower first), and starts
        each enabled process that the current autostart profile selects
        (see :meth:`autostart_includes`). Tracks success/failure counts.

        Raises:
            CoreProcessStartupError: If any enabled CORE process fails to start.
        """
        configs = await self.get_process_configs()
        registry = get_registered_processes()
        registry_catalog = build_strategy_process_registry_catalog(registry)
        configs_with_priority = [
            (config, registry[config.name].priority if config.name in registry else 50)
            for config in configs
        ]
        configs_with_priority.sort(key=lambda x: x[1])
        sorted_configs = [c[0] for c in configs_with_priority]
        logger.info(f"Found {len(sorted_configs)} process configurations")
        started_count = 0
        failed_count = 0
        disabled_count = 0
        filtered_count = 0
        failed_core_names: list[str] = []
        for config in sorted_configs:
            if not config.enabled:
                disabled_count += 1
                continue
            effective_config = config
            try:
                effective_config, classification = _classify_effective_process_config(
                    config,
                    registry_catalog,
                )
                if not self.autostart_includes(effective_config):
                    filtered_count += 1
                    continue
                process_config = await self._resolve_autostart_strategy_scope(
                    effective_config,
                    classification,
                    registry_catalog,
                )
                started_count += int(
                    await self._apply_boot_persisted_config(
                        config,
                        process_config,
                        registry_catalog,
                    )
                )
            except StrategyScopeError as exc:
                logger.warning(
                    "process {} not started: strategy scope resolution failed: {}",
                    config.name,
                    exc.detail,
                )
                failed_count += 1
                conservative_config = _with_effective_process_role_for_read(
                    config,
                    registry_catalog,
                )
                if (
                    self.autostart_includes(conservative_config)
                    and conservative_config.role is ProcessRoleEnum.CORE
                    and conservative_config.lifecycle is ProcessLifecycleEnum.LONG_RUNNING
                ):
                    failed_core_names.append(config.name)
            except WalletAmbiguousError, WalletUnresolvedError:
                logger.warning(
                    "strategy {} not started: wallet unresolved/ambiguous; set wallet_public_id",
                    config.name,
                )
                failed_count += 1
            except Exception as e:
                logger.error(f"Failed to start process '{config.name}': {e}")
                failed_count += 1
                is_core = effective_config.role is ProcessRoleEnum.CORE
                is_long_running = effective_config.lifecycle is ProcessLifecycleEnum.LONG_RUNNING
                if is_core and is_long_running:
                    failed_core_names.append(config.name)
        logger.info(
            f"Process startup complete ({self.settings.process_autostart_profile} profile): "
            f"{started_count} started, {failed_count} failed, {disabled_count} disabled, "
            f"{filtered_count} filtered by profile"
        )
        self._start_native_process_monitoring()
        if failed_core_names:
            raise CoreProcessStartupError(failed_core_names)

    async def start_feed_publishers(self) -> None:
        """Start enabled non-strategy market-data publishers as OS subprocesses.

        The dedicated feed-container entrypoint. Loads the synced process
        configs, keeps enabled market-data publishers (identified by
        :func:`is_market_data_publisher`), excludes any effective STRATEGY,
        and starts each remaining row with its mode forced to ``PROCESS`` so it
        runs in a separate interpreter
        with its own GIL and uvloop event loop — and therefore its own
        CPU core. This is what lifts the single event-loop ceiling: the
        publishers no longer share one loop with each other or the API.

        Unlike :meth:`start_all_processes` this ignores the autostart
        profile (the feed container always wants non-strategy publishers) and
        ignores each included config's registered mode (always ``PROCESS``). Native
        subprocess monitoring is started so a publisher that exits is
        detected, and :meth:`start_process` records the desired-state
        ``RUNNING`` marker so the watchdog supervises each publisher.
        When a publisher later dies unexpectedly the watchdog restarts
        it per its ``restart_policy`` with exponential backoff; only
        after the restart budget is exhausted does a CORE market-data
        publisher escalate to :meth:`wait_for_feed_publisher_failure`
        (the last-resort container trip). A clean exit-0 under an
        ALWAYS policy is restarted but never escalates, sparing the
        paper publisher's benign live-mode idle-exit. CORE startup
        failures escalate the same way as :meth:`start_all_processes`.

        Raises:
            CoreProcessStartupError: If any included non-strategy market-data
                publisher (normally CORE and long-running) fails to spawn.
        """
        configs = await self.get_process_configs()
        registry_catalog = build_strategy_process_registry_catalog()
        publishers = [
            config for config in configs if config.enabled and is_market_data_publisher(config.tags)
        ]
        logger.info(
            f"Feed container: starting {len(publishers)} market-data publishers as processes"
        )
        started_count = 0
        failed_core_names: list[str] = []
        for config in publishers:
            effective_config = config
            try:
                effective_config, _classification = _classify_effective_process_config(
                    config,
                    registry_catalog,
                )
                if effective_config.role is ProcessRoleEnum.STRATEGY:
                    logger.warning(
                        "Feed container: skipping strategy-classified publisher '{}'",
                        config.name,
                    )
                    continue
                process_config = _copy_process_config_with_mode(
                    effective_config,
                    ProcessModeEnum.PROCESS,
                )
                started_count += int(
                    await self._apply_boot_persisted_config(
                        config,
                        process_config,
                        registry_catalog,
                    )
                )
            except StrategyScopeError as exc:
                logger.error(
                    "Feed container: publisher '{}' has invalid runtime identity: {}",
                    config.name,
                    exc.detail,
                )
                if (
                    config.role is ProcessRoleEnum.CORE
                    and config.lifecycle is ProcessLifecycleEnum.LONG_RUNNING
                ):
                    failed_core_names.append(config.name)
            except Exception as e:
                logger.error(f"Failed to start publisher '{config.name}': {e}")
                is_core = effective_config.role is ProcessRoleEnum.CORE
                is_long_running = effective_config.lifecycle is ProcessLifecycleEnum.LONG_RUNNING
                if is_core and is_long_running:
                    failed_core_names.append(config.name)
        logger.info(
            f"Feed publisher startup complete: {started_count} started, "
            f"{len(failed_core_names)} core failures"
        )
        self._start_native_process_monitoring()
        if failed_core_names:
            raise CoreProcessStartupError(failed_core_names)

    def is_parked(self, name: str) -> bool:
        """Return whether ``name`` is parked (watchdog gave up after budget).

        Args:
            name: Process name.

        Returns:
            True when the watchdog has parked the process.
        """
        return name in self._parked_processes

    def _has_pending_restart(self, name: str) -> bool:
        """Return whether a live delayed-restart task is pending for ``name``.

        Args:
            name: Process name.

        Returns:
            True when the watchdog has a not-yet-done restart task queued —
            the process is mid-backoff and the watchdog owns its recovery.
        """
        task = self._restart_tasks.get(name)
        return task is not None and not task.done()

    async def _prepare_owned_config_for_start(
        self,
        config: ProcessConfigModel,
        classification: StrategyProcessClassification | None = None,
        registry_catalog: StrategyProcessRegistryCatalog | None = None,
    ) -> ProcessConfigModel:
        """Apply the boot-equivalent scope + mode transforms before a start.

        Mirrors the boot start paths so a reconcile start is identical to
        autostart: strategy configs go through
        :meth:`_resolve_autostart_strategy_scope` (operator/wallet/grant,
        fail-closed), and non-strategy market-data publishers are forced to
        ``PROCESS`` mode (they default to thread) exactly as
        :meth:`start_feed_publishers` does. Any other config is unchanged.

        Args:
            config: The owned config about to be started.
            classification: Optional classification already computed for this config.
            registry_catalog: Optional loop-local immutable registry snapshot.

        Returns:
            The scope- and mode-resolved config to spawn.
        """
        prepared = await self._resolve_autostart_strategy_scope(
            config,
            classification,
            registry_catalog,
        )
        if prepared.role is not ProcessRoleEnum.STRATEGY and is_market_data_publisher(
            prepared.tags
        ):
            prepared = _copy_process_config_with_mode(prepared, ProcessModeEnum.PROCESS)
        return prepared

    def _record_applied_nonce(self, config: ProcessConfigModel) -> None:
        """Record the restart nonce a just-started process was launched with.

        Called after every successful (re)start — boot autostart, a reconcile
        start, and a reconcile bounce — so the reconcile loop bounces a
        process only when the DB nonce ADVANCES beyond the one the running
        instance carries. Seeding at boot (rather than lazily on first
        reconcile) is what lets a first-ever operator restart of a parked or
        boot-started process be recognised as a change and recovered, instead
        of being swallowed as an adopted baseline. A None nonce is not
        recorded (there is nothing to compare against).

        Args:
            config: The config whose process was just started.
        """
        if (
            config.lifecycle is not ProcessLifecycleEnum.ONE_SHOT
            and self._desired_state.get(config.name) is _DesiredState.RUNNING
        ):
            self._terminal_no_restart_generation.pop(config.name, None)
        if config.restart_nonce is not None:
            self._last_applied_restart_nonce[config.name] = config.restart_nonce

    def _adopt_terminal_reconcile_generation(self, config: ProcessConfigModel) -> bool:
        """Adopt an already-completed terminal generation as reconcile baseline."""
        name = config.name
        if self._terminal_no_restart_generation.get(name) != self._config_generation(config):
            return False
        nonce = config.restart_nonce
        if nonce is None:
            self._last_applied_restart_nonce.pop(name, None)
            self._reconcile_attempted_nonce.pop(name, None)
        else:
            self._last_applied_restart_nonce[name] = nonce
            self._reconcile_attempted_nonce[name] = nonce
        self._reconcile_start_failures.pop(name, None)
        return True

    def _reconcile_restart_gate(
        self,
        config: ProcessConfigModel,
        observed_stop_generation: int,
    ) -> bool | None:
        """Classify a locked restart as rejected, already applied, or pending."""
        name = config.name
        if self._stop_request_generation.get(name, 0) != observed_stop_generation:
            return False
        if self._adopt_terminal_reconcile_generation(config):
            return True
        nonce = config.restart_nonce
        if nonce is not None and self._last_applied_restart_nonce.get(name) == nonce:
            self._reconcile_start_failures.pop(name, None)
            return True
        return None

    async def _resolve_reconcile_start_input(
        self,
        config: ProcessConfigModel,
        classification: StrategyProcessClassification | None,
        registry_catalog: StrategyProcessRegistryCatalog | None,
    ) -> _PersistedRestartRefresh | None:
        """Prepare a reconcile start from a freshly re-attested Setting.

        Production reconcile calls carry their immutable registry catalog. In
        that path the exact active Setting is reloaded before scope resolution,
        checked for enabled local ownership and the expected effective
        generation, then reloaded once more after the potentially awaiting
        strategy grant validation. A queued reconcile decision therefore cannot
        launch after the row was disabled, edited, malformed, or handed to a
        different coordinator.

        Direct trusted callers without a catalog retain the unit-level primitive
        behaviour and prepare the supplied config without a database round trip.
        """
        if registry_catalog is None:
            prepared = await self._prepare_owned_config_for_start(
                config,
                classification,
                registry_catalog,
            )
            return _PersistedRestartRefresh(
                launch_config=prepared,
                persisted_config=config,
                source=self._persisted_restart_source(config),
            )
        snapshot = await self._load_current_persisted_snapshot(config.name)
        if snapshot is None or snapshot.config is None or not snapshot.config.enabled:
            return None
        current_config, current_classification = _classify_effective_process_config(
            snapshot.config,
            registry_catalog,
        )
        if not self.autostart_includes(current_config):
            return None
        if self._config_generation(current_config) != self._config_generation(config):
            return None
        prepared = await self._prepare_owned_config_for_start(
            current_config,
            current_classification,
            registry_catalog,
        )
        confirmed_serialized_value = await self._load_process_setting_value_by_name(config.name)
        if confirmed_serialized_value is None or process_configuration_digest(
            confirmed_serialized_value
        ) != process_configuration_digest(snapshot.serialized_value):
            return None
        return _PersistedRestartRefresh(
            launch_config=prepared,
            persisted_config=snapshot.config,
            source=self._persisted_restart_source(
                snapshot.config,
                serialized_value=snapshot.serialized_value,
                registry_catalog=registry_catalog,
            ),
        )

    async def _attest_reconcile_restart_locked(
        self,
        config: ProcessConfigModel,
        classification: StrategyProcessClassification | None,
        registry_catalog: StrategyProcessRegistryCatalog | None,
        observed_stop_generation: int,
    ) -> _PersistedRestartRefresh | bool:
        """Re-attest one restart candidate while its per-name lock is held."""
        decision = self._reconcile_restart_gate(config, observed_stop_generation)
        if decision is not None:
            return decision
        resolved = await self._resolve_reconcile_start_input(
            config,
            classification,
            registry_catalog,
        )
        if resolved is None:
            return False
        decision = self._reconcile_restart_gate(config, observed_stop_generation)
        return resolved if decision is None else decision

    async def _start_resolved_reconcile_locked(
        self,
        config: ProcessConfigModel,
        resolved: _PersistedRestartRefresh,
        observed_stop_generation: int,
    ) -> bool:
        """Spawn a re-attested reconcile target while its name lock is held."""
        name = resolved.persisted_config.name
        if self._stop_request_generation.get(name, 0) != observed_stop_generation:
            return False
        if self._adopt_terminal_reconcile_generation(config):
            return False
        self._arm_desired_running(name)
        observed_launch_generation = self._launch_generation.get(name, 0)
        try:
            await self._start_process_with_persisted_source(
                name,
                resolved.launch_config,
                resolved.source,
            )
            await self._cancel_restart_tasks_locked(name)
            if self._restart_spawn_was_overtaken_by_stop(
                name,
                observed_stop_generation,
            ):
                await self._teardown_started_process(name)
                self._clear_watchdog_state(name)
                return False
            self._record_persisted_lifecycle_outcome(
                resolved.persisted_config,
                resolved.source,
            )
            self._record_applied_nonce(resolved.persisted_config)
        except BaseException:
            await self._settle_interrupted_persisted_launch(
                resolved,
                observed_launch_generation,
                observed_stop_generation,
            )
            raise
        return True

    async def _settle_interrupted_persisted_launch(
        self,
        resolved: _PersistedRestartRefresh,
        observed_launch_generation: int,
        observed_stop_generation: int,
    ) -> bool:
        """Settle a persisted launch interrupted after or before commit.

        Args:
            resolved: Exact persisted and effective launch configuration.
            observed_launch_generation: Launch counter before the attempt.
            observed_stop_generation: Stop fence captured before the attempt.

        Returns:
            True when a stop won or the exact launch had already committed.
        """
        name = resolved.persisted_config.name
        if self._restart_spawn_was_overtaken_by_stop(name, observed_stop_generation):
            await self._teardown_started_process(name)
            self._clear_watchdog_state(name)
            return True
        return self._record_exact_persisted_launch_commit(
            resolved.persisted_config,
            resolved.source,
            observed_launch_generation,
        )

    async def _reconcile_start_owned(
        self,
        config: ProcessConfigModel,
        classification: StrategyProcessClassification | None = None,
        registry_catalog: StrategyProcessRegistryCatalog | None = None,
        observed_stop_generation: int | None = None,
    ) -> bool:
        """Start an owned config under its per-name lock (scope + mode applied).

        Applies scope + mode via :meth:`_prepare_owned_config_for_start`,
        arms desired-RUNNING, then spawns — the boot start sequence, but
        serialized against the watchdog on ``_restart_lock_for(name)`` with
        an in-lock re-check so a watchdog respawn between the reconcile
        decision and this call cannot double-spawn. Calls
        :meth:`start_process` (which does NOT take the per-name lock) rather
        than :meth:`start_process_by_name` — the latter would re-acquire the
        same non-reentrant lock and deadlock, and lacks the scope/mode
        transforms. Under the lock it also re-cancels any restart task that
        was re-armed during the pre-lock window (matching
        :meth:`stop_process_by_name`) so no orphaned delayed-restart survives
        the start. After a successful spawn it re-arms native-process
        monitoring so a reconcile-started PROCESS publisher is supervised
        exactly like a boot-started one, and records the applied nonce.
        ``start_process`` unparks only on success, so a failed start of a
        parked process keeps its parked marker.

        Args:
            config: The owned config to start.
            classification: Optional classification already computed for this config.
            registry_catalog: Optional loop-local immutable registry snapshot.
            observed_stop_generation: Stop counter captured by a wider
                stop/start transaction. When omitted, capture it on entry.

        Returns:
            True when the process was actually spawned; False when an in-lock
            re-check found it already running (so a caller does NOT mark a
            restart nonce applied on a no-op).
        """
        name = config.name
        if observed_stop_generation is None:
            observed_stop_generation = self._stop_request_generation.get(name, 0)
        async with self._restart_lock_for(name):
            if name in self.started_processes:
                return False
            if self._adopt_terminal_reconcile_generation(config):
                return False
            resolved = await self._resolve_reconcile_start_input(
                config,
                classification,
                registry_catalog,
            )
            if resolved is None:
                return False
            if self._stop_request_generation.get(name, 0) != observed_stop_generation:
                return False
            if self._adopt_terminal_reconcile_generation(config):
                return False
            started = await self._start_resolved_reconcile_locked(
                config,
                resolved,
                observed_stop_generation,
            )
            if not started:
                return False
        self._start_native_process_monitoring()
        return True

    async def _reconcile_restart(
        self,
        config: ProcessConfigModel,
        classification: StrategyProcessClassification | None = None,
        registry_catalog: StrategyProcessRegistryCatalog | None = None,
    ) -> bool:
        """Bounce a process for an operator restart (its ``restart_nonce`` moved).

        Re-attests the exact current Setting under the per-name lock before
        cancelling recovery or stopping a live predecessor. It re-attests
        after every awaiting cancellation/stop boundary, then starts through
        the lock-owned resolved primitive. A concurrent explicit stop wins by
        advancing the stop-generation fence outside the lock. The new nonce
        is marked applied only after a successful spawn, or when the same
        generation already has a terminal marker.

        Args:
            config: The owned config to bounce.
            classification: Optional classification already computed for this config.
            registry_catalog: Optional loop-local immutable registry snapshot.

        Returns:
            True when the requested generation is applied; False when a stale
            Setting or competing stop rejected it without a successor.
        """
        name = config.name
        observed_stop_generation = self._stop_request_generation.get(name, 0)
        async with self._restart_lock_for(name):
            attested = await self._attest_reconcile_restart_locked(
                config,
                classification,
                registry_catalog,
                observed_stop_generation,
            )
            if isinstance(attested, bool):
                return attested
            self._rearm_reconcile_failure_budget_for_nonce(config)
            self._restart_attempts.pop(name, None)
            self._total_failed_restarts.pop(name, None)
            await self._cancel_restart_tasks_locked(name)
            attested = await self._attest_reconcile_restart_locked(
                config,
                classification,
                registry_catalog,
                observed_stop_generation,
            )
            if isinstance(attested, bool):
                return attested
            live_task = self.process_tasks.get(name)
            if name in self.started_processes or (live_task is not None and not live_task.done()):
                observed_stop_generation += 1
                self._stop_request_generation[name] = observed_stop_generation
                self._desired_state[name] = _DesiredState.STOPPED
                stop_result, was_strategy = await self._stop_process_by_name_locked(name)
                if stop_result.status is StopProcessStatusEnum.SUCCESS:
                    await self._emit_summary_snapshot()
                    if was_strategy:
                        await self._emit_strategy_list_snapshot()
                attested = await self._attest_reconcile_restart_locked(
                    config,
                    classification,
                    registry_catalog,
                    observed_stop_generation,
                )
                if isinstance(attested, bool):
                    return attested
            started = await self._start_resolved_reconcile_locked(
                config,
                attested,
                observed_stop_generation,
            )
        if started:
            self._start_native_process_monitoring()
        return started

    async def _register_reconcile_start_failure(
        self,
        config: ProcessConfigModel,
        *,
        skip_if_running: bool = False,
        expected_launch_generation: int | None = None,
    ) -> None:
        """Count one failed reconcile-driven start; park after the budget.

        After ``_RECONCILE_START_FAILURE_BUDGET`` consecutive failures the
        name is parked — the same level-triggered operator signal the
        watchdog give-up uses — which the §3 matrix then treats as a no-op,
        ending the churn. Parking also runs :meth:`_clear_watchdog_state`,
        exactly like the watchdog's own give-up in
        :meth:`_maybe_schedule_restart`: a failed start can leave armed
        desired-RUNNING / respawn-config residue behind (and a partially
        started run's completion callback may still fire later), and
        without the clear the watchdog would happily respawn a name the
        budget just parked. The clear also drops this helper's own
        counters, ending the episode.

        The whole decision runs under ``_restart_lock_for(name)``, and the
        park additionally cancels any pending delayed-restart via
        :meth:`_cancel_restart_tasks_locked`: every caller sits OUTSIDE
        the per-name lock (an exception or ``wait_for`` cancellation has
        already released :meth:`_reconcile_start_owned`'s hold), so a
        concurrent watchdog :meth:`_maybe_schedule_restart` could
        otherwise slip in between the failure and the clear, schedule a
        delayed restart from the stale desired-RUNNING/config residue,
        and — because :meth:`_clear_watchdog_state` pops
        ``_restart_tasks`` WITHOUT cancelling — leave an untracked
        sleeper that later respawns a name the budget just parked (or
        double-spawns after an operator recovery). Under the lock the
        watchdog either ran first (its task is cancelled here) or runs
        after (and finds no config residue, so it no-ops).

        When the failing convergence was an operator restart, the nonce
        is ALSO recorded as applied: this deliberately relaxes the
        applied-only-on-success rule after the budget, because an
        unapplied nonce takes priority over the parked marker in
        :meth:`_reconcile_one` and would bounce the parked process on
        every tick forever. Recovery is the standard parked flow: fix the
        config and request a restart — a FRESH nonce re-arms a full
        budget (see the nonce-change reset in :meth:`_reconcile_one`).

        Args:
            config: The owned config whose reconcile convergence just
                failed (a raised start OR a timed-out, cancelled attempt).
            skip_if_running: Ignore a superseded start/timeout failure when a
                newer successor is already live by the time the name lock is
                acquired. Classification failures leave this false because an
                invalid desired config must still be accounted while an older
                instance runs.
            expected_launch_generation: Ignore a stale classification failure
                when another start advanced the name's launch generation before
                accounting acquired the lock.
        """
        name = config.name
        async with self._restart_lock_for(name):
            if (
                expected_launch_generation is not None
                and self._launch_generation.get(name, 0) != expected_launch_generation
            ):
                self._reconcile_start_failures.pop(name, None)
                return
            if skip_if_running and name in self.started_processes:
                self._reconcile_start_failures.pop(name, None)
                return
            failures = self._reconcile_start_failures.get(name, 0) + 1
            self._reconcile_start_failures[name] = failures
            if failures < _RECONCILE_START_FAILURE_BUDGET:
                return
            await self._cancel_restart_tasks_locked(name)
            self._park(name)
            if config.restart_nonce is not None:
                self._last_applied_restart_nonce[name] = config.restart_nonce
            self._clear_watchdog_state(name)
        logger.warning(
            "reconcile: '{}' parked after {} consecutive failed convergence attempts; "
            "fix the config and request a restart to recover",
            name,
            failures,
        )

    async def _reconcile_one(
        self,
        config: ProcessConfigModel,
        classification: StrategyProcessClassification | None = None,
        registry_catalog: StrategyProcessRegistryCatalog | None = None,
    ) -> None:
        """Converge a single owned process to its DB desired state (§3 matrix).

        The restart-nonce baseline is seeded at boot (:meth:`_record_applied_nonce`
        after the boot start), so any ``restart_nonce`` here that differs from
        the recorded one — including a first-ever operator restart of a parked
        or running process — is a genuine restart request and bounces.

        Every non-noop decision is logged with its reason (start / stop /
        bounce) so an operator can attribute a lifecycle action to the
        reconcile loop rather than the watchdog or a manual call.
        Consecutive start failures are counted per name and park it after
        ``_RECONCILE_START_FAILURE_BUDGET`` attempts
        (:meth:`_register_reconcile_start_failure`); a CHANGED restart
        nonce re-arms a full budget so an operator retry is never starved
        by an earlier config's failures.

        Args:
            config: An owned process config (caller has already checked
                :meth:`autostart_includes`).
            classification: Optional classification already computed for this config.
            registry_catalog: Optional loop-local immutable registry snapshot.
        """
        name = config.name
        running = name in self.started_processes
        if not config.enabled:
            if (
                running
                or self._has_pending_restart(name)
                or self.is_parked(name)
                or self._desired_state.get(name) is _DesiredState.RUNNING
            ):
                logger.info("reconcile: stopping '{}' (disabled in desired-state)", name)
                await self.stop_process_by_name(name)
            self._reconcile_start_failures.pop(name, None)
            self._terminal_no_restart_generation.pop(name, None)
            return
        if self._adopt_terminal_reconcile_generation(config):
            return
        nonce = config.restart_nonce
        if nonce is not None and self._last_applied_restart_nonce.get(name) != nonce:
            logger.info("reconcile: bouncing '{}' (restart nonce advanced)", name)
            try:
                applied = await self._reconcile_restart(
                    config,
                    classification,
                    registry_catalog,
                )
            except Exception:
                await self._register_reconcile_start_failure(
                    config,
                    skip_if_running=True,
                )
                raise
            if applied:
                self._reconcile_start_failures.pop(name, None)
            return
        if running:
            self._reconcile_start_failures.pop(name, None)
            return
        if (
            self.is_parked(name)
            or self._has_pending_restart(name)
            or self._terminal_no_restart_generation.get(name) == self._config_generation(config)
        ):
            return
        logger.info("reconcile: starting '{}' (enabled and stopped)", name)
        try:
            await self._reconcile_start_owned(
                config,
                classification,
                registry_catalog,
            )
        except Exception:
            await self._register_reconcile_start_failure(
                config,
                skip_if_running=True,
            )
            raise
        self._reconcile_start_failures.pop(name, None)

    def _rearm_reconcile_failure_budget_for_nonce(self, config: ProcessConfigModel) -> None:
        """Reset consecutive convergence failures for one fresh restart nonce."""
        nonce = config.restart_nonce
        if nonce is None or self._reconcile_attempted_nonce.get(config.name) == nonce:
            return
        self._reconcile_attempted_nonce[config.name] = nonce
        self._reconcile_start_failures.pop(config.name, None)

    def _skip_unchanged_parked_reconcile(self, config: ProcessConfigModel) -> bool:
        """Return whether an unchanged parked config remains watchdog-owned."""
        return (
            config.enabled
            and self.is_parked(config.name)
            and (
                config.restart_nonce is None
                or self._last_applied_restart_nonce.get(config.name) == config.restart_nonce
            )
        )

    def _has_local_reconcile_residue(self, name: str) -> bool:
        """Return whether this launcher still owns runtime state for ``name``."""
        task = self.process_tasks.get(name)
        return (
            name in self.started_processes
            or (task is not None and not task.done())
            or self._desired_state.get(name) is _DesiredState.RUNNING
            or self._has_pending_restart(name)
            or self.is_parked(name)
        )

    async def _handle_reconcile_scope_failure(
        self,
        config: ProcessConfigModel,
        registry_catalog: StrategyProcessRegistryCatalog,
        *,
        reconcile_started: bool,
        observed_launch_generation: int,
        error: StrategyScopeError,
    ) -> None:
        """Account and log one fail-closed desired-state classification error."""
        conservative_config = _with_effective_process_role_for_read(
            config,
            registry_catalog,
        )
        conservative_owner = self.autostart_includes(conservative_config)
        has_local_residue = self._has_local_reconcile_residue(config.name)
        if not conservative_owner:
            await self._release_foreign_reconcile_ownership(conservative_config)
            if has_local_residue or reconcile_started:
                logger.error(
                    "Reconcile of '{}' failed classification; releasing "
                    "foreign-owned local residue: {}",
                    config.name,
                    error,
                )
                return
            logger.debug(
                "Reconcile ignored externally owned '{}' with invalid classification: {}",
                config.name,
                error,
            )
            return
        if config.enabled and not reconcile_started:
            self._rearm_reconcile_failure_budget_for_nonce(config)
            await self._register_reconcile_start_failure(
                conservative_config,
                expected_launch_generation=observed_launch_generation,
            )
        logger.error(
            "Reconcile of '{}' failed classification (skipped): {}",
            config.name,
            error,
        )

    async def _release_foreign_reconcile_ownership(
        self,
        config: ProcessConfigModel,
    ) -> None:
        """Stop local residue after an enabled config moves to another owner."""
        name = config.name
        try:
            await asyncio.wait_for(
                self._release_foreign_reconcile_ownership_if_current(name),
                _RECONCILE_ONE_TIMEOUT_S,
            )
        except TimeoutError:
            logger.error(
                "Foreign-ownership release of '{}' timed out after {}s (cancelled, skipped)",
                name,
                _RECONCILE_ONE_TIMEOUT_S,
            )
        except Exception as exc:
            logger.error(
                "Foreign-ownership release of '{}' failed (skipped): {}",
                name,
                exc,
            )

    async def _load_current_persisted_snapshot(
        self,
        name: str,
    ) -> _PersistedProcessSnapshot | None:
        """Reload and normalize one exact active process Setting."""
        serialized_value = await self._load_process_setting_value_by_name(name)
        if serialized_value is None:
            return None
        registry = get_registered_processes()
        config = resolve_process_config_setting(
            name,
            serialized_value,
            registry.get(name),
        )
        if config is not None:
            config = _normalize_persisted_executor_boundary(config, registry)
        return _PersistedProcessSnapshot(
            serialized_value=serialized_value,
            config=config,
        )

    async def _current_persisted_config_is_locally_owned(self, name: str) -> bool:
        """Return whether the latest enabled row still belongs to this launcher."""
        snapshot = await self._load_current_persisted_snapshot(name)
        if snapshot is None or snapshot.config is None or not snapshot.config.enabled:
            return False
        registry_catalog = build_strategy_process_registry_catalog()
        try:
            effective, _classification = _classify_effective_process_config(
                snapshot.config,
                registry_catalog,
            )
        except StrategyScopeError:
            effective = _with_effective_process_role_for_read(
                snapshot.config,
                registry_catalog,
            )
        return self.autostart_includes(effective)

    async def _release_foreign_reconcile_ownership_if_current(
        self,
        name: str,
    ) -> None:
        """Release residue only while the latest persisted row remains foreign."""
        async with self._restart_lock_for(name):
            if await self._current_persisted_config_is_locally_owned(name):
                logger.info(
                    "Foreign-ownership release of '{}' dropped: the latest config is local",
                    name,
                )
                return
            self._stop_request_generation[name] = self._stop_request_generation.get(name, 0) + 1
            self._reconcile_start_failures.pop(name, None)
            self._terminal_no_restart_generation.pop(name, None)
            if not self._has_local_reconcile_residue(name):
                return
            logger.info(
                "reconcile: stopping '{}' (desired config moved to another coordinator)",
                name,
            )
            self._desired_state[name] = _DesiredState.STOPPED
            result, was_strategy = await self._stop_process_by_name_locked(name)
        if result.status is StopProcessStatusEnum.SUCCESS:
            await self._emit_summary_snapshot()
            if was_strategy:
                await self._emit_strategy_list_snapshot()

    async def _reconcile_desired_state_config(
        self,
        config: ProcessConfigModel,
        registry_catalog: StrategyProcessRegistryCatalog,
    ) -> None:
        """Converge one configured row inside its timeout and fault boundary."""
        observed_launch_generation = self._launch_generation.get(config.name, 0)
        if self._skip_unchanged_parked_reconcile(config):
            conservative_config = _with_effective_process_role_for_read(
                config,
                registry_catalog,
            )
            if not self.autostart_includes(conservative_config):
                await self._release_foreign_reconcile_ownership(
                    conservative_config,
                )
            return
        effective_config = config
        reconcile_started = False
        try:
            if not config.enabled:
                reconcile_started = True
                await asyncio.wait_for(
                    self._reconcile_one(config, None, registry_catalog),
                    _RECONCILE_ONE_TIMEOUT_S,
                )
                return
            effective_config, classification = _classify_effective_process_config(
                config,
                registry_catalog,
            )
            if not self.autostart_includes(effective_config):
                await self._release_foreign_reconcile_ownership(
                    effective_config,
                )
                return
            reconcile_started = True
            await asyncio.wait_for(
                self._reconcile_one(
                    effective_config,
                    classification,
                    registry_catalog,
                ),
                _RECONCILE_ONE_TIMEOUT_S,
            )
        except TimeoutError:
            if effective_config.enabled:
                await self._register_reconcile_start_failure(
                    effective_config,
                    skip_if_running=True,
                )
            logger.error(
                "Reconcile of '{}' timed out after {}s (cancelled, skipped)",
                effective_config.name,
                _RECONCILE_ONE_TIMEOUT_S,
            )
        except StrategyScopeError as exc:
            await self._handle_reconcile_scope_failure(
                config,
                registry_catalog,
                reconcile_started=reconcile_started,
                observed_launch_generation=observed_launch_generation,
                error=exc,
            )
        except Exception as exc:
            logger.error("Reconcile of '{}' failed (skipped): {}", config.name, exc)

    async def reconcile_desired_state(self) -> None:
        """Converge owned processes to the DB desired-state (enabled / nonce).

        The periodic reconcile a remote coordinator runs (~every 10s): reads
        live desired-state from :meth:`get_process_configs` and, for each
        config THIS node owns (:meth:`autostart_includes`), applies the §3
        state matrix — start an enabled-but-stopped process (unless it is
        parked or mid-backoff, which the watchdog owns), stop a
        disabled-but-running/pending/parked one, and bounce a process whose
        ``restart_nonce`` advanced. Each process is fail-soft (a bad config
        never stalls the others) AND time-bounded: one convergence is
        cancelled after ``_RECONCILE_ONE_TIMEOUT_S`` so a wedged
        ``instance.stop()`` cannot hold ``_reconcile_lock`` forever and
        silently disable both the periodic loop and the nudge listener,
        which awaits the same lock. A timed-out enabled start/restart
        convergence counts toward the SAME failure budget as a raised one
        (:meth:`_register_reconcile_start_failure`) — cancellation cannot
        stop work already handed to an executor thread, so a perpetually
        hanging start could otherwise orphan a copy per tick forever; the
        budget bounds that to a handful before the parked signal ends the
        loop. Serialized by ``_reconcile_lock`` so it never overlaps
        itself; the P2 nudge fast path simply queues on the lock and runs
        a fresh full pass right after the current one.
        """
        async with self._reconcile_lock:
            configs = await self.get_process_configs()
            registry_catalog = build_strategy_process_registry_catalog()
            for config in configs:
                await self._reconcile_desired_state_config(config, registry_catalog)

    async def wait_for_feed_publisher_failure(self) -> str:
        """Block until the watchdog escalates a feed publisher, then name it.

        Resolves only when the watchdog exhausts the restart budget for a
        CORE market-data publisher (see :meth:`_escalate_restart`) — i.e.
        a publisher that keeps dying (non-zero exit / unhandled exception,
        e.g. kraken_equities crashing during the NYSE-open burst) and
        cannot be healed by per-process restarts. A clean exit-0 under an
        ALWAYS policy is restarted without ever touching the escalation
        counters, so the paper publisher's benign live-mode idle-exit can
        never wake this method. The feed entrypoint treats the returned
        name as fatal and exits non-zero so the orchestrator restarts the
        whole container as a last resort.

        Returns:
            The name of the publisher whose restart budget was exhausted.
        """
        await self._feed_failure_event.wait()
        return self._feed_failed_publisher

    PER_WALLET_REGISTRY_FIXED_FIELDS: frozenset[str] = frozenset(
        {"class", "class_path", "method", "role", "lifecycle", "tags", "restart_policy"}
    )
    """Fields whose values come exclusively from the registry decorator.

    Setting attempts to override these are logged and ignored when
    building per-wallet instance configs. The Setting captures
    operator-tunable runtime config; class identity / role / lifecycle
    / tags / restart_policy are wired by ``@register_process`` and must
    not drift across instances of the same exchange.
    """

    async def _load_template_setting(self, template_name: str) -> dict[str, Any]:
        """Read the active ``process_<template_name>`` Setting value.

        Returns the parsed JSON dict on success. Returns an empty dict
        when the row is absent, the JSON cannot be parsed, or the
        top-level value is not an object. Caller treats empty dict as
        "fall back to registry defaults".

        Args:
            template_name: Process template name (e.g. ``executor_kraken``).

        Returns:
            Parsed Setting JSON dict, or empty dict on absence/parse error.
        """
        repository = get_repository(self.settings.db_url)
        config_key = f"process_{template_name}"
        async with repository.session() as session:
            result = await session.execute(
                select(Setting).where(Setting.key == config_key, *where_active_now(Setting))
            )
            setting = result.scalar_one_or_none()
        if setting is None:
            return {}
        try:
            parsed = json.loads(setting.value)
        except json.JSONDecodeError as exc:
            logger.warning(
                "Per-wallet instance build: failed to parse Setting '{}': {}; "
                "falling back to registry defaults",
                config_key,
                exc,
            )
            return {}
        if not isinstance(parsed, dict):
            logger.warning(
                "Per-wallet instance build: Setting '{}' is not a JSON object "
                "(got {}); falling back to registry defaults",
                config_key,
                type(parsed).__name__,
            )
            return {}
        return parsed

    def _resolve_per_wallet_mode(
        self,
        template_name: str,
        template_config: dict[str, Any],
        entry: ProcessRegistryEntry,
    ) -> ProcessMode:
        """Resolve the execution mode for a per-wallet instance.

        Template Setting may override mode. Invalid values fall back to
        the registry default with a warning rather than aborting the
        instance build.
        """
        template_mode = template_config.get("mode")
        if template_mode is None:
            return entry.mode
        try:
            return resolve_mode(template_mode, template_name)
        except ValueError as exc:
            logger.warning(
                "Per-wallet instance build for '{}': invalid Setting mode '{}' ({}); "
                "falling back to registry mode '{}'",
                template_name,
                template_mode,
                exc,
                entry.mode,
            )
            return entry.mode

    def _build_per_wallet_instance_config(
        self,
        exchange: str,
        wallet_public_id: str,
        entry: ProcessRegistryEntry,
        template_config: dict[str, Any],
    ) -> ProcessConfigModel:
        """Merge registry + template Setting + per-wallet overlay.

        Precedence (lowest → highest):

        1. Registry entry: ``class_path``, ``method``, ``role``,
           ``lifecycle``, ``tags`` are immutable. ``mode`` and
           ``parameters_schema`` provide defaults.
        2. Template ``process_executor_<exchange>`` Setting: may override
           ``parameters``, ``note``, ``parameters_schema``, ``mode``.
           Setting attempts to override registry-fixed fields are logged
           and dropped (registry wins).
        3. Per-instance overlay: ``name = executor_<exchange>_w<short>``,
           ``enabled = True`` (templates are config-only, never runnable),
           ``parameters["wallet_public_id"] = wallet_public_id`` (any
           template-side leak of the same key is stripped first).

        ``restart_nonce`` is INTENTIONALLY not carried onto per-wallet
        instances: they have no ``process_<name>`` Setting row and are
        never desired-state reconcile targets (the control-plane PATCH
        rejects them), so a synthesized instance is always ``None`` — it
        has never been restarted through the control plane.

        Args:
            exchange: Exchange identifier (e.g. ``kraken``, ``paper``).
            wallet_public_id: Wallet UUID7. First 12 hex chars become
                the instance name suffix.
            entry: Registry entry for ``executor_<exchange>``. Mandatory.
            template_config: Parsed ``process_executor_<exchange>``
                Setting JSON dict. Empty dict when no Setting row is
                active.

        Returns:
            Fully resolved per-wallet ``ProcessConfigModel``.
        """
        template_name = f"executor_{exchange}"
        rejected = sorted(self.PER_WALLET_REGISTRY_FIXED_FIELDS & template_config.keys())
        if rejected:
            logger.warning(
                "Per-wallet instance build for '{}': ignoring Setting overrides for {} "
                "(registry values are authoritative)",
                template_name,
                rejected,
            )
        template_parameters_raw = template_config.get("parameters", {})
        if isinstance(template_parameters_raw, dict):
            template_parameters: dict[str, Any] = {
                key: value
                for key, value in template_parameters_raw.items()
                if key != "wallet_public_id"
            }
        else:
            template_parameters = {}
        parameters: JsonObject = {
            **template_parameters,
            "wallet_public_id": wallet_public_id,
        }
        template_note = template_config.get("note")
        if isinstance(template_note, str) and template_note:
            note: str | None = template_note
        else:
            note = f"Per-wallet executor for exchange={exchange} wallet={wallet_public_id}"
        mode = self._resolve_per_wallet_mode(template_name, template_config, entry)
        template_schema = template_config.get("parameters_schema")
        if isinstance(template_schema, dict):
            parameters_schema: JsonObject | None = template_schema
        else:
            parameters_schema = entry.parameters_schema
        wallet_short = compute_wallet_short(wallet_public_id)
        instance_name = f"executor_{exchange}_w{wallet_short}"
        return ProcessConfigModel(
            name=instance_name,
            enabled=True,
            mode=mode,
            class_path=entry.class_path,
            method=entry.method,
            parameters=parameters,
            note=note,
            lifecycle=entry.lifecycle,
            role=entry.role,
            restart_policy=entry.restart_policy,
            tags=entry.tags,
            parameters_schema=parameters_schema,
        )

    def _should_skip_mint_wallet_executor(
        self,
        credential: WalletCredentialRow,
        topology: ExecutorTopology,
    ) -> bool:
        """Log and apply the shared executor disposition for one credential.

        Args:
            credential: Active wallet credential being considered.
            topology: Shared resolved executor topology.

        Returns:
            Whether this credential must not receive an executor.
        """
        disposition = topology.disposition_for(credential)
        if disposition == ExecutorCredentialDisposition.RUN:
            return False
        if disposition == ExecutorCredentialDisposition.MINT_WALLET_ONLY_EXCHANGE_HOLDER:
            logger.warning(
                f"Per-wallet spawner: mint-pin wallet={credential['wallet_public_id']} "
                f"is the ONLY {credential['exchange']} wallet — spawning its executor "
                "anyway (refusing to leave the exchange without any executor; check "
                "kraken_equities_realtime_wallet_public_id, it may point at the "
                "trading wallet)"
            )
            return False
        logger.info(
            f"Per-wallet spawner: skipping wallet={credential['wallet_public_id']} "
            f"exchange={credential['exchange']} — pinned equities token-mint wallet "
            "(nonce isolation: the mint identity never runs order executors)"
        )
        return True

    def _record_per_wallet_spawn_outcome(
        self,
        credential: WalletCredentialRow,
        outcome: _PerWalletSpawnOutcome,
        failed_core_names: list[str],
    ) -> int:
        """Record one spawn outcome and return its successful-spawn count."""
        if outcome.error is None:
            return 1
        logger.error(
            f"Per-wallet spawner: failed to start '{outcome.instance_name}' "
            f"for wallet={credential['wallet_public_id']}: {outcome.error}"
        )
        if (
            outcome.entry.role is ProcessRoleEnum.CORE
            and outcome.entry.lifecycle is ProcessLifecycleEnum.LONG_RUNNING
        ):
            failed_core_names.append(outcome.instance_name)
        return 0

    async def _spawn_one_per_wallet_instance(
        self,
        credential: WalletCredentialRow,
        template_configs: dict[str, dict[str, Any]],
        persisted_instance_names: set[str],
    ) -> _PerWalletSpawnOutcome | None:
        """Attempt one per-wallet spawn; return ``None`` when skipped.

        The outcome captures the resolved ``instance_name`` and registry
        ``entry`` plus the optional ``error`` from
        :meth:`start_process`. The caller uses ``error`` + ``entry``
        to decide whether a CORE/LONG_RUNNING failure should escalate
        to :class:`CoreProcessStartupError`.

        This boot-time spawn path is LOCK-FREE by design: it runs once
        during startup, sequentially per credential, BEFORE the
        native-process monitor is armed, so it cannot race a watchdog
        respawn. The operator-triggered manual path
        (:meth:`start_per_wallet_instance_by_name`) takes the per-name
        lock instead.

        Returns:
            ``None`` when the credential is skipped (template missing
            or instance already running). Otherwise a populated
            outcome — ``error=None`` on success, exception otherwise.
        """
        exchange = credential["exchange"]
        wallet_public_id = credential["wallet_public_id"]
        template_name = f"executor_{exchange}"
        registry = get_registered_processes()
        entry = registry.get(template_name)
        if entry is None:
            logger.warning(
                f"Per-wallet spawner: template '{template_name}' not "
                f"registered, skipping wallet={wallet_public_id}"
            )
            return None
        wallet_short = compute_wallet_short(wallet_public_id)
        instance_name = f"executor_{exchange}_w{wallet_short}"
        if instance_name in self.started_processes:
            logger.info(f"Per-wallet spawner: instance '{instance_name}' already running, skipping")
            return None
        if instance_name in persisted_instance_names:
            return _PerWalletSpawnOutcome(
                instance_name=instance_name,
                entry=entry,
                error=ValueError(
                    "synthetic executor identity conflicts with a persisted "
                    "process configuration"
                ),
            )
        if exchange not in template_configs:
            template_configs[exchange] = await self._load_template_setting(template_name)
        instance_config = self._build_per_wallet_instance_config(
            exchange=exchange,
            wallet_public_id=wallet_public_id,
            entry=entry,
            template_config=template_configs[exchange],
        )
        self.instance_configs[instance_name] = instance_config
        try:
            self._arm_desired_running(instance_name)
            await self._start_process_across_commit(instance_config)
        except Exception as exc:
            self.instance_configs.pop(instance_name, None)
            return _PerWalletSpawnOutcome(instance_name=instance_name, entry=entry, error=exc)
        logger.info(f"Per-wallet spawner: started '{instance_name}' for wallet={wallet_public_id}")
        return _PerWalletSpawnOutcome(instance_name=instance_name, entry=entry, error=None)

    @staticmethod
    async def _load_persisted_executor_instance_names(repository: object) -> set[str]:
        """Return active synthetic instance names claimed by persisted Settings."""
        if not isinstance(repository, SQLAlchemyRepository):
            return set()
        async with repository.session() as session:
            result = await session.execute(
                select(Setting.key).where(
                    Setting.key.startswith("process_executor_", autoescape=True),
                    *where_active_now(Setting),
                )
            )
        return {
            key.removeprefix("process_")
            for key in result.scalars().all()
            if isinstance(key, str) and is_executor_instance(key.removeprefix("process_"))
        }

    async def spawn_per_wallet_executors(self) -> int:
        """Spawn one executor instance per active ``wallet_credentials`` row.

        Queries ``wallet_credentials`` for every active row and starts a
        per-wallet executor instance for each ``(exchange,
        wallet_public_id)`` pair via :meth:`start_process`. The dynamic
        process name is ``executor_{exchange}_w{wallet_short}`` where
        ``wallet_short`` is the last 12 hex characters of the wallet
        UUID7 (the random portion — see
        :mod:`snapper.core.wallet_short`).

        Each per-wallet ``ProcessConfigModel`` is built by
        :meth:`_build_per_wallet_instance_config`, which merges the
        registry decorator metadata with the active template Setting
        ``process_executor_<exchange>``. The Setting may tune
        ``parameters``, ``note``, ``parameters_schema``, ``mode`` for
        all wallets sharing an exchange; ``class_path``, ``method``,
        ``role``, ``lifecycle``, ``tags`` are fixed by the registry.

        Templates themselves are config-only and never run directly:
        :meth:`get_process_configs` forces ``enabled=False`` on every
        executor template at read time, and both
        :meth:`start_process_by_name` and the REST start endpoint
        reject bare template names. Executors therefore only ever run
        as per-wallet instances — spawned here at boot or manually via
        :meth:`start_per_wallet_instance_by_name`. Each per-wallet
        instance joins the same exchange-prefix topic subscription and
        the wallet filter on
        :meth:`ExchangeExecutorService._is_for_my_wallet` keeps
        cross-wallet messages from spilling into the wrong instance.

        The spawner skips any exchange whose template class is not
        registered (e.g. an exchange-specific build that omits
        ``executor_paper`` from registry). It also catches
        per-instance startup failures and continues scanning the next
        wallet so every outcome is logged with full context. After that
        scan, any failed LONG_RUNNING CORE instance aborts boot through
        the aggregated :class:`CoreProcessStartupError`; non-CORE
        failures remain fail-soft.

        Returns:
            Number of executor instances successfully started. Zero
            when no credentials exist (e.g. fresh DB before
            ``seed_default_multi_tenant`` runs) or when no exchange
            templates are registered.

        Raises:
            CoreProcessStartupError: If any LONG_RUNNING CORE per-wallet
                executor instance fails to start. Mirrors
                :meth:`start_all_processes` semantics so a missing
                credential row or boot-time CORE failure does not
                silently leave the system without a critical executor.
        """
        repository = get_repository(self.settings.db_url)
        try:
            credentials = await repository.list_active_wallet_credentials(as_of=datetime.now(UTC))
        except Exception as exc:
            logger.error(f"Failed to query wallet_credentials for spawner: {exc}")
            return 0
        if not credentials:
            logger.info("Per-wallet spawner: no wallet credentials, skipping")
            return 0
        topology = await resolve_executor_topology(
            repository,
            credentials,
            self.settings.kraken_equities_realtime_wallet_public_id,
            lambda: datetime.now(UTC),
        )
        template_configs: dict[str, dict[str, Any]] = {}
        persisted_instance_names = await self._load_persisted_executor_instance_names(repository)
        spawned = 0
        failed_core_names: list[str] = []
        for credential in credentials:
            if self._should_skip_mint_wallet_executor(credential, topology):
                continue
            outcome = await self._spawn_one_per_wallet_instance(
                credential,
                template_configs,
                persisted_instance_names,
            )
            if outcome is None:
                continue
            spawned += self._record_per_wallet_spawn_outcome(credential, outcome, failed_core_names)
        logger.info(f"Per-wallet spawner: started {spawned} per-wallet executor(s)")
        if spawned > 0:
            await self._emit_configured_snapshot()
        if failed_core_names:
            raise CoreProcessStartupError(failed_core_names)
        return spawned

    async def stop_all_processes(self) -> None:
        """Stop all running processes in reverse priority order.

        Cancels asyncio tasks and stops subprocess instances.
        Cleans up state and clears tracking dictionaries.
        """
        for parked in tuple(self._parked_processes):
            self._unpark(parked)
        logger.info("Stopping all processes")
        registry = get_registered_processes()
        tracked_processes = set(self.process_tasks.keys()) | set(self.started_processes.keys())
        if tracked_processes:
            self.expected_terminations.update(tracked_processes)
        for name in set(self._desired_state):
            self._desired_state[name] = _DesiredState.STOPPED
        await self._cancel_restart_tasks_for_shutdown()
        await self._cancel_tracked_tasks_for_shutdown(registry)
        await self._stop_started_instances_for_shutdown(registry)
        self._clear_process_tracking_state()
        logger.info("All processes stopped")
        await self._emit_summary_snapshot()

    async def _cancel_restart_tasks_for_shutdown(self) -> None:
        """Cancel every pending watchdog restart task during full shutdown.

        Cancels each not-yet-done task in :attr:`_restart_tasks` and
        awaits it with ``asyncio.CancelledError`` suppressed so a
        mid-backoff restart never resurrects a process after
        :meth:`stop_all_processes` has marked it STOPPED.
        """
        for restart_task in self._restart_tasks.values():
            if not restart_task.done():
                restart_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await restart_task

    async def _cancel_tracked_tasks_for_shutdown(
        self, registry: dict[str, ProcessRegistryEntry]
    ) -> None:
        """Cancel tracked asyncio tasks in reverse priority order.

        Sorts :attr:`process_tasks` by registry priority (descending,
        defaulting to 50 for unregistered names such as per-wallet
        instances) and cancels each not-yet-done task, awaiting it with
        ``asyncio.CancelledError`` suppressed. Each cancelled name is
        added to :attr:`expected_terminations` so the completion handler
        treats the cancellation as intentional.

        Args:
            registry: Registered process entries keyed by name, used to
                resolve teardown priority.
        """
        tasks_with_priority = [
            (name, task, registry[name].priority if name in registry else 50)
            for name, task in self.process_tasks.items()
        ]
        tasks_with_priority.sort(key=lambda x: x[2], reverse=True)
        for name, task, _priority in tasks_with_priority:
            if not task.done():
                self.expected_terminations.add(name)
                logger.info(f"Cancelling task '{name}'")
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

    async def _stop_started_instances_for_shutdown(
        self, registry: dict[str, ProcessRegistryEntry]
    ) -> None:
        """Stop started process instances in reverse priority order.

        Sorts :attr:`started_processes` by registry priority (descending,
        defaulting to 50 for unregistered names such as per-wallet
        instances) and stops each instance. A failure to stop one
        instance is logged and never blocks the remaining instances.
        Native subprocess children (:class:`ProcessInstanceInfo`)
        additionally get their spawner bookkeeping cleaned up with all
        exceptions suppressed. Each name is added to
        :attr:`expected_terminations` before its stop so the completion
        handler treats the termination as intentional.

        Args:
            registry: Registered process entries keyed by name, used to
                resolve teardown priority.
        """
        processes_with_priority = [
            (name, instance, registry[name].priority if name in registry else 50)
            for name, instance in self.started_processes.items()
        ]
        processes_with_priority.sort(key=lambda x: x[2], reverse=True)
        for name, instance, _priority in processes_with_priority:
            self.expected_terminations.add(name)
            try:
                logger.info(f"Stopping process '{name}'")
                await instance.stop()
            except Exception as e:
                logger.error(f"Error stopping process '{name}': {e}")
            if isinstance(instance, ProcessInstanceInfo):
                with contextlib.suppress(Exception):
                    self.spawner.cleanup(name)

    def _clear_process_tracking_state(self) -> None:
        """Clear every per-process tracking dictionary after full shutdown.

        Resets task/instance maps, lifecycle and config caches,
        expected-termination markers, run tracking, desired-state flags,
        watchdog restart bookkeeping, and process metrics handles so the
        launcher returns to a pristine state after
        :meth:`stop_all_processes`.
        """
        self.started_processes.clear()
        self.process_tasks.clear()
        self.process_lifecycles.clear()
        self.instance_configs.clear()
        self.expected_terminations.clear()
        self.active_runs.clear()
        self.active_run_started_at.clear()
        self._desired_state.clear()
        self._restart_attempts.clear()
        self._total_failed_restarts.clear()
        self._restart_uptime_start.clear()
        self._restart_configs.clear()
        self._persisted_restart_sources.clear()
        self._restart_tasks.clear()
        self._restart_locks.clear()
        self._stop_request_generation.clear()
        self._terminal_no_restart_generation.clear()
        self._finalized_run_ids.clear()
        self._launch_generation.clear()
        self._launch_commit_generation.clear()
        self._process_metrics.clear()
        self._psutil_handles.clear()

    def _try_chain_result(
        self,
        name: str,
        result: Any,
        completed_task: asyncio.Task[object] | None = None,
        run_public_id: str | None = None,
        launch_generation: int | None = None,
    ) -> bool:
        """Chain a task or coroutine result into a new tracked task.

        Chaining continues the SAME logical run, so the chained task
        inherits the originating run's public id. A completion whose
        lineage no longer owns the name must NOT chain: overwriting the
        slot would drop the live successor's only cancellable handle
        (one of the 2026-07-08 zombie's leak paths), and re-tracking
        after a stop would resurrect a deliberately stopped name. Two
        staleness signals, mirroring
        :meth:`_is_superseded_task_completion`: ``active_runs[name]``
        carrying a run other than this lineage's (a successor installed
        its run id before overwriting the task slot), and a tracked slot
        that is not ``completed_task``. Such a stale result is
        cancelled/closed instead of tracked.

        Args:
            name: Process name for tracking.
            result: The result from a completed task.
            completed_task: The task that produced ``result``; identity
                is checked against the tracked slot. ``None`` skips the
                slot-identity check (direct callers own the slot).
            run_public_id: The originating run's public id, propagated
                to the chained task's completion registration.
            launch_generation: The originating lineage's launch attempt
                counter value, propagated unchanged (chaining continues
                the same launch).

        Returns:
            True if the result was chained, False otherwise.
        """
        current_run = self.active_runs.get(name)
        stale = (current_run is not None and current_run != run_public_id) or (
            completed_task is not None and self.process_tasks.get(name) is not completed_task
        )
        if isinstance(result, asyncio.Task):
            result_task: asyncio.Task[object] = result
            if stale:
                logger.warning("Discarding chained task from a superseded instance of '{}'", name)
                result_task.cancel()
                return False
            self.process_tasks[name] = result_task
            self._register_task_completion(name, result_task, run_public_id, launch_generation)
            return True
        if inspect.iscoroutine(result):
            if stale:
                logger.warning(
                    "Discarding chained coroutine from a superseded instance of '{}'", name
                )
                result.close()
                return False
            chained_task = asyncio.create_task(result)
            self.process_tasks[name] = chained_task
            self._register_task_completion(name, chained_task, run_public_id, launch_generation)
            return True
        return False

    def _register_task_completion(
        self,
        name: str,
        task: asyncio.Task[object],
        run_public_id: str | None = None,
        launch_generation: int | None = None,
    ) -> None:
        """Register a done-callback that handles task completion or chains results.

        Args:
            name: Process name for tracking.
            task: The asyncio task to monitor.
            run_public_id: The run public id this task lineage belongs
                to, captured at start time so a late completion of a
                superseded instance can finalize ITS OWN run row without
                touching the successor's ``active_runs`` entry.
            launch_generation: The per-name launch attempt counter value
                this lineage was started under; the watchdog rejects a
                restart decision whose generation is no longer current,
                so a reaped lineage's late completion cannot tombstone a
                successor config even when the successor's own start
                failed before installing any live tracking.
        """

        def _callback(completed_task: asyncio.Task[Any]) -> None:
            """Schedule async completion handling from the task callback."""
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                logger.warning(
                    "Event loop closed before handling completion for process '{}'", name
                )
                return

            async def _handle_completion() -> None:
                """Process completion and chain coroutine/task results."""
                if not completed_task.cancelled():
                    try:
                        result = completed_task.result()
                    except Exception:
                        await self._handle_task_completion(
                            name, completed_task, run_public_id, launch_generation
                        )
                        return
                    if self._try_chain_result(
                        name, result, completed_task, run_public_id, launch_generation
                    ):
                        return
                await self._handle_task_completion(
                    name, completed_task, run_public_id, launch_generation
                )

            loop.create_task(_handle_completion())

        task.add_done_callback(_callback)

    def _sample_process_metrics(self) -> None:
        """Sample RSS + CPU% for every native subprocess child.

        Walks ``started_processes`` and, for each
        :class:`ProcessInstanceInfo` (PROCESS-mode child with a live
        pid), maintains a persistent :class:`psutil.Process` handle keyed
        by process NAME. The handle is (re)created when missing or when
        the live ``ProcessInstanceInfo.pid`` differs from the stored
        handle's pid (a watchdog respawn gives the same name a new pid).
        A persistent handle is required because
        ``cpu_percent(interval=None)`` is non-blocking and returns the
        delta since the previous call on the SAME handle: the first call
        after a (re)start reads ``0.0`` and later calls read the real
        utilisation, mirroring
        :meth:`SystemMetricsSnapshotter._sample_cpu_metrics`.

        Results are stored in :attr:`_process_metrics` as
        ``(rss_bytes, cpu_percent)`` for
        :meth:`build_process_summary_items` to surface on the ZMQ
        summary event. A child that has vanished or become inaccessible
        between ticks (``NoSuchProcess`` / ``AccessDenied`` /
        ``ZombieProcess``) records ``(None, None)`` and its handle is
        pruned so a later respawn mints a fresh one. Thread-mode
        processes are skipped entirely (no entry), so their summary rows
        carry ``None`` metrics. Synchronous: every psutil read is a cheap
        /proc access, and the monitor loop owns the only call site, so
        there is no concurrency to coordinate.
        """
        for name, proc in self.started_processes.items():
            if not isinstance(proc, ProcessInstanceInfo):
                continue
            try:
                handle = self._psutil_handles.get(name)
                if handle is None or handle.pid != proc.pid:
                    handle = psutil.Process(proc.pid)
                    self._psutil_handles[name] = handle
                cpu = handle.cpu_percent(interval=None)
                rss = handle.memory_info().rss
            except psutil.NoSuchProcess, psutil.AccessDenied:
                self._process_metrics[name] = (None, None)
                self._psutil_handles.pop(name, None)
                continue
            self._process_metrics[name] = (rss, cpu)

    def _start_native_process_monitoring(self) -> None:
        """Start the native-process monitor task when PROCESS children exist."""
        existing_monitor = self.process_tasks.get("_native_monitor")
        if existing_monitor and not existing_monitor.done():
            return
        native_processes = {
            name: proc
            for name, proc in self.started_processes.items()
            if isinstance(proc, ProcessInstanceInfo)
        }
        if not native_processes:
            return
        monitor_task = asyncio.create_task(self._monitor_native_processes())
        self.process_tasks["_native_monitor"] = monitor_task
        logger.info("Started native process monitoring")

    async def _monitor_native_processes(self) -> None:
        """Poll native subprocesses for exit, metrics, and summary events."""
        try:
            while True:
                try:
                    await asyncio.sleep(5)
                    native_processes = {
                        name: proc
                        for name, proc in self.started_processes.items()
                        if isinstance(proc, ProcessInstanceInfo)
                    }
                    if not native_processes:
                        logger.info("No more native processes to monitor, stopping monitor")
                        break
                    for name, proc_info in native_processes.items():
                        status = self.spawner.get_status(name)
                        if not status.running:
                            logger.info(f"Native process '{name}' has completed")
                            await self._handle_process_completion(name, proc_info)
                    self._sample_process_metrics()
                    await self._emit_summary_snapshot()
                except asyncio.CancelledError:
                    logger.info("Native process monitoring cancelled")
                    raise
                except Exception as e:
                    logger.error(f"Error in native process monitoring: {e}")
                    await asyncio.sleep(10)
        finally:
            self.process_tasks.pop("_native_monitor", None)

    def _resolve_native_exit_status(
        self,
        name: str,
        exit_code: int | None,
        lifecycle: ProcessLifecycleEnum,
        expected: bool,
    ) -> tuple[ProcessRunStatusEnum, str | None]:
        """Determine run status and error message from native process exit code.

        Args:
            name: Process name for logging.
            exit_code: Process return code.
            lifecycle: Process lifecycle type.
            expected: Whether termination was expected.

        Returns:
            Tuple of (run_status, error_message).
        """
        if exit_code == 0:
            logger.info(f"Native process '{name}' completed successfully")
            if lifecycle is ProcessLifecycleEnum.LONG_RUNNING and not expected:
                logger.warning(
                    "Long-running native process '{}' exited; autostart unchanged",
                    name,
                )
            if lifecycle is ProcessLifecycleEnum.LONG_RUNNING and expected:
                return ProcessRunStatusEnum.CANCELLED, None
            return ProcessRunStatusEnum.SUCCEEDED, None
        if expected:
            logger.info(
                "Native process '{}' stopped gracefully with exit code {}",
                name,
                exit_code,
            )
            return ProcessRunStatusEnum.CANCELLED, None
        logger.error(
            "Native process '{}' failed with exit code {}; autostart unchanged",
            name,
            exit_code,
        )
        return ProcessRunStatusEnum.FAILED, f"exit_code={exit_code}"

    def _restart_lock_for(self, name: str) -> asyncio.Lock:
        """Return the per-name restart lock, creating it on first use.

        Synchronous (no await) so a caller can acquire the lock without a
        suspension point between lookup and ``async with``. The lock
        serializes all restart decisions and fire-time spawn/stop for a
        single name. Per the NO-REENTRANCY RULE only the documented
        callers acquire it, and no caller acquires two different
        name-locks, so there is no cross-name deadlock.

        Args:
            name: Process name the lock guards.

        Returns:
            The (possibly freshly created) ``asyncio.Lock`` for ``name``.
        """
        lock = self._restart_locks.get(name)
        if lock is None:
            lock = asyncio.Lock()
            self._restart_locks[name] = lock
        return lock

    def _clear_watchdog_state(self, name: str) -> None:
        """Drop every watchdog bookkeeping entry for a process.

        The single terminal-cleanup helper. Called on each terminal
        decision (NEVER policy, ON_FAILURE clean exit, ONE_SHOT,
        give-up/escalation, deliberate stop) so a later deliberate
        re-start gets a fresh restart/backstop budget. Never called while
        an in-flight backoff still needs the state. Also drops the
        per-child resource metrics and the persistent psutil handle so a
        dead process never carries stale RSS/CPU into the summary event
        and a respawn under the same name mints a fresh handle.

        The per-name ``_restart_locks`` entry is deliberately NOT popped
        here: popping a lock object while another caller is queued on it
        would let :meth:`_restart_lock_for` mint a SECOND live lock for
        the same name, losing mutual exclusion and permitting a
        double-spawn. The lock is cheap and per-name; it is garbage
        collected only in the fully-drained context of
        :meth:`stop_all_processes`, after every per-name task has been
        cancelled and joined.

        Args:
            name: Process name to forget.
        """
        self._desired_state.pop(name, None)
        self._restart_attempts.pop(name, None)
        self._restart_uptime_start.pop(name, None)
        self._restart_tasks.pop(name, None)
        self._restart_configs.pop(name, None)
        self._persisted_restart_sources.pop(name, None)
        self._total_failed_restarts.pop(name, None)
        self._process_metrics.pop(name, None)
        self._psutil_handles.pop(name, None)
        self._reconcile_start_failures.pop(name, None)
        self._reconcile_attempted_nonce.pop(name, None)

    def _arm_desired_running(self, name: str) -> None:
        """Declare ``name`` desired-RUNNING (the lock-owned transition).

        :meth:`start_process` no longer writes ``desired=RUNNING`` itself;
        the transition belongs here so only deliberate starters
        own it. The lock-holding manual callers
        (:meth:`start_process_by_name`,
        :meth:`start_per_wallet_instance_by_name`) call this UNDER
        ``_restart_lock_for(name)`` so a start cannot clobber a
        concurrent :meth:`stop_process_by_name`'s ``STOPPED`` marker that
        was set during the stop's pre-lock window: the stop and the start
        serialize on the same per-name lock. The boot-time spawners and
        :meth:`_delayed_restart` also call this; they cannot race an
        operator stop (boot runs once, sequentially, before the
        native-process monitor is armed; the respawn already holds the
        lock and has re-checked desired before arming).

        Args:
            name: Logical process name to mark desired-RUNNING.
        """
        self._desired_state[name] = _DesiredState.RUNNING

    async def _cancel_restart_tasks_locked(self, name: str) -> None:
        """Cancel every pending restart task for ``name``, under the lock.

        A defense-in-depth step: a :meth:`stop_process_by_name` runs
        ``await _cancel_pending_restart`` BEFORE acquiring the per-name
        lock, so a manual start that fails and re-arms recovery during
        that pre-lock window can create a fresh :meth:`_delayed_restart`
        task that the stop's :meth:`_clear_watchdog_state` would merely
        POP (not cancel), leaving an orphan sleeper that could later
        respawn against an already-running name. This helper, called AFTER
        the stop has acquired ``_restart_lock_for(name)``, cancels and
        joins any such task so none survives the stop.

        Unlike :meth:`_cancel_pending_restart`, this is safe to run while
        HOLDING the lock: every task it cancels is either sleeping its
        backoff (outside the lock) or queued on the lock ``acquire``, and
        a cancel lands at that suspension point and unwinds WITHOUT ever
        entering the locked body, so the awaited task never contends for
        the lock the caller holds. Because the caller holds the lock, no
        watchdog path can schedule a NEW task while this runs, so the loop
        is bounded and terminates. A single pop-and-cancel suffices (no
        loop): because the caller holds the lock, no watchdog path can
        schedule a SUCCESSOR while this runs — unlike the pre-lock
        :meth:`_cancel_pending_restart`, whose loop must chase a successor
        that a failed respawn schedules during its own await. The caller
        (the stop) is never itself a restart task, so no current-task
        self-cancel can arise.

        Args:
            name: Logical process name whose restart task to cancel.
        """
        pending = self._restart_tasks.pop(name, None)
        if pending is not None and not pending.done():
            pending.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await pending

    def _has_live_restart_task(self, name: str) -> bool:
        """Return whether a delayed restart task is already pending."""
        existing = self._restart_tasks.get(name)
        return existing is not None and not existing.done()

    def _config_generation(self, config: ProcessConfigModel) -> str:
        """Stable fingerprint of the DESIRED-STATE config fields warranting a fresh run.

        The terminal no-restart marker (:attr:`_terminal_no_restart_generation`)
        is keyed by this so that a later config edit — parameters, policy,
        class/method, enabled, lifecycle, role, tags, template, or an operator
        restart nonce — flips the fingerprint and re-arms the reconcile start,
        while an *unchanged* config keeps a benignly-exited process at rest
        instead of being restarted every reconcile tick.

        ``mode`` is included EXCEPT for non-strategy market-data publishers.
        Such a publisher is forced to ``PROCESS`` at start
        (:meth:`_prepare_owned_config_for_start`) but persists as ``THREAD`` in
        the DB, so the config the marker is recorded from (the prepared,
        mode-forced one in ``_restart_configs``) and the config the reconcile
        loop compares against (the raw DB config) would differ only in
        ``mode`` — including it there would make the recorded generation never
        match and defeat the suppression. For a strategy or non-publisher,
        ``mode`` is NOT forced, so it is a genuine desired-state field: a
        ``thread``↔``process`` edit must re-arm the start. Volatile run
        bookkeeping (``public_id`` / ``active_public_id``) is excluded for the
        do-not-perturb reason.

        Args:
            config: The process config the run was (or would be) started from.

        Returns:
            A hex digest fingerprint of the behaviourally-relevant fields.
        """
        payload = json.dumps(
            {
                "enabled": config.enabled,
                "class_path": config.class_path,
                "method": config.method,
                "parameters": config.parameters,
                "restart_policy": str(config.restart_policy),
                "restart_nonce": config.restart_nonce,
                "lifecycle": str(config.lifecycle),
                "role": str(config.role),
                "tags": sorted(config.tags),
                "template": config.template,
                "mode": (
                    None
                    if config.role is not ProcessRoleEnum.STRATEGY
                    and is_market_data_publisher(config.tags)
                    else str(config.mode)
                ),
            },
            sort_keys=True,
            default=str,
        )
        return hashlib.sha256(payload.encode()).hexdigest()

    def _persisted_restart_source(
        self,
        config: ProcessConfigModel,
        *,
        serialized_value: str | None = None,
        registry_catalog: StrategyProcessRegistryCatalog | None = None,
    ) -> _PersistedRestartSource:
        """Build the desired-state snapshot associated with a watchdog config."""
        if registry_catalog is None:
            registry_catalog = build_strategy_process_registry_catalog()
        effective = _with_effective_process_role_for_read(
            config,
            registry_catalog,
        )
        return _PersistedRestartSource(
            configuration_digest=(
                process_configuration_digest(serialized_value)
                if serialized_value is not None
                else None
            ),
            effective_generation=self._config_generation(effective),
        )

    async def _start_process_with_persisted_source(
        self,
        name: str,
        launch_config: ProcessConfigModel,
        source: _PersistedRestartSource,
    ) -> None:
        """Expose a persisted fingerprint and keep its launch cache paired."""
        previous_source = self._persisted_restart_sources.get(name)
        previous_restart_config = self._restart_configs.get(name)
        observed_launch_generation = self._launch_generation.get(name, 0)
        self._persisted_restart_sources[name] = source
        try:
            await self._start_process_across_commit(launch_config)
        except BaseException:
            current_generation = self._launch_generation.get(name, 0)
            if current_generation <= observed_launch_generation:
                if previous_source is None:
                    self._persisted_restart_sources.pop(name, None)
                else:
                    self._persisted_restart_sources[name] = previous_source
                if previous_restart_config is None:
                    self._restart_configs.pop(name, None)
                else:
                    self._restart_configs[name] = previous_restart_config
            raise

    async def _apply_persisted_launch_transaction(
        self,
        resolved: _PersistedRestartRefresh,
        observed_stop_generation: int,
    ) -> bool:
        """Apply one persisted launch across post-commit await failures.

        Args:
            resolved: Exact persisted source and effective launch config.
            observed_stop_generation: Stop fence captured before launch.

        Returns:
            True when the launch committed, False when a concurrent stop won.

        Raises:
            BaseException: A pre-commit failure or any cancellation/control flow.
        """
        name = resolved.persisted_config.name
        observed_launch_generation = self._launch_generation.get(name, 0)
        try:
            await self._start_process_with_persisted_source(
                name,
                resolved.launch_config,
                resolved.source,
            )
        except BaseException as exc:
            stop_overtook = self._restart_spawn_was_overtaken_by_stop(
                name,
                observed_stop_generation,
            )
            settled = await self._settle_interrupted_persisted_launch(
                resolved,
                observed_launch_generation,
                observed_stop_generation,
            )
            if not isinstance(exc, Exception):
                raise
            if stop_overtook:
                return False
            if not settled:
                raise
            logger.warning(
                "Process '{}' crossed its launch commit before post-start failure: {}",
                name,
                exc,
            )
            return True
        if self._restart_spawn_was_overtaken_by_stop(name, observed_stop_generation):
            await self._teardown_started_process(name)
            self._clear_watchdog_state(name)
            return False
        self._record_persisted_lifecycle_outcome(
            resolved.persisted_config,
            resolved.source,
        )
        self._record_applied_nonce(resolved.persisted_config)
        return True

    def _record_exact_persisted_launch_commit(
        self,
        config: ProcessConfigModel,
        source: _PersistedRestartSource,
        observed_launch_generation: int,
    ) -> bool:
        """Record persisted source and nonce after an interrupted exact launch.

        Args:
            config: Persisted configuration whose generation was requested.
            source: Exact persisted source exposed during the launch.
            observed_launch_generation: Launch counter before the attempt.

        Returns:
            True when a newer launch has a retained owner or terminal marker.
        """
        current_generation = self._launch_generation.get(config.name, 0)
        if current_generation <= observed_launch_generation:
            return False
        launch_config = self._restart_configs.get(config.name, config)
        if not self._has_exact_launch_commit(launch_config, current_generation):
            return False
        self._record_persisted_lifecycle_outcome(config, source)
        self._record_applied_nonce(config)
        return True

    def _record_persisted_lifecycle_outcome(
        self,
        config: ProcessConfigModel,
        source: _PersistedRestartSource,
    ) -> None:
        """Retain live source state or normalize a synchronous terminal marker."""
        if self._desired_state.get(config.name) is _DesiredState.RUNNING:
            self._persisted_restart_sources[config.name] = source
        elif config.name in self._terminal_no_restart_generation:
            self._terminal_no_restart_generation[config.name] = source.effective_generation

    @staticmethod
    def _persisted_restart_source_matches(
        previous: _PersistedRestartSource,
        current: _PersistedRestartSource,
    ) -> bool:
        """Return whether a cached prepared config still represents the row."""
        if previous.configuration_digest is not None:
            return previous.configuration_digest == current.configuration_digest
        return previous.effective_generation == current.effective_generation

    async def _refresh_persisted_restart_config(
        self,
        name: str,
        cached_config: ProcessConfigModel,
    ) -> _PersistedRestartRefresh | None:
        """Re-attest ownership and refresh a persisted watchdog config.

        Runtime-only overrides and resolved strategy wallet scope are retained
        while the persisted source is unchanged. Any behaviourally relevant
        Setting change is rebuilt through the normal classification/scope/mode
        path before respawn. Missing, disabled, malformed, or newly foreign
        rows terminate local watchdog ownership; database/read failures raise
        so the normal retry budget remains armed instead of failing open.
        """
        previous_source = self._persisted_restart_sources.get(name)
        if previous_source is None:
            raise RuntimeError(f"Process '{name}' has no persisted restart source")
        snapshot = await self._load_current_persisted_snapshot(name)
        if snapshot is None or snapshot.config is None or not snapshot.config.enabled:
            logger.info(
                "Respawn of '{}' dropped: the latest persisted config is "
                "missing, malformed, or disabled",
                name,
            )
            self._clear_watchdog_state(name)
            return None
        registry_catalog = build_strategy_process_registry_catalog()
        try:
            effective_config, classification = _classify_effective_process_config(
                snapshot.config,
                registry_catalog,
            )
        except StrategyScopeError:
            conservative_config = _with_effective_process_role_for_read(
                snapshot.config,
                registry_catalog,
            )
            if not self.autostart_includes(conservative_config):
                logger.info(
                    "Respawn of '{}' dropped: the latest persisted config is "
                    "conservatively foreign-owned",
                    name,
                )
                self._clear_watchdog_state(name)
                return None
            raise
        if not self.autostart_includes(effective_config):
            logger.info(
                "Respawn of '{}' dropped: the latest persisted config belongs "
                "to another coordinator",
                name,
            )
            self._clear_watchdog_state(name)
            return None
        current_source = self._persisted_restart_source(
            snapshot.config,
            serialized_value=snapshot.serialized_value,
            registry_catalog=registry_catalog,
        )
        launch_config = cached_config
        source_unchanged = self._persisted_restart_source_matches(
            previous_source,
            current_source,
        )
        if not source_unchanged:
            launch_config = await self._prepare_owned_config_for_start(
                effective_config,
                classification,
                registry_catalog,
            )
        elif classification.treat_as_strategy:
            cached_effective, cached_classification = _classify_effective_process_config(
                cached_config,
                registry_catalog,
            )
            launch_config = await self._prepare_owned_config_for_start(
                cached_effective,
                cached_classification,
                registry_catalog,
            )
        if classification.treat_as_strategy:
            confirmed_serialized_value = await self._load_process_setting_value_by_name(name)
            if confirmed_serialized_value is None or process_configuration_digest(
                confirmed_serialized_value
            ) != process_configuration_digest(snapshot.serialized_value):
                raise RuntimeError(
                    f"Process '{name}' configuration changed during scope validation"
                )
        return _PersistedRestartRefresh(
            launch_config=launch_config,
            persisted_config=snapshot.config,
            source=current_source,
        )

    def _record_terminal_no_restart(self, config: ProcessConfigModel) -> None:
        """Tombstone a process the watchdog terminally declined to restart.

        Recorded at each terminal no-restart decision (ONE_SHOT completion,
        NEVER, ON_FAILURE clean exit) so the desired-state reconcile loop does
        not re-start a process that already reached a benign terminal state
        under the CURRENT config generation. Deliberately NOT placed inside
        :meth:`_clear_watchdog_state` — that helper is also called on paths
        that must not tombstone (deliberate stop, escalation), and it would
        outlive the marker's intended lifetime.

        Args:
            config: The config the terminal run was started from.
        """
        source = self._persisted_restart_sources.get(config.name)
        generation = (
            source.effective_generation if source is not None else self._config_generation(config)
        )
        self._terminal_no_restart_generation[config.name] = generation

    def _restart_config_for_status(
        self,
        name: str,
        run_status: ProcessRunStatusEnum,
    ) -> ProcessConfigModel | None:
        """Return the restart config when policy allows a restart."""
        if self._desired_state.get(name) is not _DesiredState.RUNNING:
            return None
        if name in self.expected_terminations:
            return None
        config = self._restart_configs.get(name)
        if config is None:
            return None
        if config.lifecycle is ProcessLifecycleEnum.ONE_SHOT:
            self._record_terminal_no_restart(config)
            self._clear_watchdog_state(name)
            return None
        if config.restart_policy is ProcessRestartPolicyEnum.NEVER:
            logger.info(f"Process '{name}' died; restart_policy=NEVER, not restarting")
            self._record_terminal_no_restart(config)
            self._clear_watchdog_state(name)
            return None
        if (
            config.restart_policy is ProcessRestartPolicyEnum.ON_FAILURE
            and run_status is not ProcessRunStatusEnum.FAILED
        ):
            logger.info(f"Process '{name}' exited cleanly under ON_FAILURE; not restarting")
            self._record_terminal_no_restart(config)
            self._clear_watchdog_state(name)
            return None
        return config

    def _commit_terminal_outcome_before_finalize(
        self,
        name: str,
        run_status: ProcessRunStatusEnum,
        launch_generation: int | None,
    ) -> None:
        """Persist terminal restart intent before fallible run finalization.

        Args:
            name: Completing process name.
            run_status: Resolved terminal run status.
            launch_generation: Exact completing launch generation, when known.
        """
        if launch_generation is not None and self._launch_generation.get(name) != launch_generation:
            return
        self._restart_config_for_status(name, run_status)

    def _record_failed_restart_attempt(
        self,
        name: str,
        healthy: bool,
        long_healthy: bool,
    ) -> None:
        """Update restart counters for a failed process death."""
        if long_healthy:
            self._total_failed_restarts[name] = 0
        self._total_failed_restarts[name] = self._total_failed_restarts.get(name, 0) + 1
        if healthy:
            self._restart_attempts[name] = 0
            return
        self._restart_attempts[name] = self._restart_attempts.get(name, 0) + 1

    def _record_non_failed_restart_attempt(
        self,
        name: str,
        healthy: bool,
        long_healthy: bool,
    ) -> None:
        """Reset restart counters after a non-failed process death."""
        if long_healthy:
            self._total_failed_restarts[name] = 0
        if healthy:
            self._restart_attempts[name] = 0

    def _record_restart_attempt(
        self,
        name: str,
        run_status: ProcessRunStatusEnum,
    ) -> None:
        """Update restart accounting for the just-observed process death."""
        now = _monotonic()
        uptime = now - self._restart_uptime_start.get(name, now)
        healthy = uptime > _RESTART_HEALTHY_UPTIME_S
        long_healthy = uptime > _TOTAL_RESET_UPTIME_S
        if run_status is ProcessRunStatusEnum.FAILED:
            self._record_failed_restart_attempt(name, healthy, long_healthy)
            return
        self._record_non_failed_restart_attempt(name, healthy, long_healthy)

    def _restart_budget_exhausted(self, name: str) -> bool:
        """Return whether the process exhausted its restart budget."""
        return (
            self._restart_attempts.get(name, 0) >= _MAX_RESTART_ATTEMPTS
            or self._total_failed_restarts.get(name, 0) >= _MAX_TOTAL_FAILED_RESTARTS
        )

    def _schedule_delayed_restart(self, name: str) -> None:
        """Schedule the next delayed restart task for a process."""
        attempts = self._restart_attempts.get(name, 0)
        delay = _compute_backoff_delay(name, attempts)
        logger.info(f"Scheduling restart of '{name}' in {delay:.2f}s (attempt {attempts})")
        self._restart_tasks[name] = asyncio.create_task(self._delayed_restart(name, delay))

    async def _maybe_schedule_restart(
        self,
        name: str,
        run_status: ProcessRunStatusEnum,
        completed_task: asyncio.Task[object] | None = None,
        completed_instance: RegisterableProcess | None = None,
        launch_generation: int | None = None,
    ) -> None:
        """Reconcile a dead process toward its desired state (watchdog core).

        Acquires the per-name lock, then immediately bails out as a pure
        no-op when a restart task is already live for the name (the
        live-task guard runs BEFORE any counter/escalation mutation, so a
        re-entrant FAILED completion arriving while a restart sleeps can
        neither burn restart budget nor escalate without a real new
        attempt). It ALSO bails out when the name's tracking is owned by
        a DIFFERENT lineage than the completion that called here (a live
        task other than ``completed_task``, or an instance other than
        ``completed_instance``): the completion handlers await run
        finalization before deciding on a restart, and a reap + successor
        start can land inside that await — without the ownership guard
        the stale decision would evaluate the predecessor's exit status
        against the SUCCESSOR's config and could tombstone or clear the
        successor's watchdog state. Otherwise it decides whether the death
        warrants a restart based on the desired state, the registered
        ``restart_policy``, and the run status. Escalation is driven by
        FAILED deaths ONLY, via two counters: :attr:`_restart_attempts`
        (consecutive short FAILED deaths; reset on a healthy uptime;
        escalate at ``_MAX_RESTART_ATTEMPTS``) and
        :attr:`_total_failed_restarts` (lifetime backstop; reset only on a
        long healthy uptime; escalate at ``_MAX_TOTAL_FAILED_RESTARTS``).
        A clean exit-0 under an ALWAYS policy is restarted but touches
        NEITHER counter, so a healthy cleanly-exiting publisher can never
        trip escalation. When a restart is warranted a delayed respawn
        task is scheduled with the computed backoff.

        Args:
            name: Process name that died.
            run_status: The resolved terminal run status.
            completed_task: The dead lineage's own task, when called from
                the task-completion handler; a tracked task other than
                this one marks the caller stale.
            completed_instance: The dead lineage's own instance object,
                captured by the calling handler BEFORE its awaits; a
                tracked instance other than this one marks the caller
                stale.
            launch_generation: The dead lineage's launch attempt counter
                value; a value behind the CURRENT per-name counter marks
                the caller stale even when the newer launch failed
                before installing any live tracking — without this a
                reaped lineage's late completion could evaluate its exit
                against the failed successor's config and tombstone it.
        """
        async with self._restart_lock_for(name):
            if self._has_live_restart_task(name):
                logger.info(f"Restart of '{name}' already pending; not scheduling a second")
                return
            if (
                launch_generation is not None
                and self._launch_generation.get(name) != launch_generation
            ):
                logger.info(
                    "Restart decision for '{}' dropped: a newer launch attempt exists", name
                )
                return
            live_task = self.process_tasks.get(name)
            if live_task is not None and live_task is not completed_task and not live_task.done():
                logger.info(
                    "Restart decision for '{}' dropped: a successor task is already live", name
                )
                return
            live_instance = self.started_processes.get(name)
            if live_instance is not None and live_instance is not completed_instance:
                logger.info(
                    "Restart decision for '{}' dropped: a successor instance is already live",
                    name,
                )
                return
            config = self._restart_config_for_status(name, run_status)
            if config is None:
                return
            self._record_restart_attempt(name, run_status)
            if self._restart_budget_exhausted(name):
                self._escalate_restart(name, config)
                self._clear_watchdog_state(name)
                return
            self._schedule_delayed_restart(name)

    def _park(self, name: str) -> None:
        """Record a give-up parking and invalidate the health cache.

        The cache invalidation makes ``/health`` flip to ERROR on the
        next probe instead of serving a stale HEALTHY for up to the
        cache TTL.

        Args:
            name: Parked process name.
        """
        self._parked_processes.add(name)
        self._core_health_cache = None

    def _unpark(self, name: str) -> None:
        """End a parked episode and invalidate the health cache.

        Called from the SUCCESS tail of ``start_process`` (an attempted
        start that fails must keep the parked marker — discarding it
        up-front made a failed manual restart of a parked executor
        report HEALTHY while nothing ran) and from the deliberate-stop
        paths (an operator stopping a parked name accepts its state; a
        lingering marker would pin ``/health`` to ERROR forever).

        Args:
            name: Process name whose parked marker to drop.
        """
        if name in self._parked_processes:
            self._parked_processes.discard(name)
            self._core_health_cache = None
        burst = self._park_heartbeat_tasks.pop(name, None)
        if burst is not None:
            burst.cancel()

    def _discard_park_task(self, name: str, done: asyncio.Task[None]) -> None:
        """Drop a finished park-burst task from per-name tracking.

        Identity-checked so a finished old burst can never evict a newer
        one registered for a re-parked name.

        Args:
            name: Process name the burst belonged to.
            done: The completed (or cancelled) burst task.
        """
        if self._park_heartbeat_tasks.get(name) is done:
            self._park_heartbeat_tasks.pop(name, None)

    def _escalate_restart(self, name: str, config: ProcessConfigModel) -> None:
        """Take the last-resort escalation action for an exhausted process.

        A CORE market-data publisher trips the feed-engine container exit
        (reusing the unchanged ``wait_for_feed_publisher_failure``
        contract); anything else is logged as a give-up with no container
        kill. The caller is responsible for the subsequent
        :meth:`_clear_watchdog_state`.

        Args:
            name: Process whose restart budget was exhausted.
            config: The process config (role + tags drive the action).
        """
        if config.role is ProcessRoleEnum.CORE and is_market_data_publisher(config.tags):
            logger.error(
                f"Publisher '{name}' exhausted its restart budget; escalating to container restart"
            )
            self._feed_failed_publisher = name
            self._feed_failure_event.set()
            return
        logger.error(
            f"Process '{name}' exhausted its restart budget; giving up (no container restart)"
        )
        self._park(name)
        match = _EXECUTOR_INSTANCE_RE.match(name)
        if match is not None:
            failures = self._restart_attempts.get(name, 0)
            total = self._total_failed_restarts.get(name, 0)
            task = asyncio.create_task(
                self._publish_park_heartbeats(
                    name, match.group("exchange"), match.group("wallet_short"), failures, total
                )
            )
            self._park_heartbeat_tasks[name] = task
            task.add_done_callback(functools.partial(self._discard_park_task, name))

    async def _publish_park_heartbeats(
        self,
        name: str,
        exchange: str,
        wallet_short: str,
        consecutive_failures: int,
        total_failed_restarts: int,
    ) -> None:
        """Publish a 3-frame synthetic ERROR heartbeat burst for a parked executor.

        The parked executor itself can emit nothing — the launcher speaks
        for it ON ITS OWN per-wallet topic, so the entire existing
        pipeline (critical-system-error rule, dedup, fan-out, routing,
        i18n) alerts without any new AlertType, topic family, or wire
        contract member — deliberately sidestepping the regen trap.
        Three frames because the rule gates on 3 consecutive non-HEALTHY
        beats; spacing must exceed the bridge's 1s heartbeat throttle or
        frames 2-3 are dropped and the gate never trips. Once-per-parking
        by construction: the burst fires exactly on the give-up branch,
        then re-bursts every ``_PARK_REBURST_PERIOD_S`` while the name
        stays parked — level-triggered, so a sidecar restart that missed
        a burst still pages on the next one, with the rule's rolling
        cooldown capping pages at about one per hour. Every frame is
        gated on the name still being parked AND ``_unpark`` cancels the
        burst task outright, which also kills a frame whose send is
        SUSPENDED on socket backpressure at the moment the parking is
        accepted; an accepted parking can never complete the rule's
        3-consecutive gate. Send failures are swallowed — the give-up path must
        never raise; the /health flip remains as the level-triggered
        backstop.

        Args:
            name: Parked process instance name (forensics).
            exchange: Executor exchange segment of the heartbeat topic.
            wallet_short: Wallet short hash segment of the topic.
            consecutive_failures: Watchdog failure counter at give-up.
            total_failed_restarts: Lifetime failed-restart counter.
        """
        publisher = self._msg_publisher
        if publisher is None:
            return
        topic = heartbeat_topic("executor", exchange, wallet_short=wallet_short)
        sequence = 0
        while True:
            for _ in range(3):
                if name not in self._parked_processes:
                    logger.info(
                        f"Park heartbeat burst for '{name}' ended - no longer parked "
                        f"(operator stop or successful restart)"
                    )
                    return
                sequence += 1
                try:
                    tracker = publisher.tracker
                    frame = HeartbeatData(
                        public_id=str(uuid7()),
                        timestamp=datetime.now(UTC),
                        session_id=tracker.session_id,
                        sequence_id=tracker.next_sequence(topic),
                        component=f"executor.{exchange}.{wallet_short}",
                        sequence=sequence,
                        status=HealthStatusEnum.ERROR,
                        lag_ms=0,
                        meta={
                            "synthetic": True,
                            "origin": "launcher",
                            "reason": "restart_budget_exhausted",
                            "process_name": name,
                            "consecutive_failures": consecutive_failures,
                            "total_failed_restarts": total_failed_restarts,
                        },
                    )
                    await publisher.send(topic, frame)
                except Exception as exc:
                    logger.error(f"Park heartbeat for '{name}' failed: {exc!r}")
                await asyncio.sleep(_PARK_HEARTBEAT_SPACING_S)
            if name not in self._parked_processes:
                logger.info(
                    f"Park heartbeat burst for '{name}' ended - no longer parked "
                    f"(operator stop or successful restart)"
                )
                return
            await asyncio.sleep(_PARK_REBURST_PERIOD_S)

    def _rearm_recovery_after_manual_start_failure(self, name: str) -> None:
        """Re-arm watchdog recovery after a failed manual start.

        Manual start preserves an existing pending delayed-restart until a
        replacement spawn succeeds. When no live restart task remains, this
        schedules one so the retained desired/config markers still recover.
        The current consecutive-attempt count drives the delay, so an
        operator's failed retry does not reset the budget.

        A manual caller may still hold its per-name restart lock when its
        ``except`` branch invokes this helper. Scheduling a task does not
        acquire that lock; the task sleeps before its own later acquisition,
        so this respects the no-reentrancy rule. The live-task guard preserves
        the queued recovery task and prevents stacking a second.

        The re-arm is gated on ``desired==RUNNING``: a concurrent
        :meth:`stop_process_by_name` that set desired=STOPPED while the
        manual start was in flight owns the lifecycle now, so no successor
        restart task may be created (it would only orphan-sleep and bail at
        its own desired re-check anyway, but creating it means the stop did
        not cleanly win).

        Args:
            name: Logical process name whose recovery must be re-armed.
        """
        if self._desired_state.get(name) is not _DesiredState.RUNNING:
            return
        existing = self._restart_tasks.get(name)
        if existing is not None and not existing.done():
            return
        attempts = self._restart_attempts.get(name, 0)
        delay = _compute_backoff_delay(name, attempts)
        self._restart_tasks[name] = asyncio.create_task(self._delayed_restart(name, delay))

    def _restart_was_overtaken_by_stop(
        self,
        name: str,
        observed_stop_generation: int,
    ) -> bool:
        """Return whether a newer stop owns the watchdog lifecycle."""
        return (
            self._desired_state.get(name) is not _DesiredState.RUNNING
            or self._stop_request_generation.get(name, 0) != observed_stop_generation
        )

    def _restart_spawn_was_overtaken_by_stop(
        self,
        name: str,
        observed_stop_generation: int,
    ) -> bool:
        """Return whether a stop, rather than terminal completion, won a spawn."""
        return (
            self._desired_state.get(name) is _DesiredState.STOPPED
            or self._stop_request_generation.get(name, 0) != observed_stop_generation
        )

    async def _resolve_delayed_restart_input(
        self,
        name: str,
        cached_config: ProcessConfigModel,
    ) -> tuple[ProcessConfigModel, _PersistedRestartRefresh | None] | None:
        """Revalidate a synthetic identity or refresh a persisted source."""
        if is_executor_instance(name):
            if await self._load_process_setting_value_by_name(name) is not None:
                raise ValueError(
                    f"Respawn of '{name}' blocked by a persisted configuration; "
                    "synthetic executor identities are reserved"
                )
            return cached_config, None
        if name not in self._persisted_restart_sources:
            return cached_config, None
        persisted_refresh = await self._refresh_persisted_restart_config(
            name,
            cached_config,
        )
        if persisted_refresh is None:
            return None
        return persisted_refresh.launch_config, persisted_refresh

    def _handle_delayed_restart_failure(
        self,
        name: str,
        config: ProcessConfigModel,
        observed_stop_generation: int,
        error: Exception,
    ) -> None:
        """Account one failed respawn or concede to a newer stop."""
        logger.error(f"Respawn of '{name}' failed: {error}")
        if self._restart_was_overtaken_by_stop(name, observed_stop_generation):
            logger.info(
                f"Respawn of '{name}' failed but desired state is no longer "
                f"RUNNING; a stop won, not re-arming"
            )
            self._clear_watchdog_state(name)
            return
        self._total_failed_restarts[name] = self._total_failed_restarts.get(name, 0) + 1
        self._restart_attempts[name] = self._restart_attempts.get(name, 0) + 1
        attempt_budget_exhausted = self._restart_attempts[name] >= _MAX_RESTART_ATTEMPTS
        total_budget_exhausted = self._total_failed_restarts[name] >= _MAX_TOTAL_FAILED_RESTARTS
        if attempt_budget_exhausted or total_budget_exhausted:
            self._escalate_restart(name, config)
            self._clear_watchdog_state(name)
            return
        self._restart_uptime_start[name] = _monotonic()
        next_delay = _compute_backoff_delay(name, self._restart_attempts[name])
        self._restart_tasks[name] = asyncio.create_task(self._delayed_restart(name, next_delay))

    async def _spawn_delayed_restart(
        self,
        config: ProcessConfigModel,
        persisted_refresh: _PersistedRestartRefresh | None,
        observed_stop_generation: int,
    ) -> bool:
        """Publish persisted source and commit one watchdog spawn."""
        if persisted_refresh is None:
            await self._start_process_across_commit(config)
            return True
        return await self._apply_persisted_launch_transaction(
            persisted_refresh,
            observed_stop_generation,
        )

    async def _delayed_restart(self, name: str, delay: float) -> None:
        """Respawn a process after a backoff, honouring a concurrent stop.

        Sleeps the backoff OUTSIDE the lock (so a stop can cancel it
        cleanly), then acquires the per-name lock and respawns only if the
        desired state is still RUNNING AND no instance is already live —
        a stale watchdog respawn firing after reconcile (or a manual
        start) already recovered the name must no-op, not double-start:
        the 2026-07-08 zombie began with exactly such a respawn
        overwriting the per-name tracking of a live instance. Because ``spawner.spawn`` is
        synchronous (no suspension point), a stop cannot land mid-spawn;
        the post-spawn re-check under the lock tears down the just-spawned
        process if a stop set desired=STOPPED while we were spawning. A
        respawn that itself raises counts as a FAILED death: the
        failed-respawn branch FIRST re-checks the desired state — if a
        concurrent stop flipped it away from RUNNING (or cleared it), it
        clears the watchdog state and returns WITHOUT re-arming or
        rescheduling, so a stop that raced the failing respawn can never
        be resurrected and never orphans a successor task.
        Only when desired is still RUNNING does it bump both escalation
        counters and either escalate or schedule the next backoff — it
        never abandons a still-wanted process. Because
        :meth:`start_process` no longer clears the watchdog
        desired-state/config on a startup exception, those markers
        survive a failed respawn, so the next ``_delayed_restart`` does
        not exit at its desired/config guard.

        Synthetic executor respawns reload their exact reserved Setting key
        immediately before launch. A persisted collision counts as a failed
        recovery attempt: backoff can recover after repair, while the normal
        budget eventually parks and alerts instead of silently abandoning the
        executor. Automatic recovery therefore cannot contradict a manual
        start refused on the same identity boundary.

        Args:
            name: Process name to respawn.
            delay: Backoff delay in seconds.
        """
        await asyncio.sleep(delay)
        async with self._restart_lock_for(name):
            observed_stop_generation = self._stop_request_generation.get(name, 0)
            try:
                if self._desired_state.get(name) is not _DesiredState.RUNNING:
                    return
                existing_task = self.process_tasks.get(name)
                if name in self.started_processes or (
                    existing_task is not None and not existing_task.done()
                ):
                    logger.info(
                        "Respawn of '{}' skipped: an instance is already live "
                        "(reconcile or a manual start won the race)",
                        name,
                    )
                    return
                config = self._restart_configs.get(name)
                if config is None or not config.enabled:
                    self._clear_watchdog_state(name)
                    return
                persisted_refresh: _PersistedRestartRefresh | None = None
                try:
                    resolved = await self._resolve_delayed_restart_input(name, config)
                    if resolved is None:
                        return
                    config, persisted_refresh = resolved
                    if self._restart_was_overtaken_by_stop(
                        name,
                        observed_stop_generation,
                    ):
                        return
                    spawned = await self._spawn_delayed_restart(
                        config,
                        persisted_refresh,
                        observed_stop_generation,
                    )
                    if not spawned:
                        return
                except Exception as exc:
                    self._handle_delayed_restart_failure(
                        name,
                        config,
                        observed_stop_generation,
                        exc,
                    )
                    return
                if self._restart_spawn_was_overtaken_by_stop(
                    name,
                    observed_stop_generation,
                ):
                    logger.info(
                        f"Stop won during respawn of '{name}'; tearing down just-spawned process"
                    )
                    await self._teardown_started_process(name)
                    self._clear_watchdog_state(name)
                    return
            finally:
                if self._restart_tasks.get(name) is asyncio.current_task():
                    self._restart_tasks.pop(name, None)

    async def _teardown_started_process(self, name: str) -> None:
        """Stop and clean up a just-spawned process (lock-free primitive).

        The internal stop primitive used INSIDE a locked region. Per the
        NO-REENTRANCY RULE it MUST NOT acquire ``_restart_lock_for``. Stops
        the tracked instance (which terminates and cleans the subprocess)
        and drops it from the live-process tracking dicts.

        Args:
            name: Process name to tear down.
        """
        instance = self.started_processes.get(name)
        if instance is not None:
            with contextlib.suppress(Exception):
                await instance.stop()
        self.started_processes.pop(name, None)
        self.process_lifecycles.pop(name, None)
        self.process_roles.pop(name, None)

    async def _handle_process_completion(self, name: str, proc_info: ProcessInstanceInfo) -> None:
        """Finalize a dead native subprocess and drive the watchdog.

        Resolves the exit status, finalizes the run record, and schedules
        a watchdog restart per the process's policy. Regardless of whether
        a restart is scheduled, it drops the dead child's per-process
        metrics (set to ``(None, None)``) and prunes its stale psutil
        handle so a ``running=False`` backoff row never reports the old
        pid's RSS/CPU and a respawn mints a fresh handle on the next
        sample. Per-tick fanout is the monitor loop's responsibility: the
        loop emits exactly one summary snapshot after this handler runs
        (see :meth:`_monitor_native_processes`), so this method does NOT
        publish a summary itself, avoiding a double-emit on a death tick.
        A STRATEGY-role process still emits a strategy-list snapshot here
        because the monitor loop does not.

        A completion whose ``proc_info`` no longer owns
        ``started_processes[name]`` is SUPERSEDED (a reap + successor
        start replaced it between the monitor's snapshot and this
        handler): it finalizes only its OWN run row and must not touch
        the successor — the name-keyed ``spawner.cleanup`` would
        terminate the successor's live child. In the owned path the
        identity check, exit-status resolution, and spawner cleanup all
        run synchronously (no awaits between them), so a successor
        cannot register in the spawner before the dead child is cleaned;
        the ``finally`` pops are identity-guarded because the awaited
        finalize/restart steps CAN yield to a replacing start.

        Args:
            name: Logical process name of the dead subprocess.
            proc_info: The tracked instance info carrying the OS process.
        """
        if self.started_processes.get(name) is not proc_info:
            logger.warning(
                "Completion of a superseded native instance of '{}' (run {}); "
                "leaving the live successor untouched",
                name,
                proc_info.run_public_id,
            )
            exit_code = proc_info.process.returncode
            await self._finalize_superseded_run(
                name,
                proc_info.run_public_id,
                ProcessRunStatusEnum.CANCELLED,
                error=f"superseded instance exited (code {exit_code})",
            )
            return
        was_strategy = self.process_roles.get(name) is ProcessRoleEnum.STRATEGY
        try:
            lifecycle = self.process_lifecycles.get(name, ProcessLifecycleEnum.LONG_RUNNING)
            expected = name in self.expected_terminations
            exit_code = proc_info.process.returncode
            run_status, error_message = self._resolve_native_exit_status(
                name, exit_code, lifecycle, expected
            )
            try:
                self.spawner.cleanup(name)
            except Exception as cleanup_error:
                logger.warning(f"Failed to cleanup process '{name}': {cleanup_error}")
            self._commit_terminal_outcome_before_finalize(
                name,
                run_status,
                proc_info.launch_generation,
            )
            try:
                await self._finalize_process_run(
                    name, run_status, error=error_message, exit_code=exit_code
                )
            finally:
                await self._maybe_schedule_restart(
                    name,
                    run_status,
                    completed_instance=proc_info,
                    launch_generation=proc_info.launch_generation,
                )
        except Exception as e:
            logger.error(f"Error handling completion of native process '{name}': {e}")
        finally:
            if self.started_processes.get(name) is proc_info:
                self.process_lifecycles.pop(name, None)
                self.process_roles.pop(name, None)
                self.started_processes.pop(name, None)
                self.expected_terminations.discard(name)
                self._process_metrics[name] = (None, None)
                self._psutil_handles.pop(name, None)
            if was_strategy:
                await self._emit_strategy_list_snapshot()

    def _resolve_task_exception_status(
        self,
        name: str,
        task: asyncio.Task[Any],
    ) -> tuple[ProcessRunStatusEnum, str | None]:
        """Resolve run status when a task completed with an exception.

        Args:
            name: Process name for logging.
            task: The completed asyncio task.

        Returns:
            Tuple of (run_status, error_message).
        """
        exc = task.exception()
        if isinstance(exc, (GeneratorExit, StopAsyncIteration, asyncio.CancelledError)):
            logger.debug(f"Process '{name}' stopped during shutdown: {type(exc).__name__}")
            return ProcessRunStatusEnum.CANCELLED, None
        logger.error(
            "Process '{}' failed with exception: {}; autostart unchanged",
            name,
            exc,
        )
        return ProcessRunStatusEnum.FAILED, str(exc)

    def _resolve_task_success_status(
        self,
        name: str,
        lifecycle: ProcessLifecycleEnum,
        expected: bool,
    ) -> ProcessRunStatusEnum:
        """Resolve run status when a task completed without exception.

        Args:
            name: Process name for logging.
            lifecycle: Process lifecycle type.
            expected: Whether termination was expected.

        Returns:
            Resolved ProcessRunStatusEnum.
        """
        if expected:
            logger.info(f"Process '{name}' stopped gracefully")
        else:
            logger.info(f"Process '{name}' completed successfully")
        if lifecycle is not ProcessLifecycleEnum.LONG_RUNNING:
            return ProcessRunStatusEnum.SUCCEEDED
        if expected:
            return ProcessRunStatusEnum.CANCELLED
        logger.warning(
            "Long-running process '{}' completed unexpectedly; autostart unchanged",
            name,
        )
        return ProcessRunStatusEnum.SUCCEEDED

    def _cleanup_task_tracking(self, name: str, task: asyncio.Task[Any]) -> None:
        """Remove process from all tracking dictionaries.

        Note: ``instance_configs`` is intentionally NOT popped here.
        Per-wallet instances stay tracked across stop/restart cycles
        so the API can render stopped instances with a working Start
        button. ``instance_configs`` is cleared only on full
        :meth:`stop_all_processes` (full reset) and on
        :meth:`_cleanup_failed_start` (the entry was never legitimate).

        A stored task that is NOT the completed one means a live
        successor owns the slot — nothing is popped then, so a stale
        completion can never evict the successor's tracking (the
        superseded guard in :meth:`_handle_task_completion` normally
        returns before reaching here; this is defense in depth).

        Args:
            name: Process name to clean up.
            task: Task to remove if it matches the stored task.
        """
        stored_task = self.process_tasks.get(name)
        if stored_task is not None and stored_task is not task:
            return
        if stored_task is task:
            del self.process_tasks[name]
        self.started_processes.pop(name, None)
        self.process_lifecycles.pop(name, None)
        self.process_roles.pop(name, None)
        self.expected_terminations.discard(name)

    def _is_superseded_task_completion(
        self, name: str, task: asyncio.Task[Any], run_public_id: str | None
    ) -> bool:
        """Return whether a completed task lost the name's ownership to a successor.

        Run identity outranks slot identity: when ``active_runs[name]``
        already carries a DIFFERENT run than this completion's lineage,
        the completion is superseded even if its dead task still sits in
        ``process_tasks[name]`` — a successor start installs its run id
        (and awaits the run event) BEFORE overwriting the task slot, and
        a pending done-callback of a done-but-tracked predecessor landing
        in that window must not finalize the successor's fresh row by
        name. After the run check: another task holding
        ``process_tasks[name]``, or a gone task slot with a live instance
        in ``started_processes[name]`` (a native or sync-executor
        successor after a mode switch), also mark supersession. A
        superseded completion must not finalize by name, drive the
        watchdog, or pop the name maps — all of those would hit the
        SUCCESSOR (the 2026-07-08 zombie chain: stale completion popped
        the successor's ``started_processes`` entry, stop then reported
        NOT_RUNNING, reconcile double-started). A completion whose
        tracking is simply gone (a stop or reap cleared the whole name)
        is NOT superseded: the legacy path is a benign no-op there and
        existing stop semantics rely on it.

        Args:
            name: Process name whose task completed.
            task: The completed asyncio task.
            run_public_id: The completing lineage's own run id, or None
                when its run record never persisted — a lineage whose
                record failed leaves ``active_runs[name]`` empty (the
                reap finalizes any predecessor row before a successor
                mints one), so a populated entry that differs from this
                id ALWAYS belongs to a successor, including the
                ``None``-id case.

        Returns:
            True when a successor owns the name's run or tracking.
        """
        current_run = self.active_runs.get(name)
        if current_run is not None and current_run != run_public_id:
            return True
        stored = self.process_tasks.get(name)
        if stored is not None:
            return stored is not task
        return name in self.started_processes

    async def _handle_task_completion(
        self,
        name: str,
        task: asyncio.Task[Any],
        run_public_id: str | None = None,
        launch_generation: int | None = None,
    ) -> None:
        """Finalize an asyncio-task process and drive the restart watchdog.

        Mirrors the native-subprocess completion handler
        (:meth:`_handle_process_completion`): the resolved run status feeds
        :meth:`_maybe_schedule_restart`, so a died THREAD/async-task
        process (executors foremost) is respawned by the same backoff,
        budget, and stop-race machinery as a native feed — previously a
        died executor task was finalized FAILED and silently never
        restarted, a permanent invisible order-execution outage. The
        restart decision runs BEFORE :meth:`_cleanup_task_tracking`
        because the deliberate-stop guard reads ``expected_terminations``,
        which cleanup discards. Watchdog markers are cleared by the
        restart machinery itself (terminal lifecycles, clean exits, stop
        paths), never unconditionally here.

        A SUPERSEDED completion (see
        :meth:`_is_superseded_task_completion`) touches nothing owned by
        the live successor: it only closes its OWN run row via
        :meth:`_finalize_superseded_run` and returns. A completion that
        passed the entry guard but whose launch generation went stale
        during the awaited finalize (a successor start landed inside the
        await) additionally SKIPS the tracking cleanup — a native or
        sync-executor successor has no task slot, so the task-identity
        check alone would not stop the cleanup from popping the
        successor's ``started_processes`` entry.

        Args:
            name: Process name whose task completed.
            task: The completed asyncio task.
            run_public_id: The run public id captured when this task
                lineage started; lets a superseded completion finalize
                the exact row it owns.
            launch_generation: The launch attempt counter value this
                lineage started under, forwarded to the watchdog so a
                stale decision cannot outlive a newer launch attempt.
        """
        try:
            lifecycle = self.process_lifecycles.get(name, ProcessLifecycleEnum.LONG_RUNNING)
            expected = name in self.expected_terminations
            was_strategy = self.process_roles.get(name) is ProcessRoleEnum.STRATEGY
            run_status: ProcessRunStatusEnum = ProcessRunStatusEnum.CANCELLED
            error_message: str | None = None
            if task.cancelled():
                logger.info(f"Process '{name}' was cancelled")
            elif task.exception():
                run_status, error_message = self._resolve_task_exception_status(name, task)
            else:
                run_status = self._resolve_task_success_status(name, lifecycle, expected)
            should_finalize = task.cancelled() or not isinstance(
                task.exception(), (GeneratorExit, StopAsyncIteration)
            )
            if self._is_superseded_task_completion(name, task, run_public_id):
                logger.warning(
                    "Completion of a superseded instance of '{}' (run {}); "
                    "leaving the live successor untouched",
                    name,
                    run_public_id,
                )
                if should_finalize:
                    await self._finalize_superseded_run(
                        name, run_public_id, run_status, error=error_message
                    )
                return
            owned_instance = self.started_processes.get(name)
            self._commit_terminal_outcome_before_finalize(
                name,
                run_status,
                launch_generation,
            )
            try:
                if should_finalize:
                    await self._finalize_process_run(name, run_status, error=error_message)
            finally:
                await self._maybe_schedule_restart(
                    name,
                    run_status,
                    completed_task=task,
                    completed_instance=owned_instance,
                    launch_generation=launch_generation,
                )
                if (
                    launch_generation is None
                    or self._launch_generation.get(name) == launch_generation
                ):
                    self._cleanup_task_tracking(name, task)
            await self._emit_summary_snapshot()
            if was_strategy:
                await self._emit_strategy_list_snapshot()
        except Exception as e:
            if not isinstance(e, (GeneratorExit, StopAsyncIteration, asyncio.CancelledError)):
                logger.error(f"Error handling completion of process '{name}': {e}")

    def _apply_overrides_to_config_dict(
        self,
        config_dict: dict[str, Any],
        mode: ProcessMode | None,
        parameters: dict[str, Any] | None,
    ) -> bool:
        """Apply runtime overrides to a config dictionary.

        Mutates config_dict in place with any non-None overrides and
        sets defaults for missing keys. Overrides are runtime-only and
        do not persist to the database.

        Args:
            config_dict: Mutable config dictionary.
            mode: Optional execution mode override.
            parameters: Optional constructor parameters override.

        Returns:
            The resolved autostart_enabled value.
        """
        autostart_enabled = bool(config_dict.get("enabled", False))
        if mode is not None:
            config_dict["mode"] = mode
        config_dict.setdefault("mode", ProcessModeEnum.THREAD)
        if parameters is not None:
            config_dict["parameters"] = parameters
        config_dict.setdefault("parameters", {})
        return autostart_enabled

    def _build_config_for_start_by_name(
        self,
        name: str,
        config_dict: dict[str, Any],
        autostart_enabled: bool,
    ) -> ProcessConfigModel:
        """Build ProcessConfigModel for start_process_by_name.

        Resolves metadata from the registry and constructs the
        config model. Tags are cleared when parameters_schema is None
        (preserving original behavior).

        Args:
            name: Process name.
            config_dict: Parsed and overridden config dictionary.
            autostart_enabled: Resolved autostart value.

        Returns:
            Fully resolved ProcessConfigModel.
        """
        registry = get_registered_processes()
        entry = registry.get(name)
        lifecycle_raw = config_dict.get("lifecycle")
        if lifecycle_raw is None:
            lifecycle_raw = entry.lifecycle if entry else ProcessLifecycleEnum.LONG_RUNNING
        role_raw = config_dict.get("role")
        if role_raw is None:
            role_raw = entry.role if entry else ProcessRoleEnum.CORE
        restart_policy_raw = config_dict.get("restart_policy")
        if restart_policy_raw is None:
            restart_policy_raw = (
                entry.restart_policy if entry else ProcessRestartPolicyEnum.ON_FAILURE
            )
        tags_raw = entry.tags if entry else None
        if tags_raw is None:
            tags_raw = config_dict.get("tags", ())
        tags_tuple = self._resolve_tags(tags_raw)
        parameters_schema = self._resolve_parameters_schema(config_dict, entry)
        if parameters_schema is None:
            tags_tuple = ()
        return ProcessConfigModel(
            name=name,
            enabled=autostart_enabled,
            mode=resolve_mode(config_dict.get("mode", ProcessModeEnum.THREAD), name),
            class_path=config_dict["class"],
            method=config_dict.get("method", "start"),
            parameters=config_dict.get("parameters", {}),
            note=config_dict.get("note"),
            lifecycle=self._resolve_lifecycle(lifecycle_raw, name),
            role=self._resolve_role(role_raw, name),
            restart_policy=resolve_restart_policy(restart_policy_raw, name),
            tags=tags_tuple,
            parameters_schema=parameters_schema,
            template=config_dict.get("template"),
            restart_nonce=config_dict.get("restart_nonce"),
        )

    async def _load_process_setting_value_by_name(self, name: str) -> str | None:
        """Return the exact serialized active Setting value for ``name``."""
        repository = get_repository(self.settings.db_url)
        config_key = f"process_{name}"
        async with repository.session() as session:
            result = await session.execute(
                select(Setting).where(Setting.key == config_key, *where_active_now(Setting))
            )
            setting = result.scalar_one_or_none()
        return None if setting is None else setting.value

    async def _load_matching_process_setting_value(
        self,
        name: str,
        expected_configuration_digest: str,
    ) -> str | None:
        """Return the exact row only while its serialized digest still matches."""
        serialized_value = await self._load_process_setting_value_by_name(name)
        if serialized_value is None:
            return None
        if process_configuration_digest(serialized_value) != expected_configuration_digest:
            return None
        return serialized_value

    async def _load_config_for_start_by_name(
        self,
        name: str,
    ) -> str | ProcessStartResult:
        """Load the exact serialized config used by ``start_process_by_name``."""
        setting_value = await self._load_process_setting_value_by_name(name)
        if setting_value is None:
            return ProcessStartResult(
                status=StartProcessStatusEnum.ERROR,
                message=f"Process '{name}' not found in configuration",
            )
        return setting_value

    def _reject_external_process_start(
        self,
        name: str,
        config: ProcessConfigModel,
        config_dict: dict[str, Any],
    ) -> ProcessStartResult | None:
        """Reject local starts for processes owned by another container."""
        raw_tags = tuple(config_dict.get("tags") or ())
        raw_role = str(config_dict.get("role") or "")
        is_strategy = (
            config.role is ProcessRoleEnum.STRATEGY or raw_role == ProcessRoleEnum.STRATEGY.value
        )
        if is_strategy:
            if getattr(self.settings, "strategies_embedded", True) is not False:
                return None
            return ProcessStartResult(
                status=StartProcessStatusEnum.ERROR,
                message=(
                    f"Process '{name}' is owned by the strategies container "
                    "(STRATEGIES_EMBEDDED=false) — starting a local duplicate would "
                    "run the strategy twice; manage it via the strategies container"
                ),
            )
        if getattr(self.settings, "zmq_broker_embedded", True) is False and (
            is_zmq_broker(config.tags) or is_zmq_broker(raw_tags)
        ):
            return ProcessStartResult(
                status=StartProcessStatusEnum.ERROR,
                message=(
                    f"Process '{name}' is owned by the dedicated broker container "
                    "(ZMQ_BROKER_EMBEDDED=false) — starting a local duplicate would "
                    "bind a second bus; manage it via docker instead"
                ),
            )
        if getattr(
            self.settings, "process_autostart_profile", ProcessAutostartProfileEnum.ALL
        ) is ProcessAutostartProfileEnum.API and (
            is_market_data_publisher(config.tags) or is_market_data_publisher(raw_tags)
        ):
            return ProcessStartResult(
                status=StartProcessStatusEnum.ERROR,
                message=(
                    f"Process '{name}' is a market-data publisher owned by the feed "
                    "container (API autostart profile) — starting a local duplicate "
                    "would open a second exchange connection; manage it via the feed "
                    "container"
                ),
            )
        if getattr(
            self.settings, "process_autostart_profile", ProcessAutostartProfileEnum.ALL
        ) is ProcessAutostartProfileEnum.API and (
            is_delegate_process(config.tags) or is_delegate_process(raw_tags)
        ):
            return ProcessStartResult(
                status=StartProcessStatusEnum.ERROR,
                message=(
                    f"Process '{name}' is owned by the delegate engine "
                    "(API autostart profile) — starting a local duplicate would "
                    "run the delegate twice; manage it via the delegate coordinator"
                ),
            )
        return None

    async def _revalidate_manual_strategy_start_under_lock(
        self,
        config: ProcessConfigModel,
        classification: StrategyProcessClassification,
        expected_configuration_digest: str,
        observed_stop_generation: int,
        current_serialized_value: str,
    ) -> tuple[ProcessConfigModel, str] | ProcessStartResult:
        """Refresh strategy grants and the exact row immediately before spawn."""
        name = config.name
        if not classification.treat_as_strategy:
            return config, current_serialized_value
        config = await self._prepare_owned_config_for_start(
            config,
            classification,
        )
        reloaded_serialized_value = await self._load_matching_process_setting_value(
            name,
            expected_configuration_digest,
        )
        if reloaded_serialized_value is None:
            return _configuration_changed_result(name)
        if self._stop_request_generation.get(name, 0) != observed_stop_generation:
            return _stopped_during_start_result(name)
        return config, reloaded_serialized_value

    async def _start_loaded_process_by_name(
        self,
        config: ProcessConfigModel,
        classification: StrategyProcessClassification,
        *,
        expected_configuration_digest: str,
        persisted_source_config: ProcessConfigModel,
        observed_stop_generation: int,
    ) -> ProcessStartResult:
        """Re-attest and start a resolved config under the per-name lock."""
        name = config.name
        was_watchdog_managed = name in self._desired_state
        resolved: _PersistedRestartRefresh | None = None
        observed_launch_generation = self._launch_generation.get(name, 0)
        async with self._restart_lock_for(name):
            try:
                current_serialized_value = await self._load_matching_process_setting_value(
                    name,
                    expected_configuration_digest,
                )
                if current_serialized_value is None:
                    return _configuration_changed_result(name)
                if self._stop_request_generation.get(name, 0) != observed_stop_generation:
                    return _stopped_during_start_result(name)
                revalidated = await self._revalidate_manual_strategy_start_under_lock(
                    config,
                    classification,
                    expected_configuration_digest,
                    observed_stop_generation,
                    current_serialized_value,
                )
                if isinstance(revalidated, ProcessStartResult):
                    return revalidated
                config, current_serialized_value = revalidated
                running_result = self._already_running_start_result(name)
                if running_result is not None:
                    return running_result
                self._arm_desired_running(name)
                resolved = _PersistedRestartRefresh(
                    launch_config=config,
                    persisted_config=persisted_source_config,
                    source=self._persisted_restart_source(
                        persisted_source_config,
                        serialized_value=current_serialized_value,
                    ),
                )
                observed_launch_generation = self._launch_generation.get(name, 0)
                await self._start_process_with_persisted_source(
                    name,
                    resolved.launch_config,
                    resolved.source,
                )
                await self._cancel_restart_tasks_locked(name)
                stopped_result = await self._handle_manual_start_stop_race(
                    name,
                    observed_stop_generation,
                )
                if stopped_result is not None:
                    return stopped_result
                self._record_persisted_lifecycle_outcome(
                    persisted_source_config,
                    resolved.source,
                )
                self._record_applied_nonce(persisted_source_config)
            except BaseException as exc:
                committed = resolved is not None and (
                    await self._settle_interrupted_persisted_launch(
                        resolved,
                        observed_launch_generation,
                        observed_stop_generation,
                    )
                )
                if not committed:
                    self._handle_manual_start_failure(name, was_watchdog_managed)
                if not isinstance(exc, Exception):
                    raise
                logger.error(f"Failed to start process '{name}': {exc}")
                return ProcessStartResult(
                    status=StartProcessStatusEnum.ERROR,
                    message=f"Failed to start process '{name}': {exc}",
                )
        self._start_native_process_monitoring()
        public_id = self.active_runs.get(name)
        if config.lifecycle is ProcessLifecycleEnum.ONE_SHOT:
            return ProcessStartResult(
                status=StartProcessStatusEnum.SUCCESS,
                message=f"Process '{name}' executed successfully",
                public_id=public_id,
            )
        logger.info(f"Process '{name}' started successfully")
        return ProcessStartResult(
            status=StartProcessStatusEnum.SUCCESS,
            message=f"Process '{name}' started successfully",
            public_id=public_id,
        )

    async def _handle_manual_start_stop_race(
        self,
        name: str,
        observed_stop_generation: int | None = None,
    ) -> ProcessStartResult | None:
        """Tear down a just-started process when a stop won the race.

        The manual lock-takers (:meth:`start_process_by_name`,
        :meth:`start_per_wallet_instance_by_name`) call this immediately
        after :meth:`start_process` returns, still INSIDE their per-name
        restart lock. ``spawner.spawn`` is synchronous (no suspension
        point), so a concurrent :meth:`stop_process_by_name` cannot land
        mid-spawn; instead it set desired=STOPPED synchronously and then
        BLOCKS on the same per-name lock. This post-spawn re-check observes
        that STOPPED marker, tears the just-started process down with the
        same teardown the watchdog respawn uses
        (:meth:`_teardown_started_process`), clears the watchdog state, and
        returns an ERROR result so the racing stop wins: the operator sees
        the process did not stay up, and the subsequent stop finds nothing
        to do. Returns ``None`` when desired is still RUNNING (the start
        won the race and should report success normally). Per the
        NO-REENTRANCY RULE this never acquires ``_restart_lock_for``; the
        caller already holds it.

        Args:
            name: Process name whose start may have been raced by a stop.
            observed_stop_generation: Stop counter captured synchronously at
                the public start entry, or None for direct helper checks.

        Returns:
            A not-running ``ProcessStartResult`` when a stop won and the
            just-started process was torn down, else ``None``.
        """
        stop_overtook_start = (
            observed_stop_generation is not None
            and self._stop_request_generation.get(name, 0) != observed_stop_generation
        )
        if self._desired_state.get(name) is not _DesiredState.STOPPED and not stop_overtook_start:
            return None
        logger.info(f"Stop won during manual start of '{name}'; tearing down just-started process")
        await self._teardown_started_process(name)
        self._clear_watchdog_state(name)
        return _stopped_during_start_result(name)

    def _already_running_start_result(self, name: str) -> ProcessStartResult | None:
        """Return ALREADY_RUNNING while preserving any committed terminal intent."""
        if name not in self.started_processes:
            return None
        logger.warning(f"Process '{name}' is already running")
        return ProcessStartResult(
            status=StartProcessStatusEnum.ALREADY_RUNNING,
            message=f"Process '{name}' is already running",
        )

    def _resolve_per_wallet_start_target(
        self,
        name: str,
    ) -> _PerWalletStartTarget | ProcessStartResult:
        """Resolve a per-wallet instance name to its registry template."""
        parsed = parse_executor_instance(name)
        if parsed is None:
            return ProcessStartResult(
                status=StartProcessStatusEnum.ERROR,
                message=f"'{name}' is not a per-wallet executor instance name",
            )
        exchange, wallet_short = parsed
        template_name = f"executor_{exchange}"
        entry = get_registered_processes().get(template_name)
        if entry is None:
            return ProcessStartResult(
                status=StartProcessStatusEnum.ERROR,
                message=f"Template '{template_name}' is not registered",
            )
        return _PerWalletStartTarget(
            exchange=exchange,
            wallet_short=wallet_short,
            template_name=template_name,
            entry=entry,
        )

    async def _resolve_per_wallet_credential(
        self,
        name: str,
        target: _PerWalletStartTarget,
    ) -> WalletCredentialRow | ProcessStartResult:
        """Return the active wallet credential matching a per-wallet target."""
        repository = get_repository(self.settings.db_url)
        try:
            credentials = await repository.list_active_wallet_credentials(as_of=datetime.now(UTC))
        except Exception as exc:
            logger.error(f"Per-wallet start: failed to query wallet_credentials: {exc}")
            return ProcessStartResult(
                status=StartProcessStatusEnum.ERROR,
                message=f"Cannot query wallet credentials: {exc}",
            )
        match = next(
            (
                credential
                for credential in credentials
                if credential["exchange"] == target.exchange
                and compute_wallet_short(credential["wallet_public_id"]) == target.wallet_short
            ),
            None,
        )
        if match is None:
            return ProcessStartResult(
                status=StartProcessStatusEnum.ERROR,
                message=(
                    f"No active wallet credential for '{name}' "
                    f"(exchange={target.exchange}, wallet prefix={target.wallet_short}); "
                    f"create the credential or use a different instance name"
                ),
            )
        return match

    def _restore_prior_instance_config(
        self,
        name: str,
        prior_instance_config: ProcessConfigModel | None,
    ) -> None:
        """Restore or remove a per-wallet instance config after a failed start."""
        if prior_instance_config is None:
            self.instance_configs.pop(name, None)
            return
        self.instance_configs[name] = prior_instance_config

    def _handle_manual_start_failure(
        self,
        name: str,
        was_watchdog_managed: bool,
    ) -> None:
        """Restore watchdog state after a failed manual start attempt."""
        if was_watchdog_managed:
            self._rearm_recovery_after_manual_start_failure(name)
            return
        self._clear_watchdog_state(name)

    async def _start_prepared_per_wallet_instance(
        self,
        name: str,
        instance_config: ProcessConfigModel,
        observed_stop_generation: int,
    ) -> ProcessStartResult:
        """Start a resolved per-wallet instance under the per-name lock."""
        prior_instance_config = self.instance_configs.get(name)
        was_watchdog_managed = name in self._desired_state
        launch_generation_before = self._launch_generation.get(name, 0)
        async with self._restart_lock_for(name):
            try:
                if await self._load_process_setting_value_by_name(name) is not None:
                    raise ValueError(
                        f"Process '{name}' conflicts with a persisted configuration; "
                        "synthetic executor identities are reserved"
                    )
                if self._stop_request_generation.get(name, 0) != observed_stop_generation:
                    return _stopped_during_start_result(name)
                self.instance_configs[name] = instance_config
                running_result = self._already_running_start_result(name)
                if running_result is not None:
                    if prior_instance_config is not None:
                        self.instance_configs[name] = prior_instance_config
                    return running_result
                self._arm_desired_running(name)
                launch_generation_before = self._launch_generation.get(name, 0)
                await self._start_process_across_commit(instance_config)
                await self._cancel_restart_tasks_locked(name)
                stopped_result = await self._handle_manual_start_stop_race(
                    name,
                    observed_stop_generation,
                )
                if stopped_result is not None:
                    self.instance_configs.pop(name, None)
                    return stopped_result
            except BaseException as exc:
                current_generation = self._launch_generation.get(name, 0)
                stop_overtook = self._restart_spawn_was_overtaken_by_stop(
                    name,
                    observed_stop_generation,
                )
                if stop_overtook:
                    await self._teardown_started_process(name)
                    self._clear_watchdog_state(name)
                    self.instance_configs.pop(name, None)
                committed = stop_overtook or (
                    current_generation > launch_generation_before
                    and self._has_exact_launch_commit(instance_config, current_generation)
                )
                if not committed:
                    self._restore_prior_instance_config(name, prior_instance_config)
                    self._handle_manual_start_failure(name, was_watchdog_managed)
                if not isinstance(exc, Exception):
                    raise
                logger.error(f"Per-wallet start: failed to start '{name}': {exc}")
                return ProcessStartResult(
                    status=StartProcessStatusEnum.ERROR,
                    message=f"Failed to start '{name}': {exc}",
                )
        self._start_native_process_monitoring()
        public_id = self.active_runs.get(name)
        logger.info(f"Per-wallet start: '{name}' started successfully")
        return ProcessStartResult(
            status=StartProcessStatusEnum.SUCCESS,
            message=f"Process '{name}' started successfully",
            public_id=public_id,
        )

    async def start_per_wallet_instance_by_name(
        self,
        name: str,
        mode: ProcessMode | None = None,
    ) -> ProcessStartResult:
        """Reload the reserved identity boundary and start one executor instance.

        Args:
            name: Per-wallet executor instance name.
            mode: Optional runtime-only execution mode override.

        Returns:
            Typed start result after the exact persisted-Setting collision check.
        """
        observed_stop_generation = self._stop_request_generation.get(name, 0)
        if not is_executor_instance(name):
            return ProcessStartResult(
                status=StartProcessStatusEnum.ERROR,
                message=f"'{name}' is not a per-wallet executor instance name",
            )
        return await self._start_executor_instance_with_attestation(
            name,
            mode,
            None,
            observed_stop_generation,
        )

    async def _start_per_wallet_instance_by_name_unchecked(
        self,
        name: str,
        mode: ProcessMode | None = None,
        observed_stop_generation: int = 0,
    ) -> ProcessStartResult:
        """Resolve a per-wallet executor instance name and start it.

        For ``name`` matching ``executor_<exchange>_w<wallet_short>``:

        1. Parse the exchange + 12-hex wallet prefix from the name.
        2. Look up the active ``wallet_credentials`` row matching both
           the exchange AND the wallet prefix.
        3. Build the instance config via
           :meth:`_build_per_wallet_instance_config` — same merge logic
           the boot-time spawner uses, so a manual restart picks up
           any Setting edits made since boot.
        4. Apply the optional ``mode`` override on the resolved config
           so the operator's selection in the execution-mode modal
           (Thread vs Process) actually takes effect at start time.
        5. Cancel any pending watchdog restart for the name, then acquire
           ``_restart_lock_for(name)``. Under that lock, reload the exact
           reserved Setting key once more, refuse a raced persisted collision,
           and call :meth:`start_process` with an in-lock re-check of
           ``started_processes`` (returning
           ``ALREADY_RUNNING`` if a watchdog respawn won the race), and
           register the live config in ``instance_configs`` so the API
           surface keeps mirroring it. The boot-time per-wallet spawner
           (:meth:`_spawn_one_per_wallet_instance`) does NOT take the lock
           because it runs once at startup, sequentially, before the
           native-process monitor is armed, so it cannot race a watchdog
           respawn.

        Like :meth:`start_process_by_name`, this owns the first-start
        leak cleanup for the markers it caused: a failed start clears the
        watchdog markers only when the instance was NOT already
        watchdog-managed before the start began, so a failed manual start
        of an already-managed instance leaves the watchdog able to
        recover it.

        Args:
            name: Per-wallet instance name in the form
                ``executor_<exchange>_w<wallet_short>``.
            mode: Optional execution mode override (``thread`` or
                ``process``). When set, replaces the mode merged from
                registry + template Setting on the resolved instance
                config. The override is runtime-only and does not
                persist back to the template Setting.
            observed_stop_generation: Stop counter captured before the public
                start path performed its first await.

        Returns:
            ``ProcessStartResult`` with status ``SUCCESS`` on a clean
            start, ``ALREADY_RUNNING`` when the instance is already in
            ``started_processes``, or ``ERROR`` when the name does not
            parse, the template is not registered, no matching active
            credential exists, or the underlying ``start_process``
            raises.
        """
        running_result = self._already_running_start_result(name)
        if running_result is not None:
            return running_result
        target = self._resolve_per_wallet_start_target(name)
        if isinstance(target, ProcessStartResult):
            return target
        match = await self._resolve_per_wallet_credential(name, target)
        if isinstance(match, ProcessStartResult):
            return match
        template_config = await self._load_template_setting(target.template_name)
        instance_config = self._build_per_wallet_instance_config(
            exchange=target.exchange,
            wallet_public_id=match["wallet_public_id"],
            entry=target.entry,
            template_config=template_config,
        )
        if mode is not None:
            instance_config.mode = mode
        return await self._start_prepared_per_wallet_instance(
            name,
            instance_config,
            observed_stop_generation,
        )

    async def _start_executor_instance_with_attestation(
        self,
        name: str,
        mode: ProcessMode | None,
        expected_attestation: ProcessStartAttestation | None,
        observed_stop_generation: int,
    ) -> ProcessStartResult:
        """Start a synthetic executor only when no persisted row claimed it."""
        setting_value = await self._load_process_setting_value_by_name(name)
        if setting_value is not None:
            if expected_attestation is not None:
                return _configuration_changed_result(name)
            return ProcessStartResult(
                status=StartProcessStatusEnum.ERROR,
                message=(
                    f"Process '{name}' conflicts with a persisted configuration; "
                    "synthetic executor identities are reserved"
                ),
            )
        synthetic_attestation = ProcessStartAttestation(
            exists=False,
            configuration_digest=None,
            treat_as_strategy=False,
            class_path=None,
            method=None,
            template=None,
        )
        if expected_attestation is not None and not _process_start_attestation_matches(
            expected_attestation,
            synthetic_attestation,
        ):
            return _configuration_changed_result(name)
        return await self._start_per_wallet_instance_by_name_unchecked(
            name,
            mode=mode,
            observed_stop_generation=observed_stop_generation,
        )

    def _prepare_configured_process_for_attested_start(
        self,
        name: str,
        config_dict: dict[str, Any],
        autostart_enabled: bool,
    ) -> tuple[ProcessConfigModel, StrategyProcessClassification] | ProcessStartResult:
        """Build, protect, and classify one reloaded ordinary start target."""
        config = self._build_config_for_start_by_name(
            name,
            config_dict,
            autostart_enabled,
        )
        if isinstance(config.template, str) and (
            is_executor_template(config.template) or is_executor_instance(config.template)
        ):
            return ProcessStartResult(
                status=StartProcessStatusEnum.ERROR,
                message=(
                    f"Process '{name}' cannot launch from executor template "
                    f"'{config.template}'; executor templates are reserved"
                ),
            )
        if uses_executor_template_runtime(
            config.name,
            config.template,
            config.class_path,
            get_registered_processes(),
        ):
            return ProcessStartResult(
                status=StartProcessStatusEnum.ERROR,
                message=(f"Process '{name}' cannot use a credential-backed executor runtime"),
            )
        return _classify_effective_process_config(config)

    async def _start_configured_process_with_attestation(
        self,
        name: str,
        mode: ProcessMode | None,
        parameters: dict[str, Any] | None,
        expected_attestation: ProcessStartAttestation | None,
        observed_stop_generation: int,
    ) -> ProcessStartResult:
        """Reload, attest, classify, and start one ordinary configured process."""
        loaded = await self._load_config_for_start_by_name(name)
        if isinstance(loaded, ProcessStartResult):
            return loaded
        configuration_digest = process_configuration_digest(loaded)
        if _persisted_snapshot_changed(expected_attestation, configuration_digest):
            return _configuration_changed_result(name)
        decoded_config = _decode_process_config(name, loaded)
        if isinstance(decoded_config, ProcessStartResult):
            return decoded_config
        config_dict = decoded_config
        persisted_source_config = _build_persisted_source_for_manual_start(
            name,
            config_dict,
        )
        if isinstance(persisted_source_config, ProcessStartResult):
            return persisted_source_config
        autostart_enabled = self._apply_overrides_to_config_dict(
            config_dict,
            mode,
            parameters,
        )
        try:
            prepared = self._prepare_configured_process_for_attested_start(
                name,
                config_dict,
                autostart_enabled,
            )
        except StrategyScopeError as exc:
            return ProcessStartResult(
                status=StartProcessStatusEnum.ERROR,
                message=f"Process '{name}' has invalid runtime identity: {exc.detail}",
            )
        except (KeyError, TypeError, ValueError) as exc:
            return ProcessStartResult(
                status=StartProcessStatusEnum.ERROR,
                message=f"Process '{name}' has invalid persisted configuration: {exc}",
            )
        if isinstance(prepared, ProcessStartResult):
            return prepared
        config, classification = prepared
        actual_attestation = ProcessStartAttestation(
            exists=True,
            configuration_digest=configuration_digest,
            treat_as_strategy=classification.treat_as_strategy,
            class_path=config.class_path,
            method=config.method,
            template=config.template,
        )
        if expected_attestation is not None and not _process_start_attestation_matches(
            expected_attestation,
            actual_attestation,
        ):
            return _configuration_changed_result(name)
        external_result = self._reject_external_process_start(name, config, config_dict)
        if external_result is not None:
            return external_result
        return await self._start_loaded_process_by_name(
            config,
            classification,
            expected_configuration_digest=configuration_digest,
            persisted_source_config=persisted_source_config,
            observed_stop_generation=observed_stop_generation,
        )

    async def start_process_by_name(
        self,
        name: str,
        mode: ProcessMode | None = None,
        parameters: dict[str, Any] | None = None,
        expected_attestation: ProcessStartAttestation | None = None,
    ) -> ProcessStartResult:
        """Start a process by its registered name.

        Overrides (mode, parameters) are applied at runtime only and
        are not persisted back to the database.

        Per-wallet executor instance names (``executor_<exchange>_w<short>``)
        are routed to :meth:`start_per_wallet_instance_by_name` which
        resolves the matching ``wallet_credentials`` row and rebuilds
        the instance config. Bare executor template names
        (``executor_<exchange>``) are rejected as ERROR — templates
        are config-only and never directly runnable.

        Externally-owned processes are refused so a REST start cannot
        spawn a container-crossing duplicate: the broker when
        ``zmq_broker_embedded=False``, role-STRATEGY processes when
        ``strategies_embedded=False``, and market-data publishers under
        the ``API`` autostart profile (they belong to the feed
        container). Each check inspects both resolved and raw tags/role
        because the config builder can drop tags when no parameter
        schema is present. This is a backend invariant, not a UI-only
        guard.

        This manual lock-taker owns the first-start-leak cleanup for the
        markers it caused: if the name was NOT already watchdog-managed
        when the start began and :meth:`start_process` then raises, it
        clears the watchdog markers so a failed manual start of a
        brand-new name leaks nothing. Conversely, a failed manual start
        of an already-managed name (e.g. a publisher mid-backoff) does
        NOT clear the markers, so the watchdog can still recover it.

        Args:
            name: Process name from registry.
            mode: Execution mode override (thread/process).
            parameters: Constructor parameters override for the process.
            expected_attestation: Identity authorized by the REST preflight,
                or None for trusted internal callers.

        Returns:
            Typed result with operation status, message, and optional public_id.
        """
        observed_stop_generation = self._stop_request_generation.get(name, 0)
        if is_executor_instance(name):
            return await self._start_executor_instance_with_attestation(
                name,
                mode,
                expected_attestation,
                observed_stop_generation,
            )
        if is_executor_template(name):
            return ProcessStartResult(
                status=StartProcessStatusEnum.ERROR,
                message=(
                    f"'{name}' is an executor template — start "
                    f"'{name}_w<wallet_short>' for a specific wallet"
                ),
            )
        if expected_attestation is None:
            running_result = self._already_running_start_result(name)
            if running_result is not None:
                return running_result
        return await self._start_configured_process_with_attestation(
            name,
            mode,
            parameters,
            expected_attestation,
            observed_stop_generation,
        )

    async def _cancel_pending_restart(self, name: str) -> None:
        """Cancel and join every pending delayed-restart task for ``name``.

        Pops the ``_restart_tasks`` entry and cancels it if it is still
        live. The cancel lands cleanly because the only cancellable point
        in :meth:`_delayed_restart` is the backoff ``asyncio.sleep``,
        which runs OUTSIDE the per-name lock; a task still queued on the
        lock is interrupted at its ``acquire`` await. MUST be called
        WITHOUT holding ``_restart_lock_for(name)`` so the awaited task
        can never deadlock against the caller.

        Loops until no live task remains for the name: a failed-respawn
        task can schedule a SUCCESSOR ``_delayed_restart`` into
        ``_restart_tasks[name]`` while it runs, so cancelling a single
        entry is not enough — awaiting the cancelled task lets that
        successor be observed and cancelled in turn. The
        bound is the escalation ceiling, so the loop always terminates.

        Args:
            name: Process name whose pending restarts should be dropped.
        """
        while True:
            pending = self._restart_tasks.pop(name, None)
            if pending is None:
                return
            if not pending.done():
                pending.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await pending

    async def _cancel_process_task(self, name: str) -> None:
        """Cancel and await the asyncio task for a process.

        Args:
            name: Process name whose task should be cancelled.
        """
        if name not in self.process_tasks:
            return
        task = self.process_tasks[name]
        if not task.done():
            logger.info(f"Cancelling task '{name}'")
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        del self.process_tasks[name]

    async def _stop_process_by_name_locked(
        self,
        name: str,
    ) -> tuple[ProcessStopResult, bool]:
        """Stop one process while the caller owns its per-name lock.

        Args:
            name: Process name to stop.

        Returns:
            Typed stop result and whether the stopped process was a strategy.
        """
        await self._cancel_restart_tasks_locked(name)
        was_strategy = self.process_roles.get(name) is ProcessRoleEnum.STRATEGY
        live_task = self.process_tasks.get(name)
        has_live_task = live_task is not None and not live_task.done()
        if name not in self.started_processes and not has_live_task:
            logger.warning(f"Process '{name}' is not running")
            self._clear_watchdog_state(name)
            self._unpark(name)
            return (
                ProcessStopResult(
                    status=StopProcessStatusEnum.NOT_RUNNING,
                    message=f"Process '{name}' is not running",
                ),
                was_strategy,
            )
        self.expected_terminations.add(name)
        try:
            await self._cancel_process_task(name)
            instance = self.started_processes.get(name)
            if instance is not None:
                logger.info(f"Stopping process '{name}'")
                await instance.stop()
            self.started_processes.pop(name, None)
            self.process_lifecycles.pop(name, None)
            self.process_roles.pop(name, None)
            logger.info(f"Process '{name}' stopped successfully")
            await self._finalize_process_run(name, ProcessRunStatusEnum.CANCELLED)
            self._clear_watchdog_state(name)
            self._unpark(name)
            return (
                ProcessStopResult(
                    status=StopProcessStatusEnum.SUCCESS,
                    message=f"Process '{name}' stopped successfully",
                ),
                was_strategy,
            )
        finally:
            self.expected_terminations.discard(name)

    async def stop_process_by_name(self, name: str) -> ProcessStopResult:
        """Stop a running process by name.

        Emits a ``processes.events.summary`` snapshot — and a
        ``strategies.events.list`` snapshot when the stopped process
        carried the STRATEGY role — after the spawner releases so
        subscribers refresh without polling.

        A stop always wins, even when no live process entry exists:
        desired=STOPPED is set and any pending delayed-restart task is
        cancelled FIRST (synchronously, OUTSIDE the lock — the cancel must
        await the cancelled task, which only re-acquires the lock after its
        backoff sleep and is already cancelled, so there is no contention
        and no self-deadlock). The not-running check, the real stop, and
        ``_clear_watchdog_state`` then ALL run INSIDE the per-name restart
        lock so the stop serializes against an in-flight manual
        start or a watchdog respawn that holds the same lock: the stop
        waits, then either sees the now-started process and stops it, or
        the in-flight start sees desired=STOPPED in its post-spawn re-check
        and tears the just-started process down. The not-running path
        clears the watchdog state so the STOPPED marker never leaks.
        "Running" means EITHER a tracked instance in
        ``started_processes`` OR a live task in ``process_tasks``: a
        task-only survivor (an instance whose ``started_processes``
        entry was lost) is still cancelled and finalized instead of
        being reported NOT_RUNNING — the 2026-07-08 zombie was exactly
        a live task the old check refused to stop.

        Once the lock is held the stop re-cancels every restart task for
        the name via :meth:`_cancel_restart_tasks_locked`: a manual
        start that failed and re-armed recovery during the pre-lock
        ``_cancel_pending_restart`` window could have created a fresh
        delayed-restart task that ``_clear_watchdog_state`` would only POP
        (not cancel), leaving an orphan sleeper that could later respawn
        against an already-running name. Re-cancelling under the lock
        guarantees no restart task survives the stop, regardless of the
        pre-lock window.

        Args:
            name: Process name to stop.

        Returns:
            Typed result with operation status and message.
        """
        self._stop_request_generation[name] = self._stop_request_generation.get(name, 0) + 1
        self._desired_state[name] = _DesiredState.STOPPED
        await self._cancel_pending_restart(name)
        try:
            async with self._restart_lock_for(name):
                result, was_strategy = await self._stop_process_by_name_locked(name)
            if result.status is StopProcessStatusEnum.SUCCESS:
                await self._emit_summary_snapshot()
                if was_strategy:
                    await self._emit_strategy_list_snapshot()
            return result
        except Exception as e:
            logger.error(f"Failed to stop process '{name}': {e}")
            return ProcessStopResult(status=StopProcessStatusEnum.ERROR, message=str(e))

    async def get_process_status(self, name: str) -> ProcessStatusResult:
        """Get current status of a process.

        Args:
            name: Process name to query.

        Returns:
            Typed status with running state, role, lifecycle and details.
        """
        is_running = name in self.started_processes
        details: JsonObject | None = None
        instance = self.started_processes.get(name)
        if instance:
            try:
                details = instance.get_status()
            except Exception as e:
                logger.warning(f"Failed to get status from process '{name}': {e}")
        await asyncio.sleep(0)
        return ProcessStatusResult(
            name=name,
            running=is_running,
            role=(self.process_roles.get(name) or ProcessRoleEnum.CORE),
            lifecycle=self.process_lifecycles.get(name, ProcessLifecycleEnum.LONG_RUNNING),
            active_public_id=self.active_runs.get(name),
            details=details,
        )

    async def get_recent_runs(
        self,
        *,
        limit: int = 50,
        name: str | None = None,
    ) -> list[dict[str, Any]]:
        """Retrieve recent process run records.

        Args:
            limit: Maximum number of records to return.
            name: Optional process name filter.

        Returns:
            List of run record dictionaries.
        """
        return await self._run_recorder.get_recent_runs(limit=limit, name=name)

    async def get_core_health(self) -> HealthStatus:
        """Check health of enabled long-running CORE processes.

        Returns "healthy" when all enabled long-running CORE processes are
        running, or "error" when any are missing. Disabled CORE processes
        and completed one-shot CORE processes are ignored.

        An ``ON_FAILURE`` CORE process that reached a benign TERMINAL-CLEAN
        state under its current config generation is also accepted, NOT reported
        as ERROR: the reconcile loop deliberately keeps it at rest (see
        :attr:`_terminal_no_restart_generation`), so an enabled-but-resting feed
        like ``paper_feed_publisher`` no longer turns the container unhealthy.
        Acceptance is restricted to ``ON_FAILURE`` because only there does a
        terminal marker GUARANTEE a clean exit — an ``ON_FAILURE`` process that
        FAILS is restarted (never tombstoned), so a marker implies a clean exit.
        A ``NEVER`` process is tombstoned on ANY exit including a crash, so a
        missing ``NEVER`` CORE still flags ERROR. A crash, a mid-restart
        backoff, a not-yet-started process, or a parked process (which returns
        ERROR before this loop) likewise still flags ERROR.

        Bare executor templates (``executor_<exchange>``) are skipped:
        they are config-only entries expanded into per-wallet instances
        by :meth:`spawn_per_wallet_executors`. Instance-level CORE
        startup failures already escalate via
        :class:`CoreProcessStartupError` at boot, so health checks do
        not need to re-validate each per-wallet instance individually.

        In API-only mode (no autostart), returns "healthy" unless a
        manually started process has PARKED (restart budget exhausted) —
        the parked check runs before every other branch, including this
        one and the TTL cache, because it is the only level-triggered
        backstop for a parked executor whose alert burst was lost.

        Returns:
            "healthy" or "error" as HealthStatus string.

        The result of the configs scan is cached for
        ``_CORE_HEALTH_CACHE_TTL_S`` seconds on a monotonic clock to
        avoid a Postgres roundtrip on every probe — the endpoint is
        hit by the frontend market-data poll, the Docker healthcheck,
        and operator dashboards, and ``process_configs`` shares the
        connection pool with the kraken tick-writer which can stall
        the query up to ~1.5s under prod load. Cache staleness of up
        to ``_CORE_HEALTH_CACHE_TTL_S`` is acceptable: container
        orchestrators probe every 30s and operator dashboards refresh
        every 5-10s, both within tolerance for noticing a freshly-
        died CORE process.
        """
        if self._parked_processes:
            self._core_health_cache = (time.monotonic(), HealthStatusEnum.ERROR)
            return HealthStatusEnum.ERROR
        if self.settings.server_api_only:
            return HealthStatusEnum.HEALTHY
        now = time.monotonic()
        cached = self._core_health_cache
        if cached is not None and (now - cached[0]) < _CORE_HEALTH_CACHE_TTL_S:
            return cached[1]
        configs = await self.get_process_configs()
        registry_catalog = build_strategy_process_registry_catalog()
        status: HealthStatus = HealthStatusEnum.HEALTHY
        for persisted_config in configs:
            config = _with_effective_process_role_for_read(
                persisted_config,
                registry_catalog,
            )
            if is_executor_template(config.name):
                continue
            terminal_clean_accepted = (
                config.restart_policy is ProcessRestartPolicyEnum.ON_FAILURE
                and self._terminal_no_restart_generation.get(config.name)
                == self._config_generation(config)
            )
            if (
                config.enabled
                and self.autostart_includes(config)
                and config.role is ProcessRoleEnum.CORE
                and config.lifecycle is ProcessLifecycleEnum.LONG_RUNNING
                and config.name not in self.started_processes
                and not terminal_clean_accepted
            ):
                status = HealthStatusEnum.ERROR
                break
        self._core_health_cache = (now, status)
        return status

    async def sync_registry_to_database(self) -> None:
        """Delegate to registry_syncer.sync_registry_to_database."""
        await self._registry_syncer.sync_registry_to_database()

    async def create_process_config(
        self,
        *,
        name: str,
        class_path: str,
        method: str,
        enabled: bool,
        mode: ProcessMode,
        parameters: dict[str, Any],
        lifecycle: ProcessLifecycleEnum,
        role: ProcessRoleEnum,
        tags: Iterable[str],
        parameters_schema: JsonObject | None = None,
        note: str | None = None,
        template: str | None = None,
    ) -> None:
        """Create a new process configuration in the database.

        Emits a ``processes.events.configured`` snapshot after the
        insert commits — and a ``strategies.events.list`` snapshot
        when the new config carries the STRATEGY role — so subscribers
        refresh without polling.

        Args:
            name: Process name.
            class_path: Fully qualified class path.
            method: Method to invoke on the class.
            enabled: Whether the process is enabled.
            mode: Execution mode (thread/process).
            parameters: Constructor parameters dict.
            lifecycle: Process lifecycle type.
            role: Process role classification.
            tags: Process tags for categorization.
            parameters_schema: Optional JSON schema for parameters.
            note: Optional descriptive note.
            template: Source-template registry name persisted on the row.
        """
        validate_delegate_config_references(name, template, parameters)
        await self._registry_syncer.create_process_config(
            name=name,
            class_path=class_path,
            method=method,
            enabled=enabled,
            mode=mode,
            parameters=parameters,
            lifecycle=lifecycle,
            role=role,
            tags=tags,
            parameters_schema=parameters_schema,
            note=note,
            template=template,
        )
        await self._emit_configured_snapshot()
        await self._emit_summary_snapshot()
        if role is ProcessRoleEnum.STRATEGY:
            await self._emit_strategy_list_snapshot()

    async def update_process_config(
        self,
        *,
        name: str,
        enabled: bool | None = None,
        restart_nonce: str | None = None,
        updated_by: str,
        is_strategy: bool = False,
    ) -> None:
        """Mutate a process's DB desired-state (enabled / restart nonce).

        Delegates to the registry syncer's bitemporal update, then emits a
        ``processes.events.configured`` snapshot (and a
        ``strategies.events.list`` snapshot when ``is_strategy``) so
        subscribers refresh without polling. This persists DESIRED state
        only; the owning coordinator's reconcile loop converges the
        actually-running process — this method never starts or stops
        anything locally, so it is safe to call on the API node for a
        remotely-owned process.

        Args:
            name: Process name whose desired state to mutate.
            enabled: New enabled flag, or None to leave it unchanged.
            restart_nonce: New restart generation token, or None to leave
                it unchanged.
            updated_by: Principal recorded in the temporal audit trail.
            is_strategy: Whether the target carries the STRATEGY role, so
                the strategy-list snapshot is refreshed too.

        Raises:
            KeyError: If no active config exists for ``name`` (mapped to
                404 by the REST layer).
        """
        await self._registry_syncer.update_process_config(
            name=name,
            enabled=enabled,
            restart_nonce=restart_nonce,
            updated_by=updated_by,
        )
        await self._emit_configured_snapshot()
        await self._emit_summary_snapshot()
        if is_strategy:
            await self._emit_strategy_list_snapshot()

    async def update_process_config_parameters(
        self,
        *,
        name: str,
        parameters: dict[str, Any],
        updated_by: str,
    ) -> dict[str, Any]:
        """Replace a strategy config's ``parameters`` subtree (scope editor).

        Delegates to the registry syncer's bitemporal parameters-writer, then
        emits ``processes.events.configured`` + ``strategies.events.list``
        snapshots so subscribers refresh without polling. Persists DESIRED
        config only; NO restart is triggered — the change applies on the next
        (re)start, so this is safe to call on the API node for a remotely-owned
        strategy.

        Args:
            name: Process name whose parameters to replace.
            parameters: The new full ``parameters`` dict to persist.
            updated_by: Principal recorded in the temporal audit trail.

        Returns:
            The persisted ``parameters`` dict (after the seeded-identity
            back-fill), so the REST layer can echo the saved scope.

        Raises:
            KeyError: If no active config exists for ``name`` (mapped to 404
                by the REST layer).
        """
        persisted = await self._registry_syncer.update_process_config_parameters(
            name=name,
            parameters=parameters,
            updated_by=updated_by,
        )
        await self._emit_configured_snapshot()
        await self._emit_summary_snapshot()
        await self._emit_strategy_list_snapshot()
        return persisted
