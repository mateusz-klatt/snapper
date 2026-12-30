"""Process management schemas for the REST API.

This module defines request/response schemas for the process management
endpoints, supporting process lifecycle operations (start, stop, create).

Schema hierarchy follows these rules:

- Nested structural schemas (fields inside other schemas) inherit ``StrictBody``
  (strict validation, no provenance fields).
- Top-level response schemas use ``PayloadResponse[..., XxxData]`` wrapping
  a new ``XxxData(StrictDataSchema)`` that carries the domain fields.
- Schemas that are payloads in ``PayloadListResponse`` stay as
  ``StrictDataSchema`` (first-class objects with their own provenance).
- Request schemas stay as ``StrictDataSchema``.
"""

from typing import Literal

from pydantic import Field

from snapper.api.schemas.base import PayloadListResponse
from snapper.api.schemas.base import PayloadRequest
from snapper.api.schemas.base import PayloadResponse
from snapper.api.schemas.base import StrictBody
from snapper.api.schemas.base import StrictDataSchema
from snapper.core.json_types import JsonObject
from snapper.core.strategy_order_cap import OrderBaseQuantityCap
from snapper.core.types import ProcessLifecycleType
from snapper.core.types import ProcessMode
from snapper.core.types import ProcessRoleType
from snapper.core.types import ProcessRunStatusType
from snapper.core.types import SpawnerProcessStatus
from snapper.core.types import StartProcessStatus
from snapper.core.types import StopProcessStatus
from snapper.messaging.schemas.data import ProcessSummaryItem

_UNIQUE_PROCESS_NAME_DESC = "Unique process name"
_CLASS_PATH_DESC = "Full Python class path"
_METHOD_DESC = "Entry point method name"
_LIFECYCLE_DESC = "Process lifecycle type"
_ROLE_DESC = "Process role category"
_PROCESS_NAME_DESC = "Process name"
_RUNNING_DESC = "Whether process is currently running"
_ENABLED_DESC = "Whether process autostarts on boot"

__all__ = [
    "ProcessStartRequest",
    "ProcessCreateRequest",
    "TradeStartRequest",
    "BacktestRequest",
    "ProcessStatus",
    "StrategyStatusPayload",
    "SystemStatusData",
    "SystemStatusResponse",
    "BacktestStatusData",
    "BacktestStatusResponse",
    "BacktestOutputData",
    "BacktestOutputResponse",
    "AvailableProcess",
    "AvailableProcessesResponse",
    "ConfiguredProcess",
    "ConfiguredProcessesResponse",
    "ProcessCreatedInfo",
    "ProcessCreateData",
    "ProcessCreateResponse",
    "ProcessSchemaData",
    "ProcessSchemaResponse",
    "ProcessCategoryCount",
    "ProcessSummaryData",
    "ProcessSummaryResponse",
    "ProcessRun",
    "ProcessRunsResponse",
    "ProcessRuntimeStatusData",
    "ProcessRuntimeStatusResponse",
    "ProcessStartData",
    "ProcessStartResponse",
    "ProcessStopData",
    "ProcessStopResponse",
    "StrategyProcess",
    "StrategyListResponse",
    "StrategyVisibilityRead",
    "StrategyVisibilityBody",
    "UpdateStrategyVisibilityCommand",
    "StrategyVisibilityResponse",
    "ProcessLifecycleType",
    "ProcessRoleType",
    "ProcessRunStatusType",
]


class ProcessStartBody(StrictBody):
    """Process start request body.

    Runtime overrides apply to this run only and are not persisted
    to boot config.  Use the Settings API to change persistent config.

    Attributes:
        mode: Execution mode (thread/process) override for this run.
        parameters: Constructor parameters override for this run.
    """

    mode: ProcessMode | None = Field(
        None,
        description="Execution mode (thread/process) override for this run",
        examples=["thread", "process"],
    )
    parameters: JsonObject | None = Field(
        None,
        description="Constructor parameters override for this run",
        examples=[{"endpoint": "tcp://0.0.0.0:5555"}],
    )


class ProcessStartRequest(PayloadRequest[Literal["process_start_request"], ProcessStartBody]):
    """Process start request envelope.

    Attributes:
        type: Payload item type discriminator.
    """

    type: Literal["process_start_request"] = "process_start_request"


class ProcessCreateBody(StrictBody):
    """Process creation request body.

    Attributes:
        name: Unique process name (lowercase alphanumeric with underscores).
        template: Registered process identifier used as template.
        enabled: Whether process should autostart on boot.
        mode: Execution mode override (thread/process).
        parameters: Constructor parameters dict.
        note: Optional note stored alongside configuration.
    """

    name: str = Field(
        ...,
        description=_UNIQUE_PROCESS_NAME_DESC,
        pattern=r"^[a-z0-9_]+$",
        min_length=3,
        max_length=64,
    )
    template: str = Field(
        ...,
        description="Registered process identifier used as template",
    )
    enabled: bool | None = Field(
        None,
        description="Whether process should autostart on boot",
    )
    mode: ProcessMode | None = Field(
        None,
        description="Execution mode override (thread/process)",
    )
    parameters: JsonObject | None = Field(
        None,
        description="Constructor parameters",
    )
    note: str | None = Field(
        None,
        description="Optional note stored alongside configuration",
        max_length=512,
    )


class ProcessCreateRequest(PayloadRequest[Literal["process_create_request"], ProcessCreateBody]):
    """Process creation request envelope.

    Attributes:
        type: Payload item type discriminator.
    """

    type: Literal["process_create_request"] = "process_create_request"


class TradeStartBody(StrictBody):
    """Trade execution start request body.

    Attributes:
        strategy: Strategy name to trade with.
        paper: Enable paper trading mode.
    """

    strategy: str = Field(description="Strategy name to trade with")
    paper: bool = Field(default=False, description="Enable paper trading mode")


class TradeStartRequest(PayloadRequest[Literal["trade_start_request"], TradeStartBody]):
    """Trade execution start request envelope.

    Attributes:
        type: Payload item type discriminator.
    """

    type: Literal["trade_start_request"] = "trade_start_request"


class BacktestBody(StrictBody):
    """Backtest request body.

    Attributes:
        strategy: Strategy name to backtest.
        start: Start date in YYYY-MM-DD format.
        end: End date in YYYY-MM-DD format.
    """

    strategy: str = Field(description="Strategy name to backtest")
    start: str = Field(description="Start date in YYYY-MM-DD format")
    end: str = Field(description="End date in YYYY-MM-DD format")


class BacktestRequest(PayloadRequest[Literal["backtest_request"], BacktestBody]):
    """Backtest request envelope.

    Attributes:
        type: Payload item type discriminator.
    """

    type: Literal["backtest_request"] = "backtest_request"


class ProcessStatus(StrictBody):
    """Process status nested structural schema.

    Represents the current status of a single process. Used as a nested
    field inside other schemas (e.g. SystemStatusData).

    Attributes:
        status: Process status (not_running, running, stopped, completed, error).
        pid: Process ID if running.
        started_at: Start time in ISO format.
        command: Command that was executed.
        exit_code: Exit code if stopped.
        error: Error message if failed.
    """

    status: SpawnerProcessStatus = Field(
        description="Process status: not_running, running, stopped, completed, error"
    )
    pid: int | None = Field(default=None, description="Process ID if running")
    started_at: str | None = Field(default=None, description="Start time in ISO format")
    command: str | None = Field(default=None, description="Command that was executed")
    exit_code: int | None = Field(default=None, description="Exit code if stopped")
    error: str | None = Field(default=None, description="Error message if failed")


class StrategyStatusPayload(StrictBody):
    """Strategy process status payload for the system status endpoint.

    Nested structural schema used inside SystemStatusData.

    Attributes:
        strategy_name: Name of the strategy.
        status: Current strategy status string.
        details: Full raw status dictionary from the process.
        signals_generated: Number of signals generated.
        trades_executed: Number of trades executed.
        last_signal: Last signal description.
        last_signal_time: Timestamp of last signal.
        pnl: Current profit and loss.
        pid: Process ID.
        uptime: Process uptime string.
    """

    strategy_name: str = Field(description="Strategy name")
    status: str = Field(description="Current strategy status")
    details: JsonObject = Field(default={}, description="Full raw status")
    signals_generated: int | None = Field(None, description="Signals generated count")
    trades_executed: int | None = Field(None, description="Trades executed count")
    last_signal: str | None = Field(None, description="Last signal description")
    last_signal_time: str | None = Field(None, description="Last signal timestamp")
    pnl: float | None = Field(None, description="Current PnL")
    pid: int | None = Field(None, description="Process ID")
    uptime: str | None = Field(None, description="Process uptime")


class ProcessCategoryCount(StrictBody):
    """Running/total count for a process category.

    Nested structural schema used inside ProcessSummaryData.

    Attributes:
        running: Number of currently running processes.
        total: Total number of configured processes.
    """

    running: int = Field(description="Number of currently running processes")
    total: int = Field(description="Total number of configured processes")


class ProcessCreatedInfo(StrictBody):
    """Process creation info nested structural schema.

    Used inside ProcessCreateData to describe the created process.

    Attributes:
        name: Unique process name.
        template: Template used for creation.
    """

    name: str = Field(description=_UNIQUE_PROCESS_NAME_DESC)
    template: str = Field(description="Template used for creation")


class SystemStatusData(StrictDataSchema[Literal["system_status"]]):
    """System-wide status data schema.

    Provides status of the trader process, backtests, and active strategies.

    Attributes:
        type: Payload item type discriminator.
        trader: Trader process status.
        backtests: Status of backtest processes by ID.
        strategies: List of active strategies from strategy_runner.
    """

    type: Literal["system_status"] = "system_status"
    trader: ProcessStatus
    backtests: dict[str, ProcessStatus]
    strategies: list[StrategyStatusPayload] = Field(
        default=[], description="List of active strategies from strategy_runner"
    )


class SystemStatusResponse(PayloadResponse[Literal["system_status_response"], SystemStatusData]):
    """System-wide status REST response envelope.

    Attributes:
        type: Payload item type discriminator.
    """

    type: Literal["system_status_response"] = "system_status_response"


class BacktestStatusData(StrictDataSchema[Literal["backtest_status"]]):
    """Backtest status data schema.

    Represents the current status of a backtest run.

    Attributes:
        type: Payload item type discriminator.
        status: Backtest status.
        backtest_id: Unique backtest identifier.
        pid: Process ID if running.
        strategy: Strategy being backtested.
        start_date: Backtest start date.
        end_date: Backtest end date.
        error: Error message if failed.
    """

    type: Literal["backtest_status"] = "backtest_status"
    status: SpawnerProcessStatus
    backtest_id: str | None = None
    pid: int | None = None
    strategy: str | None = None
    start_date: str | None = None
    end_date: str | None = None
    error: str | None = None


class BacktestStatusResponse(
    PayloadResponse[Literal["backtest_status_response"], BacktestStatusData]
):
    """Backtest status REST response envelope.

    Attributes:
        type: Payload item type discriminator.
    """

    type: Literal["backtest_status_response"] = "backtest_status_response"


class BacktestOutputData(StrictDataSchema[Literal["backtest_output"]]):
    """Backtest output data schema.

    Contains output lines from a backtest run.

    Attributes:
        type: Payload item type discriminator.
        backtest_id: Unique backtest identifier.
        output_lines: List of output lines.
        status: Current backtest status.
    """

    type: Literal["backtest_output"] = "backtest_output"
    backtest_id: str
    output_lines: list[str]
    status: SpawnerProcessStatus


class BacktestOutputResponse(
    PayloadResponse[Literal["backtest_output_response"], BacktestOutputData]
):
    """Backtest output REST response envelope.

    Attributes:
        type: Payload item type discriminator.
    """

    type: Literal["backtest_output_response"] = "backtest_output_response"


class AvailableProcess(StrictDataSchema[Literal["available_process"]]):
    """Available process template response schema.

    Describes a registered process that can be instantiated.
    First-class payload in AvailableProcessesResponse.

    Attributes:
        type: Payload item type discriminator.
        name: Process identifier.
        class_path: Full Python class path.
        method: Entry point method name.
        description: Human-readable description.
        lifecycle: Process lifecycle type (long_running/one_shot).
        role: Process role category.
        tags: Categorization tags.
        parameters_schema: JSON Schema for parameters.
    """

    type: Literal["available_process"] = "available_process"
    name: str = Field(description="Process identifier")
    class_path: str = Field(description=_CLASS_PATH_DESC)
    method: str = Field(description=_METHOD_DESC)
    description: str = Field(description="Human-readable description")
    lifecycle: ProcessLifecycleType = Field(description=_LIFECYCLE_DESC)
    role: ProcessRoleType = Field(description=_ROLE_DESC)
    tags: list[str] = Field(default=[], description="Categorization tags")
    parameters_schema: JsonObject | None = Field(None, description="JSON Schema for parameters")


class AvailableProcessesResponse(
    PayloadListResponse[Literal["available_processes"], AvailableProcess]
):
    """Available processes list response schema.

    Attributes:
        type: Payload item type discriminator.
        payload: List of available process templates.
        count: Total number of available processes.
    """

    type: Literal["available_processes"] = "available_processes"


class ConfiguredProcess(StrictDataSchema[Literal["configured_process"]]):
    """Configured process response schema.

    Describes a process configuration with its current runtime state.
    First-class payload in ConfiguredProcessesResponse.

    The ``kind`` discriminator separates two response shapes:

    - ``kind="template"``: a bare executor template
      (``executor_<exchange>``) that the per-wallet spawner expands
      into one runnable instance per active credential. Templates are
      configuration-only — UI should not render Start/Stop affordances
      and the ``running`` flag is always ``False``.
    - ``kind="instance"``: a directly runnable process — either a
      regular process (broker, feed, strategy) or a per-wallet
      executor instance synthesized at runtime. Per-wallet instances
      additionally populate ``wallet_public_id`` and ``parent_template``.

    Attributes:
        type: Payload item type discriminator.
        name: Unique process name.
        enabled: Whether process autostarts on boot.
        running: Whether process is currently running.
        mode: Execution mode (thread/process).
        class_path: Full Python class path.
        method: Entry point method name.
        parameters: Constructor parameters dict.
        note: Optional note.
        lifecycle: Process lifecycle type.
        role: Process role category.
        tags: Categorization tags.
        parameters_schema: JSON Schema for parameters.
        is_one_shot: Whether process is one-shot task.
        active_public_id: Active public ID if running.
        kind: ``template`` for config-only executor templates;
            ``instance`` for runnable processes.
        wallet_public_id: Wallet UUID7 for per-wallet executor
            instances; ``None`` for templates and non-per-wallet rows.
        parent_template: Template name (e.g. ``executor_kraken``)
            this instance was synthesized from; ``None`` for templates
            and non-per-wallet rows.
        coordinator: Slug of the node that owns this process
            (e.g. ``coord-0`` for the API, ``coord-1`` for the feed
            container); ``None`` when a remote owner is unknown because
            its summary has not been observed.
        coordinator_label: Human-readable label for the owning node
            (``API`` / ``Feed`` / ``Strategies``); ``None`` for the
            single-container ``ALL`` profile or an unknown owner.
        managed_remotely: True when this node does not run the process
            under its autostart profile (a dedicated feed container owns
            it). The UI disables Start/Stop/Restart for such rows so it
            cannot spawn a duplicate publisher in the API container.
    """

    type: Literal["configured_process"] = "configured_process"
    name: str = Field(description=_UNIQUE_PROCESS_NAME_DESC)
    enabled: bool = Field(description=_ENABLED_DESC)
    running: bool = Field(description=_RUNNING_DESC)
    mode: ProcessMode = Field(description="Execution mode (thread/process)")
    class_path: str = Field(description=_CLASS_PATH_DESC)
    method: str = Field(description=_METHOD_DESC)
    parameters: JsonObject = Field(default={}, description="Constructor parameters")
    note: str | None = Field(None, description="Optional note")
    lifecycle: ProcessLifecycleType = Field(description=_LIFECYCLE_DESC)
    role: ProcessRoleType = Field(description=_ROLE_DESC)
    tags: list[str] = Field(default=[], description="Categorization tags")
    parameters_schema: JsonObject | None = Field(None, description="JSON Schema for parameters")
    is_one_shot: bool = Field(description="Whether process is one-shot task")
    active_public_id: str | None = Field(None, description="Active public ID if running")
    kind: Literal["template", "instance"] = Field(
        description="``template`` for config-only executor templates; ``instance`` for runnable rows"
    )
    wallet_public_id: str | None = Field(
        None, description="Wallet UUID7 for per-wallet executor instances; None otherwise"
    )
    parent_template: str | None = Field(
        None, description="Template the per-wallet instance was synthesized from; None otherwise"
    )
    template: str | None = Field(
        None,
        description=(
            "Registry name (``template or name``) this config was created from; lets the "
            "scope editor resolve the strategy's declared reference-identity params. None when "
            "the config carries no registry template."
        ),
    )
    coordinator: str | None = Field(
        None,
        description="Slug of the node owning this process; None when a remote owner is unknown",
    )
    coordinator_label: str | None = Field(
        None,
        description="Human-readable label for the owning node (API/Feed/Strategies); "
        "None for the single-container ALL profile or an unknown owner",
    )
    managed_remotely: bool = Field(
        default=False,
        description="True when a remote node (e.g. the feed container) owns this process",
    )


class ConfiguredProcessesResponse(
    PayloadListResponse[Literal["configured_processes"], ConfiguredProcess]
):
    """Configured processes list response schema.

    Attributes:
        type: Payload item type discriminator.
        payload: List of configured processes.
        count: Total number of configured processes.
    """

    type: Literal["configured_processes"] = "configured_processes"


class ProcessSummaryData(StrictDataSchema[Literal["process_summary"]]):
    """Lightweight process summary data for the overview dashboard.

    Attributes:
        type: Payload item type discriminator.
        coordinator: Topic-safe slug identifying the API node that built
            this response (e.g. ``coord-0``). Mirrors the launcher's
            summary-event topic suffix so the per-process rows below can
            be attributed to the container that sampled them. Defaults to
            ``coord-0`` so a strict consumer can still decode older
            payloads emitted before this field existed; the API always
            sets it explicitly when building a response.
        coordinator_label: Human-readable label for the emitting node
            (``API`` / ``Feed`` / ``Strategies``); ``None`` for the
            single-container ``ALL`` profile.
        feeds: Count of feed publisher processes.
        strategies: Count of strategy processes.
        executors: Count of executor processes.
        brokers: Count of broker processes.
        processes: Per-process status rows for this node, including the
            per-process RSS/CPU samples the launcher captured. Defaults
            to an empty list for backward compatibility. The legacy
            category counts above are retained unchanged so existing
            consumers keep working.
    """

    type: Literal["process_summary"] = "process_summary"
    coordinator: str = Field(
        default="coord-0", description="Topic-safe slug of the emitting API node"
    )
    coordinator_label: str | None = Field(
        default=None,
        description="Human-readable label for the emitting node (API/Feed/Strategies); "
        "None for the single-container ALL profile",
    )
    feeds: ProcessCategoryCount = Field(description="Feed publisher process counts")
    strategies: ProcessCategoryCount = Field(description="Strategy process counts")
    executors: ProcessCategoryCount = Field(description="Executor process counts")
    brokers: ProcessCategoryCount = Field(description="Broker process counts")
    processes: list[ProcessSummaryItem] = Field(
        default_factory=list, description="Per-process status rows for this node"
    )


class ProcessSummaryResponse(
    PayloadResponse[Literal["process_summary_response"], ProcessSummaryData]
):
    """Process summary REST response envelope.

    Attributes:
        type: Payload item type discriminator.
    """

    type: Literal["process_summary_response"] = "process_summary_response"


class StrategyProcess(StrictDataSchema[Literal["strategy_process"]]):
    """Lightweight strategy process info for read-only views.

    First-class payload in StrategyListResponse.

    Attributes:
        type: Payload item type discriminator.
        name: Unique process name.
        running: Whether process is currently running.
        enabled: Whether process autostarts on boot.
        mode: Execution mode (thread/process).
        strategy_class: Registered StrategyFactory key this process runs
            (recovered from the process tags), or None if not resolvable.
            Lets the UI pre-fill the backtest create form's strategy dropdown.
        coordinator: Owning coordinator slug from the summary cache, or
            None when unknown.
        coordinator_label: Human-readable label for the owning coordinator
            (``API`` / ``Feed`` / ``Strategies``); None for the ALL profile
            or an unknown owner.
        managed_remotely: True when another coordinator owns the strategy
            (Start/Stop hidden in the dashboard).
    """

    type: Literal["strategy_process"] = "strategy_process"
    name: str = Field(description=_UNIQUE_PROCESS_NAME_DESC)
    running: bool = Field(description=_RUNNING_DESC)
    enabled: bool = Field(description=_ENABLED_DESC)
    mode: ProcessMode = Field(description="Execution mode (thread/process)")
    strategy_class: str | None = Field(
        default=None,
        description="Registered StrategyFactory key this process runs (from tags); "
        "None if not resolvable. Used to pre-fill the backtest create form.",
    )
    coordinator: str | None = Field(
        default=None,
        description="Coordinator slug that owns/runs this strategy (from the "
        "cross-coordinator summary cache); None when unknown.",
    )
    coordinator_label: str | None = Field(
        default=None,
        description="Human-readable label for the owning coordinator "
        "(API/Feed/Strategies); None for the ALL profile or unknown.",
    )
    managed_remotely: bool = Field(
        default=False,
        description="True when another coordinator (the strategies container) "
        "owns this strategy — the dashboard hides Start/Stop.",
    )


class StrategyListResponse(PayloadListResponse[Literal["strategy_list"], StrategyProcess]):
    """Strategy processes list response.

    Attributes:
        type: Payload item type discriminator.
        payload: List of strategy processes.
        count: Total number of strategies.
    """

    type: Literal["strategy_list"] = "strategy_list"


class StrategyVisibilityRead(StrictDataSchema[Literal["strategy_visibility"]]):
    """Current built-in strategy visibility state and hidden process names.

    Carried on its own endpoint so ``StrategyProcess``, ``AvailableProcess``,
    and ``ConfiguredProcess`` keep their strict legacy wire shapes.

    Attributes:
        type: Payload item type discriminator.
        show_builtin: Whether bundled ``snapper.strategies`` entries are shown.
        hidden_strategy_names: Configured strategy names currently hidden.
        hidden_template_names: Registered template names currently hidden.
    """

    type: Literal["strategy_visibility"] = "strategy_visibility"
    show_builtin: bool = Field(
        description="Whether bundled snapper.strategies entries appear in lists and pickers"
    )
    hidden_strategy_names: list[str] = Field(
        default_factory=list,
        description="Configured built-in strategy names omitted when include_hidden=false",
    )
    hidden_template_names: list[str] = Field(
        default_factory=list,
        description="Registered built-in strategy template names omitted when include_hidden=false",
    )


class StrategyVisibilityBody(StrictBody):
    """Body updating whether built-in strategies appear in lists and pickers.

    Attributes:
        show_builtin: Desired ``strategies_show_builtin`` setting value.
    """

    show_builtin: bool = Field(
        description="Show bundled snapper.strategies entries in lists and pickers"
    )


class UpdateStrategyVisibilityCommand(
    PayloadRequest[Literal["update_strategy_visibility_command"], StrategyVisibilityBody]
):
    """Request envelope for ``POST /api/strategies/visibility``."""

    type: Literal["update_strategy_visibility_command"] = "update_strategy_visibility_command"


class StrategyVisibilityResponse(
    PayloadResponse[Literal["strategy_visibility_response"], StrategyVisibilityRead]
):
    """Response envelope returned by GET and POST ``/api/strategies/visibility``."""

    type: Literal["strategy_visibility_response"] = "strategy_visibility_response"


class ProcessCreateData(StrictDataSchema[Literal["process_create"]]):
    """Process creation data schema.

    Attributes:
        type: Payload item type discriminator.
        status: Operation status ('created').
        process: Created process info.
    """

    type: Literal["process_create"] = "process_create"
    status: Literal["created"] = Field(description="Operation status")
    process: ProcessCreatedInfo = Field(description="Created process info")


class ProcessCreateResponse(PayloadResponse[Literal["process_create_response"], ProcessCreateData]):
    """Process creation REST response envelope.

    Attributes:
        type: Payload item type discriminator.
    """

    type: Literal["process_create_response"] = "process_create_response"


class ProcessSchemaData(StrictDataSchema[Literal["process_schema"]]):
    """Process schema data.

    Describes a process template schema with default values.

    Attributes:
        type: Payload item type discriminator.
        name: Process identifier.
        description: Human-readable description.
        class_path: Full Python class path.
        method: Entry point method name.
        default_enabled: Default autostart setting.
        default_mode: Default execution mode.
        default_parameters: Default constructor parameters.
        reference_identity_params: Nested ``params`` keys that are identity
            label references, mapped to their kind
            (``wallet``/``operator``/``user``). A scoped-strategy launch UI
            renders a catalogue picker per entry (a ``user`` picker writes
            ``label:<username>`` so the backend membership scope-check runs).
        seeded_identity_params: Nested ``params`` keys auto-minted at
            persistence (correlation tokens). Never operator-authored, so a
            launch UI must not render them.
        lifecycle: Process lifecycle type.
    """

    type: Literal["process_schema"] = "process_schema"
    name: str = Field(description="Process identifier")
    description: str = Field(description="Human-readable description")
    class_path: str = Field(description=_CLASS_PATH_DESC)
    method: str = Field(description=_METHOD_DESC)
    default_enabled: bool = Field(description="Default autostart setting")
    default_mode: ProcessMode = Field(description="Default execution mode")
    default_parameters: JsonObject = Field(default={}, description="Default parameters")
    reference_identity_params: dict[str, str] = Field(
        default={},
        description="Nested identity label references (param name -> kind)",
    )
    seeded_identity_params: list[str] = Field(
        default=[],
        description="Nested auto-minted identity params (never operator-authored)",
    )
    lifecycle: ProcessLifecycleType = Field(description=_LIFECYCLE_DESC)


class ProcessSchemaResponse(PayloadResponse[Literal["process_schema_response"], ProcessSchemaData]):
    """Process schema REST response envelope.

    Attributes:
        type: Payload item type discriminator.
    """

    type: Literal["process_schema_response"] = "process_schema_response"


class ProcessRun(StrictDataSchema[Literal["process_run"]]):
    """Process run record response schema.

    Represents a single execution run of a process.
    First-class payload in ProcessRunsResponse.

    Attributes:
        type: Payload item type discriminator.
        public_id: Unique run identifier.
        process_name: Process name.
        status: Run status.
        role: Process role.
        lifecycle: Process lifecycle.
        parameters: Run parameters.
        result: Run result if completed.
        error: Error message if failed.
        tags: Process tags.
        started_at: Start time in ISO format.
        completed_at: Completion time if finished.
    """

    type: Literal["process_run"] = "process_run"
    public_id: str = Field(description="Unique run identifier")
    process_name: str = Field(description=_PROCESS_NAME_DESC)
    status: ProcessRunStatusType = Field(description="Run status")
    role: ProcessRoleType = Field(description="Process role")
    lifecycle: ProcessLifecycleType = Field(description="Process lifecycle")
    parameters: JsonObject | None = Field(None, description="Run parameters")
    result: JsonObject | None = Field(None, description="Run result if completed")
    error: str | None = Field(None, description="Error message if failed")
    tags: list[str] = Field(default=[], description="Process tags")
    started_at: str = Field(description="Start time in ISO format")
    completed_at: str | None = Field(None, description="Completion time if finished")


class ProcessRunsResponse(PayloadListResponse[Literal["process_runs"], ProcessRun]):
    """Process runs list response schema.

    Attributes:
        type: Payload item type discriminator.
        payload: List of process runs.
        count: Total number of runs.
    """

    type: Literal["process_runs"] = "process_runs"


class ProcessRuntimeStatusData(StrictDataSchema[Literal["process_runtime_status"]]):
    """Process runtime status data schema.

    Represents the current runtime state of a process.

    Attributes:
        type: Payload item type discriminator.
        name: Process name.
        running: Whether process is currently running.
        role: Process role category.
        lifecycle: Process lifecycle type.
        active_public_id: Active public ID if running.
        details: Additional process details.
    """

    type: Literal["process_runtime_status"] = "process_runtime_status"
    name: str = Field(description=_PROCESS_NAME_DESC)
    running: bool = Field(description=_RUNNING_DESC)
    role: ProcessRoleType = Field(description=_ROLE_DESC)
    lifecycle: ProcessLifecycleType = Field(description=_LIFECYCLE_DESC)
    active_public_id: str | None = Field(None, description="Active public ID if running")
    details: JsonObject | None = Field(None, description="Additional process details")


class ProcessRuntimeStatusResponse(
    PayloadResponse[Literal["process_runtime_status_response"], ProcessRuntimeStatusData]
):
    """Process runtime status REST response envelope.

    Attributes:
        type: Payload item type discriminator.
    """

    type: Literal["process_runtime_status_response"] = "process_runtime_status_response"


class ProcessStartData(StrictDataSchema[Literal["process_start"]]):
    """Process start data schema.

    Attributes:
        type: Payload item type discriminator.
        status: Operation status (success, already_running, error).
        name: Process name.
        process_public_id: Public ID of the started process run (if started).
        message: Additional message.
    """

    type: Literal["process_start"] = "process_start"
    status: StartProcessStatus = Field(
        description="Operation status (success, already_running, error)"
    )
    name: str = Field(description=_PROCESS_NAME_DESC)
    process_public_id: str | None = Field(None, description="Public ID if started")
    message: str | None = Field(None, description="Additional message")


class ProcessStartResponse(PayloadResponse[Literal["process_start_response"], ProcessStartData]):
    """Process start REST response envelope.

    Attributes:
        type: Payload item type discriminator.
    """

    type: Literal["process_start_response"] = "process_start_response"


class ProcessStopData(StrictDataSchema[Literal["process_stop"]]):
    """Process stop data schema.

    Attributes:
        type: Payload item type discriminator.
        status: Operation status (success, not_running, error).
        name: Process name.
        message: Additional message.
    """

    type: Literal["process_stop"] = "process_stop"
    status: StopProcessStatus = Field(description="Operation status (success, not_running, error)")
    name: str = Field(description=_PROCESS_NAME_DESC)
    message: str | None = Field(None, description="Additional message")


class ProcessStopResponse(PayloadResponse[Literal["process_stop_response"], ProcessStopData]):
    """Process stop REST response envelope.

    Attributes:
        type: Payload item type discriminator.
    """

    type: Literal["process_stop_response"] = "process_stop_response"


ProcessDesiredStateAction = Literal["enable", "disable", "restart"]


class ProcessDesiredStateBody(StrictBody):
    """Body for the desired-state PATCH: enable / disable / restart a process.

    Attributes:
        action: The desired-state transition to apply.
        restart_nonce: A client-minted idempotency token, REQUIRED for the
            ``restart`` action and ignored otherwise. Re-sending the same
            nonce (a retried request) does not bounce the process twice —
            the reconcile loop no-ops when it equals the nonce last applied.
            Constrained to a UUID-shaped safe charset and bounded length:
            the value is persisted verbatim into the bitemporal process
            Setting JSON and compared by the reconcile loop, so an
            unbounded free-form string would let any MANAGE_PROCESSES
            caller bloat the config row.
    """

    action: ProcessDesiredStateAction = Field(
        description="Desired-state transition: enable, disable, or restart",
        examples=["enable", "disable", "restart"],
    )
    restart_nonce: str | None = Field(
        None,
        min_length=8,
        max_length=64,
        pattern=r"^[A-Za-z0-9_-]+$",
        description="Client-minted idempotency token; required for the restart action",
        examples=["01960a7e-2c1a-7c00-8000-000000000000"],
    )


class ProcessDesiredStateRequest(
    PayloadRequest[Literal["process_desired_state_request"], ProcessDesiredStateBody]
):
    """Desired-state PATCH request envelope.

    Attributes:
        type: Payload item type discriminator.
    """

    type: Literal["process_desired_state_request"] = "process_desired_state_request"


class ProcessDesiredStateData(StrictDataSchema[Literal["process_desired_state"]]):
    """Result of a desired-state PATCH.

    Attributes:
        type: Payload item type discriminator.
        status: Always ``success`` (failures surface as HTTP errors).
        name: Process name.
        action: The transition that was applied.
        coordinator: Owning coordinator slug, or None when no remote owner
            has been observed yet.
        managed_remotely: True when a remote coordinator owns the process,
            so its reconcile loop (not this API node) converges the running
            state to the persisted desired state.
        message: Human-readable outcome note.
    """

    type: Literal["process_desired_state"] = "process_desired_state"
    status: Literal["success"] = "success"
    name: str = Field(description=_PROCESS_NAME_DESC)
    action: ProcessDesiredStateAction = Field(description="Applied desired-state transition")
    coordinator: str | None = Field(None, description="Owning coordinator slug")
    managed_remotely: bool = Field(
        description="Whether a remote coordinator owns and reconciles the process"
    )
    message: str | None = Field(None, description="Human-readable outcome note")


class ProcessDesiredStateResponse(
    PayloadResponse[Literal["process_desired_state_response"], ProcessDesiredStateData]
):
    """Desired-state PATCH response envelope.

    Attributes:
        type: Payload item type discriminator.
    """

    type: Literal["process_desired_state_response"] = "process_desired_state_response"


class ProcessConfigScopeBody(StrictBody):
    """Body for the scope-config PATCH: retarget an existing strategy's scope.

    Scope references and the live order cap are updatable. The launcher ``class``,
    ``role``, ``template``, ``mode``, ``enabled`` flag and non-scope kwargs are
    preserved untouched. Values are stored VERBATIM — ``label:<...>`` references
    (e.g. ``label:paper``) are kept and resolve to UUIDs at (re)start, NOT at
    edit time — so an operator can retarget a strategy's operator / wallet /
    reviewer without hand-editing the ``process_<name>`` config JSON. The PATCH
    does NOT restart the process. The trader reads the current cap on each live signal.

    Attributes:
        operator_public_id: New operator scope — a wallet-operator public_id or
            a ``label:<operator>`` reference. Omit (``None``) to leave unchanged;
            an empty string clears it (deferred wallet-mode resolution).
        wallet_public_id: New wallet scope — a wallet public_id or a
            ``label:<wallet>`` reference. Omit to leave unchanged.
        max_order_base_qty: Maximum live order quantity in base-asset units.
        reference_identity_params: New values for the strategy's nested
            reference-identity params (declared by its
            ``reference_identity_params`` schema, e.g.
            ``{"ai_review_user_public_id": "label:<username>"}``). Merged into
            the persisted ``parameters.params`` subtree. Omit to leave unchanged.
    """

    operator_public_id: str | None = Field(
        None, max_length=256, description="Operator public_id or label:<operator>"
    )
    wallet_public_id: str | None = Field(
        None, max_length=256, description="Wallet public_id or label:<wallet>"
    )
    max_order_base_qty: OrderBaseQuantityCap | None = Field(
        None, description="Maximum live order quantity in base-asset units"
    )
    reference_identity_params: dict[str, str] | None = Field(
        None, description="Nested reference-identity param overrides merged into params.*"
    )


class ProcessConfigScopeRequest(
    PayloadRequest[Literal["process_config_scope_request"], ProcessConfigScopeBody]
):
    """Scope-config PATCH request envelope.

    Attributes:
        type: Payload item type discriminator.
    """

    type: Literal["process_config_scope_request"] = "process_config_scope_request"


class ProcessConfigScopeData(StrictDataSchema[Literal["process_config_scope"]]):
    """Result of a scope-config PATCH.

    Attributes:
        type: Payload item type discriminator.
        status: Always ``success`` (failures surface as HTTP errors).
        name: Process name.
        parameters: The full persisted ``parameters`` subtree after the merge
            (labels preserved), so the client can re-render the saved scope.
        restart_required: The process must restart to load its updated constructor
            parameters. The trader reads the persisted cap on each live signal.
    """

    type: Literal["process_config_scope"] = "process_config_scope"
    status: Literal["success"] = "success"
    name: str = Field(description=_PROCESS_NAME_DESC)
    parameters: JsonObject = Field(description="Persisted parameters subtree after the merge")
    restart_required: bool = Field(
        True, description="Whether the process must be restarted for the change to take effect"
    )


class ProcessConfigScopeResponse(
    PayloadResponse[Literal["process_config_scope_response"], ProcessConfigScopeData]
):
    """Scope-config PATCH response envelope.

    Attributes:
        type: Payload item type discriminator.
    """

    type: Literal["process_config_scope_response"] = "process_config_scope_response"
