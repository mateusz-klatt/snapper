"""Tests for desk-scoped process WebSocket event projection."""

import json
from datetime import UTC
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest

from snapper.application.process_manager.models import ProcessRegistryEntry
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.config.settings import AppSettings
from snapper.core.types import ProcessLifecycleEnum
from snapper.core.types import ProcessRoleEnum
from snapper.interface.websocket.bridge import ZmqWebSocketBridgeService
from snapper.interface.websocket.models import TopicMetricsModel
from snapper.interface.websocket.models import TopicSubscriptionModel
from snapper.interface.websocket.process_event_scope import DeskScopedProcessEventFrame
from snapper.interface.websocket.process_event_scope import ProcessEventVisibility
from snapper.interface.websocket.process_event_scope import load_desk_scoped_process_event_frame
from snapper.interface.websocket.process_event_scope import render_desk_scoped_process_event
from snapper.messaging.schemas.data import ProcessConfiguredEventData
from snapper.messaging.schemas.data import ProcessRunEventData
from snapper.messaging.schemas.data import ProcessSummaryEventData
from snapper.messaging.schemas.data import ProcessSummaryItem
from snapper.messaging.schemas.data import StrategyListEventData

_NOW = datetime(2026, 8, 2, 12, tzinfo=UTC)


def _principal(
    operator_public_ids: list[str],
    *,
    role: UserRole = UserRole.VIEWER,
) -> AuthPrincipal:
    """Build a principal with an explicit desk membership set."""
    return AuthPrincipal(
        username=f"{role.value}-user",
        role=role,
        operator_public_ids=operator_public_ids,
    )


def _summary_event() -> ProcessSummaryEventData:
    """Build a mixed shared and strategy process summary."""
    return ProcessSummaryEventData(
        session_id="summary-session",
        sequence_id=1,
        public_id="summary-event",
        timestamp=_NOW,
        coordinator="coord-1",
        processes=[
            ProcessSummaryItem(
                name="core_api",
                running=True,
                enabled=True,
                role="core",
                lifecycle="long_running",
            ),
            ProcessSummaryItem(
                name="strategy_a",
                running=True,
                enabled=True,
                role="strategy",
                lifecycle="long_running",
            ),
            ProcessSummaryItem(
                name="strategy_b",
                running=False,
                enabled=True,
                role="strategy",
                lifecycle="long_running",
            ),
            ProcessSummaryItem(
                name="ownerless",
                running=False,
                enabled=False,
                role="strategy",
                lifecycle="long_running",
            ),
            ProcessSummaryItem(
                name="misleading_core",
                running=True,
                enabled=True,
                role="core",
                lifecycle="long_running",
            ),
        ],
        snapshot_at=_NOW,
    )


def _summary_frame() -> DeskScopedProcessEventFrame:
    """Attach trusted role and owner evidence to the summary fixture."""
    event = _summary_event()
    return DeskScopedProcessEventFrame(
        raw_message=event.model_dump_json(),
        event=event,
        summary_visibility={
            "core_api": ProcessEventVisibility(ProcessRoleEnum.CORE, None),
            "strategy_a": ProcessEventVisibility(ProcessRoleEnum.STRATEGY, "desk-a"),
            "strategy_b": ProcessEventVisibility(ProcessRoleEnum.STRATEGY, "desk-b"),
            "ownerless": ProcessEventVisibility(ProcessRoleEnum.STRATEGY, None),
            "misleading_core": ProcessEventVisibility(
                ProcessRoleEnum.STRATEGY,
                "desk-b",
            ),
        },
        summary_evidence_complete=True,
        run_visibility=None,
    )


def _run_event(process_name: str = "strategy_a") -> ProcessRunEventData:
    """Build one process-run lifecycle event."""
    return ProcessRunEventData(
        session_id="run-session",
        sequence_id=2,
        public_id="run-event",
        timestamp=_NOW,
        process_name=process_name,
        run_id="run-1",
        status="running",
        started_at=_NOW,
    )


def _run_frame(
    visibility: ProcessEventVisibility | None,
) -> DeskScopedProcessEventFrame:
    """Attach immutable ProcessRun visibility to a run event."""
    event = _run_event()
    return DeskScopedProcessEventFrame(
        raw_message=event.model_dump_json(),
        event=event,
        summary_visibility={},
        summary_evidence_complete=True,
        run_visibility=visibility,
    )


def _sent_summary_names(raw_message: str) -> list[str]:
    """Strictly parse one projected summary and return its process names."""
    event = ProcessSummaryEventData.model_validate_json(raw_message)
    return [item.name for item in event.processes]


def _settings() -> MagicMock:
    """Build settings carrying a stable repository URL."""
    settings = MagicMock(spec=AppSettings)
    settings.db_url = "sqlite+aiosqlite:///scope.db"
    return settings


def _repository(
    *,
    setting_rows: list[SimpleNamespace] | None = None,
    run: SimpleNamespace | None = None,
    execute_error: Exception | None = None,
) -> tuple[MagicMock, MagicMock]:
    """Build a repository double for one summary or run evidence query."""
    result = MagicMock()
    result.scalars.return_value.all.return_value = setting_rows or []
    result.scalar_one_or_none.return_value = run
    session = MagicMock()
    session.execute = (
        AsyncMock(side_effect=execute_error)
        if execute_error is not None
        else AsyncMock(return_value=result)
    )
    repository = MagicMock()
    repository.session.return_value.__aenter__ = AsyncMock(return_value=session)
    repository.session.return_value.__aexit__ = AsyncMock(return_value=None)
    repository.list_active_operators = AsyncMock(return_value=[])
    return repository, session


def _single_summary_event(
    *,
    wire_role: str = "strategy",
    topic: str | None = None,
) -> ProcessSummaryEventData:
    """Build a one-row summary for provenance-loader tests."""
    return ProcessSummaryEventData(
        session_id="summary-session",
        sequence_id=10,
        public_id="single-summary",
        timestamp=_NOW,
        topic=topic,
        coordinator="coord-1",
        processes=[
            ProcessSummaryItem(
                name="strategy_a",
                running=True,
                enabled=True,
                role=wire_role,
                lifecycle="long_running",
            )
        ],
        snapshot_at=_NOW,
    )


def _duplicate_summary_event(*wire_roles: str) -> ProcessSummaryEventData:
    """Build duplicate process-name rows carrying independent role signals."""
    event = _single_summary_event()
    return event.model_copy(
        update={
            "processes": [
                ProcessSummaryItem(
                    name="strategy_a",
                    running=True,
                    enabled=True,
                    role=wire_role,
                    lifecycle="long_running",
                )
                for wire_role in wire_roles
            ]
        }
    )


def _setting(
    value: str | None = None,
    *,
    role: str = "strategy",
    operator_public_id: str = "desk-a",
) -> SimpleNamespace:
    """Build one persisted process setting projection."""
    config = {
        "role": role,
        "class": "package.Strategy",
        "parameters": {"operator_public_id": operator_public_id},
    }
    return SimpleNamespace(
        key="process_strategy_a",
        value=json.dumps(config) if value is None else value,
    )


def test_summary_projection_isolates_desks_and_preserves_global_raw_frame() -> None:
    """Each socket receives only shared rows plus strategies owned by its desks.

    Given: A mixed summary with shared, owned, foreign, and ownerless rows.
    When: The frame is projected for two desks, no desk, and a global admin.
    Then: Scoped rows are isolated and the global payload stays byte-identical.
    """
    frame = _summary_frame()

    desk_a = render_desk_scoped_process_event(frame, _principal(["desk-a"]))
    desk_b = render_desk_scoped_process_event(frame, _principal(["desk-b"]))
    no_desk = render_desk_scoped_process_event(frame, _principal([]))
    global_admin = render_desk_scoped_process_event(
        frame,
        _principal([], role=UserRole.ADMIN),
    )

    assert desk_a is not None
    assert desk_b is not None
    assert no_desk is not None
    assert _sent_summary_names(desk_a) == ["core_api", "strategy_a"]
    assert _sent_summary_names(desk_b) == [
        "core_api",
        "strategy_b",
        "misleading_core",
    ]
    assert _sent_summary_names(no_desk) == ["core_api"]
    assert global_admin == frame.raw_message
    assert render_desk_scoped_process_event(frame, None) is None


def test_admin_without_effective_global_permission_is_scoped() -> None:
    """Projection consumes effective permission rather than the ADMIN role name.

    Given: An ADMIN-shaped principal whose effective global grant is absent.
    When: A mixed process summary is projected for that principal.
    Then: Only shared rows and the principal's owned strategy are returned.
    """
    frame = _summary_frame()
    admin = _principal(["desk-a"], role=UserRole.ADMIN)

    with patch(
        "snapper.interface.websocket.process_event_scope.has_effective_permission",
        return_value=False,
    ):
        projected = render_desk_scoped_process_event(frame, admin)

    assert projected is not None
    assert _sent_summary_names(projected) == ["core_api", "strategy_a"]


def test_summary_projection_fails_closed_when_evidence_query_failed() -> None:
    """A scoped socket receives a valid empty snapshot without DB evidence.

    Given: A validated summary whose evidence query did not complete.
    When: The summary is projected for a desk-scoped principal.
    Then: A schema-valid snapshot with no process rows is returned.
    """
    original = _summary_frame()
    frame = DeskScopedProcessEventFrame(
        raw_message=original.raw_message,
        event=original.event,
        summary_visibility={},
        summary_evidence_complete=False,
        run_visibility=None,
    )

    projected = render_desk_scoped_process_event(frame, _principal(["desk-a"]))

    assert projected is not None
    assert _sent_summary_names(projected) == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("operator_reference", "label_expected"),
    [("desk-a", False), ("label:Desk A", True)],
)
async def test_summary_loader_uses_persisted_role_and_snapshot_owner(
    operator_reference: str,
    label_expected: bool,
) -> None:
    """Persisted strategy classification overrides wire role at snapshot time.

    Given: A wire core row backed by a persisted strategy with a concrete or label owner.
    When: Summary evidence is loaded at the event snapshot timestamp.
    Then: The row is classified as a strategy with the resolved concrete desk.
    """
    event = _single_summary_event(wire_role="core")
    repository, session = _repository(
        setting_rows=[_setting(operator_public_id=operator_reference)]
    )
    repository.list_active_operators.return_value = [{"public_id": "desk-a", "label": "Desk A"}]

    with patch(
        "snapper.interface.websocket.process_event_scope.get_repository",
        return_value=repository,
    ):
        frame = await load_desk_scoped_process_event_frame(
            _settings(),
            "processes.events.summary.coord-1",
            event.model_dump_json(),
        )

    assert frame is not None
    assert frame.summary_evidence_complete is True
    assert frame.summary_visibility["strategy_a"] == ProcessEventVisibility(
        ProcessRoleEnum.STRATEGY,
        "desk-a",
    )
    session.execute.assert_awaited_once()
    if label_expected:
        repository.list_active_operators.assert_awaited_once_with(_NOW)
    else:
        repository.list_active_operators.assert_not_awaited()


@pytest.mark.asyncio
async def test_summary_loader_honors_registered_strategy_from_real_class_key() -> None:
    """The real persisted class key supplies a positive registry strategy signal.

    Given: A core-labelled setting whose class is registered with strategy role.
    When: Summary evidence is classified from the persisted configuration.
    Then: The row remains desk-scoped to its concrete strategy owner.
    """
    event = _single_summary_event(wire_role="core")
    setting = _setting(role="core", operator_public_id="desk-a")
    setting.value = json.dumps(
        {
            "role": "core",
            "class": "package.RegisteredStrategy",
            "parameters": {"operator_public_id": "desk-a"},
        }
    )
    repository, _ = _repository(setting_rows=[setting])
    entry = ProcessRegistryEntry(
        class_ref=MagicMock(),
        class_path="package.RegisteredStrategy",
        method="start",
        description="registered strategy",
        priority=1,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.STRATEGY,
        tags=(),
        parameters_model=None,
        parameters_schema=None,
        enabled=True,
        mode="thread",
    )

    with (
        patch(
            "snapper.interface.websocket.process_event_scope.get_repository",
            return_value=repository,
        ),
        patch(
            "snapper.application.process_manager.strategy_scope.get_registered_processes",
            return_value={"registered_strategy": entry},
        ),
    ):
        frame = await load_desk_scoped_process_event_frame(
            _settings(),
            "processes.events.summary.coord-1",
            event.model_dump_json(),
        )

    assert frame is not None
    assert frame.summary_visibility["strategy_a"] == ProcessEventVisibility(
        ProcessRoleEnum.STRATEGY,
        "desk-a",
    )


@pytest.mark.asyncio
async def test_summary_loader_strategy_positive_wins_over_persisted_shared_role() -> None:
    """Any valid strategy signal prevents a shared-visibility downgrade.

    Given: A wire strategy row backed by a persisted core configuration.
    When: Summary evidence is prepared from the point-in-time setting.
    Then: The row remains desk-scoped to the persisted parameter owner.
    """
    event = _single_summary_event(wire_role="strategy")
    repository, _ = _repository(setting_rows=[_setting(role="core")])

    with patch(
        "snapper.interface.websocket.process_event_scope.get_repository",
        return_value=repository,
    ):
        frame = await load_desk_scoped_process_event_frame(
            _settings(),
            "processes.events.summary.coord-1",
            event.model_dump_json(),
        )

    assert frame is not None
    assert frame.summary_visibility["strategy_a"] == ProcessEventVisibility(
        ProcessRoleEnum.STRATEGY,
        "desk-a",
    )


@pytest.mark.asyncio
async def test_summary_loader_combines_duplicate_name_roles_without_downgrade() -> None:
    """A duplicate shared row cannot overwrite strategy evidence for its name.

    Given: Strategy and core wire rows share one persisted strategy process name.
    When: Summary evidence is grouped and projected for owner and foreign desks.
    Then: Both rows remain strategy-scoped and no row reaches the foreign desk.
    """
    event = _duplicate_summary_event("strategy", "core")
    repository, _ = _repository(setting_rows=[_setting()])

    with patch(
        "snapper.interface.websocket.process_event_scope.get_repository",
        return_value=repository,
    ):
        frame = await load_desk_scoped_process_event_frame(
            _settings(),
            "processes.events.summary.coord-1",
            event.model_dump_json(),
        )

    assert frame is not None
    assert frame.summary_visibility["strategy_a"] == ProcessEventVisibility(
        ProcessRoleEnum.STRATEGY,
        "desk-a",
    )
    owner_projection = render_desk_scoped_process_event(frame, _principal(["desk-a"]))
    foreign_projection = render_desk_scoped_process_event(frame, _principal(["desk-b"]))
    assert owner_projection is not None
    assert foreign_projection is not None
    assert _sent_summary_names(owner_projection) == ["strategy_a", "strategy_a"]
    assert _sent_summary_names(foreign_projection) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("wire_roles", [("core", "task"), ("strategy", "malformed")])
async def test_summary_loader_duplicate_name_ambiguity_or_malformed_fails_closed(
    wire_roles: tuple[str, str],
) -> None:
    """Duplicate ambiguous or malformed evidence cannot expose a shared row."""
    event = _duplicate_summary_event(*wire_roles)
    repository, _ = _repository()

    with patch(
        "snapper.interface.websocket.process_event_scope.get_repository",
        return_value=repository,
    ):
        frame = await load_desk_scoped_process_event_frame(
            _settings(),
            "processes.events.summary.coord-1",
            event.model_dump_json(),
        )

    assert frame is not None
    assert frame.summary_visibility["strategy_a"] == ProcessEventVisibility(None, None)
    projection = render_desk_scoped_process_event(frame, _principal(["desk-a"]))
    assert projection is not None
    assert _sent_summary_names(projection) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("wire_role", ["task", "malformed"])
async def test_summary_loader_role_conflict_or_malformed_fails_closed(
    wire_role: str,
) -> None:
    """Non-strategy ambiguity and malformed wire evidence expose no row.

    Given: A persisted CORE row and conflicting TASK or malformed wire role.
    When: Summary visibility combines both independent role signals.
    Then: The row receives no role or owner evidence and therefore fails closed.
    """
    event = _single_summary_event(wire_role=wire_role)
    repository, _ = _repository(setting_rows=[_setting(role="core")])

    with patch(
        "snapper.interface.websocket.process_event_scope.get_repository",
        return_value=repository,
    ):
        frame = await load_desk_scoped_process_event_frame(
            _settings(),
            "processes.events.summary.coord-1",
            event.model_dump_json(),
        )

    assert frame is not None
    assert frame.summary_visibility["strategy_a"] == ProcessEventVisibility(None, None)


@pytest.mark.asyncio
async def test_summary_loader_missing_strategy_row_remains_ownerless() -> None:
    """A wire-only strategy row has no owner proof and remains fail-closed.

    Given: A strategy summary row with no matching persisted setting.
    When: The complete settings query returns no row for that name.
    Then: Strategy classification remains but its owner evidence is empty.
    """
    event = _single_summary_event()
    repository, _ = _repository()

    with patch(
        "snapper.interface.websocket.process_event_scope.get_repository",
        return_value=repository,
    ):
        frame = await load_desk_scoped_process_event_frame(
            _settings(),
            "processes.events.summary.coord-1",
            event.model_dump_json(),
        )

    assert frame is not None
    assert frame.summary_evidence_complete is True
    assert frame.summary_visibility["strategy_a"] == ProcessEventVisibility(
        ProcessRoleEnum.STRATEGY,
        None,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "setting_value",
    [
        "{",
        "[]",
        '{"role":"unknown"}',
        '{"role":"unknown","parameters":{"inputs":[],"outputs":[]}}',
    ],
)
async def test_summary_loader_invalid_setting_fails_that_row_closed(
    setting_value: str,
) -> None:
    """Malformed or unclassifiable persisted settings expose no process row.

    Given: A summary row backed by malformed or unknown persisted JSON.
    When: The loader parses and classifies the point-in-time setting.
    Then: The row receives no valid role or owner evidence.
    """
    event = _single_summary_event()
    repository, _ = _repository(setting_rows=[_setting(setting_value)])

    with patch(
        "snapper.interface.websocket.process_event_scope.get_repository",
        return_value=repository,
    ):
        frame = await load_desk_scoped_process_event_frame(
            _settings(),
            "processes.events.summary.coord-1",
            event.model_dump_json(),
        )

    assert frame is not None
    assert frame.summary_visibility["strategy_a"] == ProcessEventVisibility(None, None)


@pytest.mark.asyncio
async def test_summary_loader_strategy_without_parameters_fails_row_closed() -> None:
    """A strategy classification without parameters yields no owner proof.

    Given: A defensive classifier result marking strategy with no parameters.
    When: The setting visibility is prepared for a summary row.
    Then: The strategy remains ownerless and therefore scoped fail-closed.
    """
    event = _single_summary_event()
    repository, _ = _repository(setting_rows=[_setting()])
    classification = SimpleNamespace(
        row_role=ProcessRoleEnum.STRATEGY,
        registry_role=None,
        effective_role=ProcessRoleEnum.STRATEGY,
        treat_as_strategy=True,
        parameters=None,
    )

    with (
        patch(
            "snapper.interface.websocket.process_event_scope.get_repository",
            return_value=repository,
        ),
        patch(
            "snapper.interface.websocket.process_event_scope.classify_strategy_process",
            return_value=classification,
        ),
    ):
        frame = await load_desk_scoped_process_event_frame(
            _settings(),
            "processes.events.summary.coord-1",
            event.model_dump_json(),
        )

    assert frame is not None
    assert frame.summary_visibility["strategy_a"] == ProcessEventVisibility(
        ProcessRoleEnum.STRATEGY,
        None,
    )


@pytest.mark.asyncio
async def test_summary_loader_unresolved_label_fails_only_that_row_closed() -> None:
    """An unresolved label becomes ownerless without invalidating the query.

    Given: A valid strategy setting whose label matches no active operator.
    When: The snapshot-time label resolver returns no candidate.
    Then: Evidence stays complete but the strategy owner is absent.
    """
    event = _single_summary_event()
    repository, _ = _repository(setting_rows=[_setting(operator_public_id="label:Missing")])

    with patch(
        "snapper.interface.websocket.process_event_scope.get_repository",
        return_value=repository,
    ):
        frame = await load_desk_scoped_process_event_frame(
            _settings(),
            "processes.events.summary.coord-1",
            event.model_dump_json(),
        )

    assert frame is not None
    assert frame.summary_evidence_complete is True
    assert frame.summary_visibility["strategy_a"] == ProcessEventVisibility(
        ProcessRoleEnum.STRATEGY,
        None,
    )


@pytest.mark.asyncio
async def test_summary_loader_repository_construction_failure_marks_frame_incomplete() -> None:
    """Repository construction failure yields a globally visible frame only.

    Given: A valid summary and a repository factory that raises.
    When: Server-only desk evidence is prepared for the frame.
    Then: The frame survives with incomplete evidence and no scoped visibility.
    """
    event = _single_summary_event()

    with patch(
        "snapper.interface.websocket.process_event_scope.get_repository",
        side_effect=RuntimeError("database unavailable"),
    ):
        frame = await load_desk_scoped_process_event_frame(
            _settings(),
            "processes.events.summary.coord-1",
            event.model_dump_json(),
        )

    assert frame is not None
    assert frame.summary_evidence_complete is False
    assert frame.summary_visibility == {}


@pytest.mark.asyncio
async def test_summary_loader_query_failure_marks_frame_incomplete() -> None:
    """A failed point-in-time settings query fails all scoped rows closed.

    Given: A valid summary and a settings query that raises.
    When: The loader attempts to read point-in-time process provenance.
    Then: The returned frame marks its summary evidence incomplete.
    """
    event = _single_summary_event()
    repository, _ = _repository(execute_error=RuntimeError("query failed"))

    with patch(
        "snapper.interface.websocket.process_event_scope.get_repository",
        return_value=repository,
    ):
        frame = await load_desk_scoped_process_event_frame(
            _settings(),
            "processes.events.summary.coord-1",
            event.model_dump_json(),
        )

    assert frame is not None
    assert frame.summary_evidence_complete is False


@pytest.mark.asyncio
async def test_summary_loader_label_resolution_exception_marks_frame_incomplete() -> None:
    """Unexpected label-catalogue failures cannot wedge the bridge receive loop.

    Given: A persisted label owner whose operator catalogue lookup raises.
    When: The loader resolves summary desk evidence.
    Then: It returns an incomplete frame that scoped sockets project empty.
    """
    event = _single_summary_event()
    repository, _ = _repository(setting_rows=[_setting(operator_public_id="label:Desk A")])
    repository.list_active_operators.side_effect = RuntimeError("catalogue unavailable")

    with patch(
        "snapper.interface.websocket.process_event_scope.get_repository",
        return_value=repository,
    ):
        frame = await load_desk_scoped_process_event_frame(
            _settings(),
            "processes.events.summary.coord-1",
            event.model_dump_json(),
        )

    assert frame is not None
    assert frame.summary_evidence_complete is False
    assert frame.summary_visibility == {}


@pytest.mark.parametrize(
    ("event", "field"),
    [
        (
            ProcessConfiguredEventData(
                session_id="configured-session",
                sequence_id=3,
                public_id="configured-event",
                timestamp=_NOW,
                process_names=["strategy_a", "strategy_b"],
                snapshot_at=_NOW,
            ),
            "process_names",
        ),
        (
            StrategyListEventData(
                session_id="strategy-session",
                sequence_id=4,
                public_id="strategy-event",
                timestamp=_NOW,
                strategy_classes=["package.StrategyA", "package.StrategyB"],
                snapshot_at=_NOW,
            ),
            "strategy_classes",
        ),
    ],
)
def test_identity_snapshots_become_safe_invalidation_pulses(
    event: ProcessConfiguredEventData | StrategyListEventData,
    field: str,
) -> None:
    """Scoped sockets receive schema-valid empty identity arrays.

    Given: A configured-process or strategy-list identity snapshot.
    When: It is projected for scoped and global principals.
    Then: Scoped identity arrays are empty and global JSON remains unchanged.
    """
    raw_message = event.model_dump_json()
    frame = DeskScopedProcessEventFrame(
        raw_message=raw_message,
        event=event,
        summary_visibility={},
        summary_evidence_complete=True,
        run_visibility=None,
    )

    projected = render_desk_scoped_process_event(frame, _principal(["desk-a"]))
    global_projected = render_desk_scoped_process_event(
        frame,
        _principal([], role=UserRole.ADMIN),
    )

    assert projected is not None
    assert json.loads(projected)[field] == []
    assert global_projected == raw_message
    type(event).model_validate_json(projected)


def test_run_projection_uses_immutable_owner_and_fails_closed_without_it() -> None:
    """Strategy run events reach only their owner while shared runs remain global.

    Given: Strategy, shared, and missing immutable run provenance.
    When: Run frames are projected for owner, foreign, and global principals.
    Then: Only authorized or shared frames pass and missing evidence fails closed.
    """
    strategy_frame = _run_frame(ProcessEventVisibility(ProcessRoleEnum.STRATEGY, "desk-a"))
    core_frame = _run_frame(ProcessEventVisibility(ProcessRoleEnum.CORE, None))
    missing_frame = _run_frame(None)
    desk_a = _principal(["desk-a"])
    desk_b = _principal(["desk-b"])
    global_admin = _principal([], role=UserRole.ADMIN)

    assert render_desk_scoped_process_event(strategy_frame, desk_a) == (strategy_frame.raw_message)
    assert render_desk_scoped_process_event(strategy_frame, desk_b) is None
    assert render_desk_scoped_process_event(core_frame, desk_b) == core_frame.raw_message
    assert render_desk_scoped_process_event(missing_frame, desk_a) is None
    assert render_desk_scoped_process_event(missing_frame, global_admin) == (
        missing_frame.raw_message
    )


@pytest.mark.asyncio
async def test_run_frame_loads_scope_by_run_id_and_rejects_name_mismatch() -> None:
    """Run evidence comes from ProcessRun and must match the wire process name.

    Given: An immutable run row first matching and then differing from the event name.
    When: The same run event is enriched from the database.
    Then: Matching provenance is retained and mismatched provenance is discarded.
    """
    event = _run_event()
    result = MagicMock()
    result.scalar_one_or_none.return_value = SimpleNamespace(
        process_name="strategy_a",
        role="strategy",
        operator_public_id="desk-a",
    )
    session = MagicMock()
    session.execute = AsyncMock(return_value=result)
    repository = MagicMock()
    repository.session.return_value.__aenter__ = AsyncMock(return_value=session)
    repository.session.return_value.__aexit__ = AsyncMock(return_value=None)
    settings = MagicMock(spec=AppSettings)
    settings.db_url = "sqlite+aiosqlite:///scope.db"

    with patch(
        "snapper.interface.websocket.process_event_scope.get_repository",
        return_value=repository,
    ):
        frame = await load_desk_scoped_process_event_frame(
            settings,
            "processes.events.runs.strategy_a",
            event.model_dump_json(),
        )

    assert frame is not None
    assert frame.run_visibility == ProcessEventVisibility(
        ProcessRoleEnum.STRATEGY,
        "desk-a",
    )
    session.execute.assert_awaited_once()

    result.scalar_one_or_none.return_value = SimpleNamespace(
        process_name="strategy_b",
        role="strategy",
        operator_public_id="desk-b",
    )
    with patch(
        "snapper.interface.websocket.process_event_scope.get_repository",
        return_value=repository,
    ):
        mismatched = await load_desk_scoped_process_event_frame(
            settings,
            "processes.events.runs.strategy_a",
            event.model_dump_json(),
        )

    assert mismatched is not None
    assert mismatched.run_visibility is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("run", "expected"),
    [
        (
            SimpleNamespace(
                process_name="strategy_a",
                role="core",
                operator_public_id=None,
            ),
            ProcessEventVisibility(ProcessRoleEnum.CORE, None),
        ),
        (
            SimpleNamespace(
                process_name="strategy_a",
                role="strategy",
                operator_public_id=None,
            ),
            ProcessEventVisibility(ProcessRoleEnum.STRATEGY, None),
        ),
        (
            SimpleNamespace(
                process_name="strategy_a",
                role="unknown",
                operator_public_id="desk-a",
            ),
            ProcessEventVisibility(None, "desk-a"),
        ),
        (None, None),
    ],
)
async def test_run_loader_projects_only_immutable_row_provenance(
    run: SimpleNamespace | None,
    expected: ProcessEventVisibility | None,
) -> None:
    """Run lookup preserves only immutable row provenance.

    Given: A core, ownerless strategy, invalid-role, or missing ProcessRun row.
    When: The run event is enriched without consulting current configuration.
    Then: The exact immutable visibility or a fail-closed missing value is returned.
    """
    repository, _ = _repository(run=run)
    strategy_resolver = AsyncMock(side_effect=AssertionError("current config consulted"))

    with (
        patch(
            "snapper.interface.websocket.process_event_scope.get_repository",
            return_value=repository,
        ),
        patch(
            "snapper.interface.websocket.process_event_scope.resolve_strategy_operator_public_id",
            new=strategy_resolver,
        ),
    ):
        frame = await load_desk_scoped_process_event_frame(
            _settings(),
            "processes.events.runs.strategy_a",
            _run_event().model_dump_json(),
        )

    assert frame is not None
    assert frame.run_visibility == expected
    strategy_resolver.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure_site", ["repository", "query"])
async def test_run_loader_failures_drop_scoped_provenance(failure_site: str) -> None:
    """Repository and query failures both produce missing run provenance.

    Given: A repository construction or ProcessRun query failure.
    When: The loader enriches a valid run event.
    Then: The event survives for global use with no scoped run evidence.
    """
    repository, _ = _repository(execute_error=RuntimeError("query failed"))
    get_repository = MagicMock(
        side_effect=RuntimeError("repository failed") if failure_site == "repository" else None,
        return_value=repository,
    )

    with patch(
        "snapper.interface.websocket.process_event_scope.get_repository",
        new=get_repository,
    ):
        frame = await load_desk_scoped_process_event_frame(
            _settings(),
            "processes.events.runs.strategy_a",
            _run_event().model_dump_json(),
        )

    assert frame is not None
    assert frame.run_visibility is None


@pytest.mark.asyncio
async def test_protected_topic_and_payload_mismatch_is_rejected_before_lookup() -> None:
    """A forged topic suffix cannot select a different process identity.

    Given: A run payload naming strategy A on strategy B's topic.
    When: The protected frame is validated.
    Then: It is rejected before any repository lookup occurs.
    """
    settings = MagicMock(spec=AppSettings)

    with patch("snapper.interface.websocket.process_event_scope.get_repository") as get_repo:
        frame = await load_desk_scoped_process_event_frame(
            settings,
            "processes.events.runs.strategy_b",
            _run_event("strategy_a").model_dump_json(),
        )

    assert frame is None
    get_repo.assert_not_called()


def _protected_events() -> list[tuple[str, object]]:
    """Build one valid event for every protected topic family."""
    return [
        (
            "processes.events.summary.coord-1",
            ProcessSummaryEventData(
                session_id="summary-session",
                sequence_id=20,
                public_id="summary-topic-event",
                timestamp=_NOW,
                topic="processes.events.summary.coord-1",
                coordinator="coord-1",
                processes=[],
                snapshot_at=_NOW,
            ),
        ),
        (
            "processes.events.configured.coord-1",
            ProcessConfiguredEventData(
                session_id="configured-session",
                sequence_id=21,
                public_id="configured-topic-event",
                timestamp=_NOW,
                topic="processes.events.configured.coord-1",
                process_names=["strategy_a"],
                snapshot_at=_NOW,
            ),
        ),
        (
            "processes.events.runs.strategy_a",
            ProcessRunEventData(
                session_id="run-session",
                sequence_id=22,
                public_id="run-topic-event",
                timestamp=_NOW,
                topic="processes.events.runs.strategy_a",
                process_name="strategy_a",
                run_id="run-1",
                status="running",
                started_at=_NOW,
            ),
        ),
        (
            "strategies.events.list.coord-1",
            StrategyListEventData(
                session_id="strategy-session",
                sequence_id=23,
                public_id="strategy-topic-event",
                timestamp=_NOW,
                topic="strategies.events.list.coord-1",
                strategy_classes=["package.StrategyA"],
                snapshot_at=_NOW,
            ),
        ),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(("received_topic", "event"), _protected_events())
async def test_all_protected_families_accept_exact_payload_topic(
    received_topic: str,
    event: object,
) -> None:
    """Every protected schema accepts exact non-null topic provenance.

    Given: A strict event whose public topic equals the received topic.
    When: The event is parsed and enriched for its protected family.
    Then: A valid desk-scoped frame is returned.
    """
    repository, _ = _repository(
        run=SimpleNamespace(
            process_name="strategy_a",
            role="strategy",
            operator_public_id="desk-a",
        )
    )

    with patch(
        "snapper.interface.websocket.process_event_scope.get_repository",
        return_value=repository,
    ):
        frame = await load_desk_scoped_process_event_frame(
            _settings(),
            received_topic,
            event.model_dump_json(),
        )

    assert frame is not None


@pytest.mark.asyncio
@pytest.mark.parametrize(("received_topic", "event"), _protected_events())
async def test_all_protected_families_reject_payload_topic_mismatch(
    received_topic: str,
    event: object,
) -> None:
    """A non-null public payload topic must equal the received ZMQ topic.

    Given: A strict protected event carrying a different public topic.
    When: The event is validated against the received topic.
    Then: It is rejected before any desk-evidence lookup.
    """
    mismatched = event.model_copy(update={"topic": "processes.events.summary.other"})

    with patch("snapper.interface.websocket.process_event_scope.get_repository") as get_repo:
        frame = await load_desk_scoped_process_event_frame(
            _settings(),
            received_topic,
            mismatched.model_dump_json(),
        )

    assert frame is None
    get_repo.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(("received_topic", "event"), _protected_events())
@pytest.mark.parametrize("mutation", ["extra", "discriminator"])
async def test_all_protected_families_reject_strict_schema_violations(
    received_topic: str,
    event: object,
    mutation: str,
) -> None:
    """Strict schema violations are rejected before evidence lookup.

    Given: A protected event with an extra field or wrong discriminator.
    When: The bridge-side strict parser validates the JSON.
    Then: No frame is produced and the repository remains untouched.
    """
    payload = json.loads(event.model_dump_json())
    if mutation == "extra":
        payload["operator_public_id"] = "desk-a"
    else:
        payload["type"] = "wrong_event"

    with patch("snapper.interface.websocket.process_event_scope.get_repository") as get_repo:
        frame = await load_desk_scoped_process_event_frame(
            _settings(),
            received_topic,
            json.dumps(payload),
        )

    assert frame is None
    get_repo.assert_not_called()


@pytest.mark.asyncio
async def test_summary_coordinator_and_unrelated_topics_fail_before_lookup() -> None:
    """Coordinator mismatch and unrelated topics fail before lookup.

    Given: A mismatched summary coordinator and an unrelated market topic.
    When: Each payload is offered to the protected event loader.
    Then: Both return no frame without creating a repository.
    """
    event = _single_summary_event()
    wrong_coordinator = event.model_copy(update={"coordinator": "coord-2"})

    with patch("snapper.interface.websocket.process_event_scope.get_repository") as get_repo:
        mismatched = await load_desk_scoped_process_event_frame(
            _settings(),
            "processes.events.summary.coord-1",
            wrong_coordinator.model_dump_json(),
        )
        unrelated = await load_desk_scoped_process_event_frame(
            _settings(),
            "market.BTC-USD.1m",
            "{}",
        )

    assert mismatched is None
    assert unrelated is None
    get_repo.assert_not_called()


@pytest.mark.asyncio
async def test_bridge_projects_one_source_frame_per_destination_with_one_lookup() -> None:
    """One validated frame is projected independently for every destination socket.

    Given: Desk A, desk B, and global sockets subscribed to one summary root.
    When: One source frame is forwarded through the bridge.
    Then: Each socket receives its projection and evidence is loaded only once.
    """
    topic = "processes.events.summary."
    received_topic = "processes.events.summary.coord-1"
    frame = _summary_frame()
    ws_a = AsyncMock()
    ws_b = AsyncMock()
    ws_global = AsyncMock()
    settings = MagicMock()
    settings.zmq_broker_xpub = "tcp://localhost:5556"
    settings.db_url = "sqlite+aiosqlite:///scope.db"
    with patch("snapper.interface.websocket.bridge.get_settings", return_value=settings):
        bridge = ZmqWebSocketBridgeService(connection_manager=MagicMock())
    bridge.topic_subscriptions[topic] = {
        ws_a: TopicSubscriptionModel(websocket=ws_a, throttle_ms=0, client_id="desk-a"),
        ws_b: TopicSubscriptionModel(websocket=ws_b, throttle_ms=0, client_id="desk-b"),
        ws_global: TopicSubscriptionModel(
            websocket=ws_global,
            throttle_ms=0,
            client_id="global",
        ),
    }
    bridge.topic_metrics[topic] = TopicMetricsModel()
    manager = MagicMock()
    manager.get_authenticated_user.side_effect = lambda websocket: {
        ws_a: _principal(["desk-a"]),
        ws_b: _principal(["desk-b"]),
        ws_global: _principal([], role=UserRole.ADMIN),
    }[websocket]

    with (
        patch(
            "snapper.interface.websocket.bridge.load_desk_scoped_process_event_frame",
            new=AsyncMock(return_value=frame),
        ) as load_frame,
        patch("snapper.interface.websocket.bridge.WebSocketAuthManager") as manager_class,
    ):
        manager_class.get_instance.return_value = manager
        await bridge._forward_to_clients(topic, received_topic, frame.raw_message)

    load_frame.assert_awaited_once_with(settings, received_topic, frame.raw_message)
    sent_a = ws_a.send_text.await_args.args[0]
    sent_b = ws_b.send_text.await_args.args[0]
    assert _sent_summary_names(sent_a) == ["core_api", "strategy_a"]
    assert _sent_summary_names(sent_b) == [
        "core_api",
        "strategy_b",
        "misleading_core",
    ]
    ws_global.send_text.assert_awaited_once_with(frame.raw_message)


@pytest.mark.asyncio
async def test_bridge_resolves_current_principal_for_each_dispatch() -> None:
    """A re-authenticated socket is projected from its current principal.

    Given: One socket whose authenticated desk changes between dispatches.
    When: The same summary frame is forwarded twice.
    Then: Each delivery reflects the principal current at that dispatch.
    """
    topic = "processes.events.summary."
    received_topic = "processes.events.summary.coord-1"
    frame = _summary_frame()
    websocket = AsyncMock()
    settings = MagicMock(zmq_broker_xpub="tcp://localhost:5556", db_url="scope.db")
    with patch("snapper.interface.websocket.bridge.get_settings", return_value=settings):
        bridge = ZmqWebSocketBridgeService(connection_manager=MagicMock())
    bridge.topic_subscriptions[topic] = {
        websocket: TopicSubscriptionModel(
            websocket=websocket,
            throttle_ms=0,
            client_id="reauthenticated",
        )
    }
    manager = MagicMock()
    manager.get_authenticated_user.side_effect = [
        _principal(["desk-a"]),
        _principal(["desk-b"]),
    ]

    with (
        patch(
            "snapper.interface.websocket.bridge.load_desk_scoped_process_event_frame",
            new=AsyncMock(return_value=frame),
        ),
        patch("snapper.interface.websocket.bridge.WebSocketAuthManager") as manager_class,
    ):
        manager_class.get_instance.return_value = manager
        await bridge._forward_to_clients(topic, received_topic, frame.raw_message)
        await bridge._forward_to_clients(topic, received_topic, frame.raw_message)

    first = websocket.send_text.await_args_list[0].args[0]
    second = websocket.send_text.await_args_list[1].args[0]
    assert _sent_summary_names(first) == ["core_api", "strategy_a"]
    assert _sent_summary_names(second) == [
        "core_api",
        "strategy_b",
        "misleading_core",
    ]


@pytest.mark.asyncio
async def test_bridge_drops_malformed_protected_frame_and_counts_it_once() -> None:
    """Malformed protected frames reach no socket and increment invalid metrics.

    Given: A subscribed socket and a protected frame rejected by strict parsing.
    When: The bridge attempts to forward the frame.
    Then: Nothing is sent and the invalid counter increases exactly once.
    """
    topic = "processes.events.summary."
    websocket = AsyncMock()
    settings = MagicMock(zmq_broker_xpub="tcp://localhost:5556", db_url="scope.db")
    with patch("snapper.interface.websocket.bridge.get_settings", return_value=settings):
        bridge = ZmqWebSocketBridgeService(connection_manager=MagicMock())
    bridge.topic_subscriptions[topic] = {
        websocket: TopicSubscriptionModel(
            websocket=websocket,
            throttle_ms=0,
            client_id="viewer",
        )
    }
    bridge.topic_metrics[topic] = TopicMetricsModel()

    with patch(
        "snapper.interface.websocket.bridge.load_desk_scoped_process_event_frame",
        new=AsyncMock(return_value=None),
    ):
        await bridge._forward_to_clients(
            topic,
            "processes.events.summary.coord-1",
            "{}",
        )

    websocket.send_text.assert_not_awaited()
    assert bridge.topic_metrics[topic].invalid_messages == 1


@pytest.mark.asyncio
async def test_bridge_keeps_unrelated_payload_byte_identical() -> None:
    """Desk projection does not rewrite unrelated topic families.

    Given: An unrelated market payload with deliberate JSON whitespace.
    When: The bridge forwards it to a subscribed socket.
    Then: The exact original bytes are sent and the desk loader is not called.
    """
    topic = "market."
    received_topic = "market.BTC-USD.1m"
    raw_message = '{ "type": "tick", "opaque": [1, 2] }'
    websocket = AsyncMock()
    settings = MagicMock(zmq_broker_xpub="tcp://localhost:5556", db_url="scope.db")
    with patch("snapper.interface.websocket.bridge.get_settings", return_value=settings):
        bridge = ZmqWebSocketBridgeService(connection_manager=MagicMock())
    bridge.topic_subscriptions[topic] = {
        websocket: TopicSubscriptionModel(
            websocket=websocket,
            throttle_ms=0,
            client_id="market-viewer",
        )
    }

    with patch(
        "snapper.interface.websocket.bridge.load_desk_scoped_process_event_frame",
        new=AsyncMock(),
    ) as load_frame:
        await bridge._forward_to_clients(topic, received_topic, raw_message)

    load_frame.assert_not_awaited()
    websocket.send_text.assert_awaited_once_with(raw_message)
