"""Desk-scoped strategy projection tests shared by process read routes."""

import asyncio
from datetime import UTC
from datetime import datetime
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from fastapi import Request

from snapper.application.process_manager.config_resolver import build_process_config_from_dict
from snapper.application.process_manager.models import ProcessConfigModel
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.core.json_types import JsonObject
from snapper.core.types import ProcessRoleEnum
from snapper.data.repository_types import OperatorRow
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.server.app import create_app
from snapper.server.process_routes import _visible_process_configs
from snapper.server.process_routes import list_configured_processes
from snapper.server.strategy_routes import list_strategies


def _config(
    name: str,
    parameters: JsonObject,
    *,
    role: ProcessRoleEnum = ProcessRoleEnum.STRATEGY,
    class_path: str = "snapper.strategies.process_wrapper.TestStrategy",
    template: str | None = None,
) -> ProcessConfigModel:
    """Build one configured row for read-projection tests."""
    return ProcessConfigModel(
        name=name,
        enabled=True,
        mode="thread",
        class_path=class_path,
        method="start",
        parameters=parameters,
        role=role,
        template=template,
    )


def _operator(public_id: str, label: str) -> OperatorRow:
    """Build one active operator catalogue row."""
    return OperatorRow(
        public_id=public_id,
        label=label,
        description=None,
        timestamp=datetime(2026, 8, 27, tzinfo=UTC),
        session_id="test-session",
        sequence_id=1,
    )


def _repo(*operators: OperatorRow) -> MagicMock:
    """Build an async repository mock for an active operator snapshot."""
    repo = MagicMock()
    repo.list_active_operators = AsyncMock(return_value=list(operators))
    return repo


def _registry_entry(role: ProcessRoleEnum, class_path: str) -> MagicMock:
    """Build the registry metadata used by read-classification tests."""
    entry = MagicMock()
    entry.role = role
    entry.class_path = class_path
    entry.reference_identity_params = {}
    return entry


def _principal(
    *operator_public_ids: str,
    role: UserRole = UserRole.OPERATOR,
    permissions: list[str] | None = None,
) -> AuthPrincipal:
    """Build a caller with an explicit desk set and optional token scope."""
    return AuthPrincipal(
        username="reader",
        role=role,
        operator_public_ids=list(operator_public_ids),
        permissions=permissions,
        permission_scope_version=3 if permissions is not None else None,
    )


def _factory(
    configs: list[ProcessConfigModel],
    *,
    instance_configs: dict[str, ProcessConfigModel] | None = None,
) -> MagicMock:
    """Build a process factory double used by both list endpoints."""
    factory = MagicMock()
    factory.get_process_configs = AsyncMock(return_value=configs)
    factory.started_processes = {}
    factory.active_runs = {}
    factory.instance_configs = instance_configs or {}
    factory.autostart_includes = MagicMock(return_value=True)
    factory.coordinator_topic_slug = MagicMock(return_value="coord-0")
    factory.coordinator_label = MagicMock(return_value="API")
    return factory


def _request(factory: MagicMock | None = None) -> MagicMock:
    """Build a REST request with stable provenance state."""
    request = MagicMock(spec=Request)
    request.app.state.rest_tracker = SequenceTracker()
    if factory is not None:
        request.app.state.process_factory = factory
    return request


@pytest.mark.asyncio
async def test_unknown_role_strategy_shape_is_not_treated_as_shared_core() -> None:
    """Role normalization cannot make a strategy shape shared infrastructure.

    Given: A strategy-shaped row whose unknown role was normalized to core.
    When: A member of its claimed desk requests the scoped catalogue.
    Then: The row is conservatively strategy-scoped, its owner label is
        resolved, and it remains visible only to that desk.
    """
    config = build_process_config_from_dict(
        "strategy_disguised_as_core",
        {
            "class": "unregistered.Strategy",
            "role": "garbage",
            "parameters": {
                "inputs": ["market.kraken.BTC-USD.candles.1m"],
                "outputs": ["BTC-USD"],
                "operator_public_id": "label:desk-a",
            },
        },
        None,
    )
    assert config.role is ProcessRoleEnum.CORE

    repo = _repo(_operator("desk-a", "desk-a"))
    visible = await _visible_process_configs(
        [config],
        _principal("desk-a"),
        repo,
    )

    assert visible == [config]
    repo.list_active_operators.assert_awaited_once()


@pytest.mark.asyncio
async def test_trusted_strategy_class_cannot_bypass_scope_with_core_self_claim() -> None:
    """Trusted registry classification scopes both owned and foreign rows.

    Given: A trusted strategy class self-claiming core with owned and foreign owners.
    When: A desk-scoped caller requests configured rows.
    Then: The owned row remains and the foreign row is hidden.
    """
    own = _config(
        "trusted_owned",
        {"operator_public_id": "desk-a"},
        role=ProcessRoleEnum.CORE,
    )
    foreign = _config(
        "trusted_foreign",
        {"operator_public_id": "desk-b"},
        role=ProcessRoleEnum.CORE,
    )
    registry_loader = MagicMock(
        return_value={
            "trusted": _registry_entry(
                ProcessRoleEnum.STRATEGY,
                "snapper.strategies.process_wrapper.TestStrategy",
            )
        }
    )

    with patch(
        "snapper.application.process_manager.strategy_scope.get_registered_processes",
        registry_loader,
    ):
        visible = await _visible_process_configs(
            [own, foreign],
            _principal("desk-a"),
            _repo(),
        )

    assert visible == [own]
    registry_loader.assert_called_once_with()


@pytest.mark.asyncio
async def test_runtime_strategy_template_outranks_a_persisted_core_self_claim() -> None:
    """Runtime registry identity cannot be downgraded by persisted metadata.

    Given: Rows whose strategy template wins runtime import resolution while
        the persisted role and class path both claim trusted core metadata.
    When: A desk-scoped read projects an owned and a foreign instance.
    Then: Both are classified as strategies and only the owned row remains.
    """
    own = _config(
        "template_owned",
        {"operator_public_id": "desk-a"},
        role=ProcessRoleEnum.CORE,
        class_path="snapper.runtime.CoreProcess",
        template="strategy-template",
    )
    foreign = _config(
        "template_foreign",
        {"operator_public_id": "desk-b"},
        role=ProcessRoleEnum.CORE,
        class_path="snapper.runtime.CoreProcess",
        template="strategy-template",
    )
    registry_loader = MagicMock(
        return_value={
            "core-template": _registry_entry(
                ProcessRoleEnum.CORE,
                "snapper.runtime.CoreProcess",
            ),
            "strategy-template": _registry_entry(
                ProcessRoleEnum.STRATEGY,
                "snapper.runtime.StrategyProcess",
            ),
        }
    )

    with patch(
        "snapper.application.process_manager.strategy_scope.get_registered_processes",
        registry_loader,
    ):
        visible = await _visible_process_configs(
            [own, foreign],
            _principal("desk-a"),
            _repo(),
        )

    assert visible == [own]
    registry_loader.assert_called_once_with()


@pytest.mark.asyncio
async def test_runtime_strategy_primary_name_outranks_core_metadata() -> None:
    """Runtime primary names cannot leak strategies as shared core rows.

    Given: Owned and foreign primary-name strategies with core persisted role,
        core class path, and a core fallback template.
    When: A desk-scoped read projects both rows.
    Then: The primary names classify both as strategies and hide the foreign row.
    """
    own = _config(
        "primary-owned",
        {"operator_public_id": "desk-a"},
        role=ProcessRoleEnum.CORE,
        class_path="snapper.runtime.CoreProcess",
        template="core-template",
    )
    foreign = _config(
        "primary-foreign",
        {"operator_public_id": "desk-b"},
        role=ProcessRoleEnum.CORE,
        class_path="snapper.runtime.CoreProcess",
        template="core-template",
    )
    registry_loader = MagicMock(
        return_value={
            "primary-owned": _registry_entry(
                ProcessRoleEnum.STRATEGY,
                "snapper.runtime.OwnedStrategy",
            ),
            "primary-foreign": _registry_entry(
                ProcessRoleEnum.STRATEGY,
                "snapper.runtime.ForeignStrategy",
            ),
            "core-template": _registry_entry(
                ProcessRoleEnum.CORE,
                "snapper.runtime.CoreProcess",
            ),
        }
    )

    with patch(
        "snapper.application.process_manager.strategy_scope.get_registered_processes",
        registry_loader,
    ):
        visible = await _visible_process_configs(
            [own, foreign],
            _principal("desk-a"),
            _repo(),
        )

    assert visible == [own]
    registry_loader.assert_called_once_with()


@pytest.mark.asyncio
async def test_malformed_template_does_not_poison_scoped_read() -> None:
    """An unhashable template cannot crash the complete read projection.

    Given: A foreign trusted strategy with an invalid list-valued template.
    When: A different desk projects that row beside shared infrastructure.
    Then: The malformed value is ignored for registry lookup and only shared remains.
    """
    malformed = build_process_config_from_dict(
        "malformed_template",
        {
            "class": "snapper.strategies.process_wrapper.TestStrategy",
            "role": "core",
            "template": ["not", "hashable"],
            "parameters": {"operator_public_id": "desk-b"},
        },
        None,
    )
    shared = _config(
        "broker",
        {},
        role=ProcessRoleEnum.CORE,
        class_path="snapper.messaging.Broker",
    )
    registry_loader = MagicMock(
        return_value={
            "trusted": _registry_entry(
                ProcessRoleEnum.STRATEGY,
                "snapper.strategies.process_wrapper.TestStrategy",
            ),
        }
    )

    with patch(
        "snapper.application.process_manager.strategy_scope.get_registered_processes",
        registry_loader,
    ):
        visible = await _visible_process_configs(
            [malformed, shared],
            _principal("desk-a"),
            _repo(),
        )

    assert visible == [shared]
    registry_loader.assert_called_once_with()


@pytest.mark.asyncio
async def test_direct_scope_filters_malformed_and_foreign_without_catalogue_lookup() -> None:
    """Concrete IDs use exact membership while malformed owners disappear.

    Given: Shared, owned, foreign, and malformed configured rows with no labels.
    When: A desk-scoped caller requests their visible projection.
    Then: Only the shared and owned rows remain and no catalogue is loaded.
    """
    shared = _config(
        "broker",
        {"operator_public_id": "label:not-a-strategy"},
        role=ProcessRoleEnum.CORE,
        class_path="snapper.messaging.Broker",
    )
    configs = [
        shared,
        _config("own", {"operator_public_id": "desk-a"}),
        _config("foreign", {"operator_public_id": "desk-b"}),
        _config("missing", {}),
        _config("non_string", {"operator_public_id": 7}),
        _config("empty", {"operator_public_id": ""}),
        _config("whitespace", {"operator_public_id": "   "}),
        _config("blank_label", {"operator_public_id": "label:   "}),
    ]
    repo = _repo()

    visible = await _visible_process_configs(configs, _principal("desk-a"), repo)

    assert [config.name for config in visible] == ["broker", "own"]
    repo.list_active_operators.assert_not_awaited()


@pytest.mark.asyncio
async def test_zero_membership_principal_sees_no_strategy_rows() -> None:
    """Zero desk memberships hide strategies but retain shared infrastructure.

    Given: Shared infrastructure, a valid strategy owner, and no desk IDs.
    When: The configured rows are projected for that principal.
    Then: Only the shared row remains visible.
    """
    shared = _config(
        "broker",
        {},
        role=ProcessRoleEnum.CORE,
        class_path="snapper.messaging.Broker",
    )
    visible = await _visible_process_configs(
        [shared, _config("strategy", {"operator_public_id": "desk-a"})],
        _principal(),
        _repo(),
    )

    assert visible == [shared]


@pytest.mark.asyncio
async def test_second_membership_is_honored_for_direct_and_label_owners() -> None:
    """Every authenticated desk membership participates in visibility.

    Given: A principal with two desks and rows owned by the second desk both
        directly and through a unique active label.
    When: The configured rows are projected.
    Then: Both second-membership rows remain visible.
    """
    direct = _config("direct_second", {"operator_public_id": "desk-second"})
    labelled = _config("label_second", {"operator_public_id": "label:second"})

    visible = await _visible_process_configs(
        [direct, labelled],
        _principal("desk-first", "desk-second"),
        _repo(_operator("desk-second", "second")),
    )

    assert visible == [direct, labelled]


@pytest.mark.asyncio
async def test_malformed_parameter_container_isolated_from_other_rows() -> None:
    """One non-mapping strategy payload cannot fail the complete read.

    Given: Shared infrastructure and a role-strategy row whose persisted
        parameters are a JSON list rather than an object.
    When: A scoped caller projects the configured catalogue.
    Then: The malformed strategy is omitted and the shared row remains.
    """
    shared = _config(
        "broker",
        {},
        role=ProcessRoleEnum.CORE,
        class_path="snapper.messaging.Broker",
    )
    malformed = _config("malformed", {})
    malformed.parameters = cast(JsonObject, [1, 2])

    visible = await _visible_process_configs(
        [shared, malformed],
        _principal("desk-a"),
        _repo(),
    )

    assert visible == [shared]


@pytest.mark.asyncio
async def test_non_string_parameter_keys_are_invalid_not_shared() -> None:
    """A classifier exception cannot expose a damaged row as shared core.

    Given: A shared process and a damaged row with non-string parameter keys.
    When: Desk-scoped read filtering classifies both rows.
    Then: It returns the shared process and hides the invalid row.
    """
    shared = _config(
        "broker",
        {},
        role=ProcessRoleEnum.CORE,
        class_path="snapper.messaging.Broker",
    )
    damaged = _config(
        "damaged_core",
        {},
        role=ProcessRoleEnum.CORE,
        class_path="unregistered.Core",
    )
    damaged.parameters = cast(JsonObject, {1: "bad"})

    visible = await _visible_process_configs(
        [shared, damaged],
        _principal("desk-a"),
        _repo(),
    )

    assert visible == [shared]


@pytest.mark.asyncio
async def test_labels_use_one_full_catalogue_before_membership_filtering() -> None:
    """Unique labels resolve once while global ambiguity fails closed.

    Given: Owned, foreign, missing, ambiguous, and blank owner labels.
    When: A scoped projection resolves them from one full active catalogue.
    Then: Only the uniquely owned row remains after the membership check.
    """
    configs = [
        _config("own", {"operator_public_id": "label:alpha"}),
        _config("foreign", {"operator_public_id": "label:beta"}),
        _config("missing", {"operator_public_id": "label:missing"}),
        _config("ambiguous", {"operator_public_id": "label:shared"}),
        _config("blank", {"operator_public_id": "label:   "}),
    ]
    repo = _repo(
        _operator("operator-a", "alpha"),
        _operator("operator-b", "beta"),
        _operator("operator-shared-a", "shared"),
        _operator("operator-shared-b", "shared"),
    )

    visible = await _visible_process_configs(
        configs,
        _principal("operator-a", "operator-shared-a"),
        repo,
    )

    assert [config.name for config in visible] == ["own"]
    repo.list_active_operators.assert_awaited_once()
    as_of = repo.list_active_operators.await_args.args[0]
    assert as_of.tzinfo is UTC


@pytest.mark.asyncio
async def test_catalogue_failure_propagates_instead_of_fabricating_empty_visibility() -> None:
    """A scoped label read surfaces catalogue failure as a server failure.

    Given: A valid label reference and an unavailable operator catalogue.
    When: The scoped projection attempts its required lookup.
    Then: The repository failure propagates instead of fabricating an empty list.
    """
    repo = _repo()
    repo.list_active_operators.side_effect = RuntimeError("catalogue unavailable")

    with pytest.raises(RuntimeError, match="catalogue unavailable"):
        await _visible_process_configs(
            [_config("strategy", {"operator_public_id": "label:alpha"})],
            _principal("operator-a"),
            repo,
        )


@pytest.mark.asyncio
async def test_catalogue_cancellation_propagates() -> None:
    """Cancellation is never converted into a successful empty response.

    Given: A valid label reference whose catalogue task is cancelled.
    When: The scoped projection awaits that lookup.
    Then: Cancellation propagates to the request task.
    """
    repo = _repo()
    repo.list_active_operators.side_effect = asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await _visible_process_configs(
            [_config("strategy", {"operator_public_id": "label:alpha"})],
            _principal("operator-a"),
            repo,
        )


@pytest.mark.asyncio
async def test_admin_repair_scope_bypasses_projection_and_catalogue_lookup() -> None:
    """The structural global capability survives a narrow admin token.

    Given: An admin token with only a read claim and malformed strategy rows.
    When: Effective permissions select the global repair projection.
    Then: Every row is returned without classification or catalogue access.
    """
    ambiguous = build_process_config_from_dict(
        "ambiguous",
        {
            "class": "unregistered.Strategy",
            "role": "garbage",
            "parameters": {
                "inputs": ["market.kraken.BTC-USD.candles.1m"],
                "outputs": ["BTC-USD"],
                "operator_public_id": "label:missing",
            },
        },
        None,
    )
    configs = [
        _config("foreign", {"operator_public_id": "desk-b"}),
        _config("missing", {}),
        _config("unresolved", {"operator_public_id": "label:missing"}),
        ambiguous,
    ]
    malformed_parameters = _config("malformed_parameters", {})
    malformed_parameters.parameters = cast(JsonObject, [1, 2])
    configs.append(malformed_parameters)
    repo = _repo()
    principal = _principal(
        role=UserRole.ADMIN,
        permissions=[Permission.READ_PROCESSES.value],
    )

    visible = await _visible_process_configs(configs, principal, repo)

    assert visible == configs
    repo.list_active_operators.assert_not_awaited()


@pytest.mark.asyncio
async def test_non_admin_cannot_forge_global_scope_in_token_permissions() -> None:
    """A token claim cannot exceed its named role's permission ceiling.

    Given: An operator token claiming the admin-only impersonation capability.
    When: A foreign strategy row is projected.
    Then: Role-bounded effective permissions keep the row hidden.
    """
    principal = _principal(
        "desk-a",
        permissions=[
            Permission.READ_PROCESSES.value,
            Permission.IMPERSONATE_OPERATOR.value,
        ],
    )

    visible = await _visible_process_configs(
        [_config("foreign", {"operator_public_id": "desk-b"})],
        principal,
        _repo(),
    )

    assert visible == []


@pytest.mark.asyncio
async def test_configured_route_filters_before_projection_and_keeps_shared_instances() -> None:
    """Hidden strategies have no side effects while synthetic executors stay global.

    Given: Shared, owned, foreign, malformed, and synthetic configured rows.
    When: A scoped caller lists configured processes.
    Then: Hidden DB rows skip ownership projection and the shared instance remains.
    """
    core = _config(
        "broker",
        {},
        role=ProcessRoleEnum.CORE,
        class_path="snapper.messaging.Broker",
    )
    own = _config("own", {"operator_public_id": "desk-a"})
    own.template = "strategy-template"
    foreign = _config("foreign", {"operator_public_id": "desk-b"})
    malformed = _config("malformed", {})
    malformed.parameters = cast(JsonObject, [1, 2])
    malformed_template = _config(
        "malformed_template_owned",
        {"operator_public_id": "desk-a"},
    )
    malformed_template.template = cast(str | None, ["not", "hashable"])
    disguised = build_process_config_from_dict(
        "disguised",
        {
            "class": "unregistered.Strategy",
            "role": "garbage",
            "parameters": {
                "inputs": ["market.kraken.BTC-USD.candles.1m"],
                "outputs": ["BTC-USD"],
                "operator_public_id": "desk-b",
            },
        },
        None,
    )
    instance_name = "executor_kraken_w0000000000a1"
    instance = _config(
        instance_name,
        {"wallet_public_id": "00000000-0000-7000-8000-0000000000a1"},
        role=ProcessRoleEnum.CORE,
        class_path="snapper.executors.Kraken",
    )
    factory = _factory(
        [core, own, foreign, malformed, malformed_template, disguised],
        instance_configs={instance_name: instance},
    )

    with (
        patch(
            "snapper.server.process_routes._resolve_configured_ownership",
            return_value=(False, "coord-0", False),
        ) as resolve_configured,
        patch(
            "snapper.server.process_routes._resolve_ownership",
            return_value=(False, "coord-0", False),
        ),
    ):
        result = await list_configured_processes(
            request=_request(),
            factory=factory,
            cache=None,
            repo=_repo(),
            _user=_principal("desk-a"),
        )

    assert [row.name for row in result.payload] == [
        "broker",
        "own",
        "malformed_template_owned",
        instance_name,
    ]
    malformed_template_row = result.payload[2]
    assert result.payload[1].template == "strategy-template"
    assert malformed_template_row.template == "malformed_template_owned"
    assert result.count == 4
    projected_db_names = [call.args[2].name for call in resolve_configured.call_args_list]
    assert projected_db_names == ["broker", "own", "malformed_template_owned"]


@pytest.mark.asyncio
async def test_configured_route_keeps_malformed_scope_row_in_global_repair_view() -> None:
    """The global repair route serializes malformed scope containers safely.

    Given: A global admin and a strategy with list parameters and template.
    When: The configured route builds its unfiltered repair response.
    Then: The row remains visible with response-only safe fallbacks.
    """
    malformed = _config("malformed_global", {})
    malformed.parameters = cast(JsonObject, [1, 2])
    malformed.template = cast(str | None, ["not", "hashable"])
    factory = _factory([malformed])
    principal = _principal(
        role=UserRole.ADMIN,
        permissions=[Permission.READ_PROCESSES.value],
    )

    with patch(
        "snapper.server.process_routes._resolve_configured_ownership",
        return_value=(False, "coord-0", False),
    ):
        result = await list_configured_processes(
            request=_request(),
            factory=factory,
            cache=None,
            repo=_repo(),
            _user=principal,
        )

    assert result.count == 1
    assert result.payload[0].name == "malformed_global"
    assert result.payload[0].parameters == {}
    assert result.payload[0].template == "malformed_global"


@pytest.mark.asyncio
async def test_strategy_route_filters_before_runtime_ownership_lookup() -> None:
    """A hidden strategy does not consume cache, provenance, or status work.

    Given: Owned, foreign, and malformed role-strategy rows.
    When: A scoped caller lists strategies.
    Then: Runtime ownership is resolved only for the owned row.
    """
    own = _config("own", {"operator_public_id": "desk-a"})
    foreign = _config("foreign", {"operator_public_id": "desk-b"})
    malformed = _config("malformed", {})
    malformed.parameters = cast(JsonObject, [1, 2])
    factory = _factory([own, foreign, malformed])

    with patch(
        "snapper.server.strategy_routes._resolve_ownership",
        return_value=(False, "coord-0", False),
    ) as resolve_ownership:
        result = await list_strategies(
            request=_request(factory),
            repo=_repo(),
            user=_principal("desk-a"),
        )

    assert [row.name for row in result.payload] == ["own"]
    assert result.count == 1
    assert resolve_ownership.call_count == 1
    ownership_config = resolve_ownership.call_args.args[2]
    assert ownership_config.name == own.name
    assert ownership_config.parameters == own.parameters
    assert ownership_config.role is ProcessRoleEnum.STRATEGY


@pytest.mark.asyncio
async def test_strategy_route_includes_effective_strategy_after_catalogue_lookup() -> None:
    """A trusted strategy row cannot hide behind a persisted core role.

    Given: A trusted strategy class persisted with a core role and label owner.
    When: The strategy list endpoint receives that row.
    Then: Effective-role projection resolves its owner and includes the row.
    """
    config = _config(
        "trusted_but_core",
        {"operator_public_id": "label:desk-a"},
        role=ProcessRoleEnum.CORE,
    )
    factory = _factory([config])
    repo = _repo(_operator("desk-a", "desk-a"))

    with patch(
        "snapper.application.process_manager.strategy_scope.resolve_role_for_class_path",
        return_value=ProcessRoleEnum.STRATEGY,
    ):
        result = await list_strategies(
            request=_request(factory),
            repo=repo,
            user=_principal("desk-a"),
        )

    assert [row.name for row in result.payload] == [config.name]
    assert result.count == 1
    repo.list_active_operators.assert_awaited_once()


def test_repository_dependencies_do_not_become_openapi_parameters() -> None:
    """Internal repository injection leaves public HTTP contracts unchanged.

    Given: OpenAPI operations for both narrowed GET endpoints.
    When: Their declared request parameters are inspected.
    Then: Internal repository and principal dependencies are absent.
    """
    paths = create_app().openapi()["paths"]

    for route in ("/api/processes/configured", "/api/strategies"):
        parameters = paths[route]["get"].get("parameters", [])
        assert {parameter["name"] for parameter in parameters}.isdisjoint({"repo", "user", "_user"})
