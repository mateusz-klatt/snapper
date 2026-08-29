"""Tests for immutable operator catalogues used by desk-scoped reads."""

from datetime import UTC
from datetime import datetime
from typing import cast
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest

from snapper.application.process_manager.launcher import _with_effective_process_role_for_read
from snapper.application.process_manager.models import ProcessConfigModel
from snapper.application.process_manager.strategy_scope import StrategyLabelAmbiguousError
from snapper.application.process_manager.strategy_scope import StrategyLabelInvalidError
from snapper.application.process_manager.strategy_scope import StrategyLabelUnresolvedError
from snapper.application.process_manager.strategy_scope import StrategyProcessRegistryCatalog
from snapper.application.process_manager.strategy_scope import StrategyProcessRegistryContext
from snapper.application.process_manager.strategy_scope import StrategyScopeError
from snapper.application.process_manager.strategy_scope import build_strategy_operator_catalog
from snapper.application.process_manager.strategy_scope import (
    build_strategy_process_registry_catalog,
)
from snapper.application.process_manager.strategy_scope import classify_strategy_process
from snapper.application.process_manager.strategy_scope import has_strategy_operator_label_reference
from snapper.application.process_manager.strategy_scope import (
    resolve_strategy_operator_public_id_from_catalog,
)
from snapper.core.json_types import JsonObject
from snapper.core.types import ProcessRoleEnum
from snapper.data.repository_types import OperatorRow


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


def _registry_entry(
    role: ProcessRoleEnum,
    class_path: str,
    reference_identity_params: dict[str, str] | None = None,
    class_ref: type[object] | None = None,
) -> MagicMock:
    """Build registry metadata for immutable classification-catalogue tests."""
    entry = MagicMock()
    entry.role = role
    entry.class_path = class_path
    entry.class_ref = class_ref if class_ref is not None else type("RegisteredProcess", (), {})
    entry.reference_identity_params = reference_identity_params or {}
    return entry


def _registry_context(
    catalog: StrategyProcessRegistryCatalog,
    registry_name: object = None,
    registry_fallback_name: object = None,
) -> StrategyProcessRegistryContext:
    """Build one classifier registry context for a test snapshot."""
    return StrategyProcessRegistryContext(
        registry_name=registry_name,
        registry_fallback_name=registry_fallback_name,
        registry_catalog=catalog,
    )


def test_registry_catalog_preserves_duplicate_class_roles_and_copies_metadata() -> None:
    """A registry snapshot retains every strategy signal and immutable metadata.

    Given: Core and strategy entries sharing a class path plus nested metadata.
    When: The classification catalogue is built.
    Then: Both roles remain visible and consumers cannot mutate either mapping.
    """
    registry = {
        "core": _registry_entry(ProcessRoleEnum.CORE, "shared.Process"),
        "strategy": _registry_entry(
            ProcessRoleEnum.STRATEGY,
            "shared.Process",
            {"reviewer_public_id": "user"},
        ),
    }

    with patch(
        "snapper.application.process_manager.strategy_scope.get_registered_processes",
        return_value=registry,
    ):
        catalog = build_strategy_process_registry_catalog()

    assert catalog.roles_by_name == {
        "core": ProcessRoleEnum.CORE,
        "strategy": ProcessRoleEnum.STRATEGY,
    }
    assert catalog.roles_by_class_path == {
        "shared.Process": frozenset({ProcessRoleEnum.CORE, ProcessRoleEnum.STRATEGY})
    }
    assert catalog.class_paths_by_name == {
        "core": "shared.Process",
        "strategy": "shared.Process",
    }
    assert set(catalog.class_refs_by_name) == {"core", "strategy"}
    assert catalog.reference_identity_params_by_name["strategy"] == {"reviewer_public_id": "user"}
    assert getattr(catalog.roles_by_name, "__setitem__", None) is None
    assert getattr(catalog.class_paths_by_name, "__setitem__", None) is None
    assert getattr(catalog.class_refs_by_name, "__setitem__", None) is None
    assert (
        getattr(
            catalog.reference_identity_params_by_name["strategy"],
            "__setitem__",
            None,
        )
        is None
    )


def test_conflicting_fallback_strategy_is_read_scoped_but_runtime_rejected() -> None:
    """Mode-dependent registry roles fail launch and remain read-scoped.

    Given: A core primary name and class plus a strategy fallback template.
    When: Runtime and conservative read classifications use one snapshot.
    Then: Runtime rejects the conflict while reads treat the row as strategy.
    """
    registry = {
        "core": _registry_entry(ProcessRoleEnum.CORE, "core.Process"),
        "strategy-template": _registry_entry(
            ProcessRoleEnum.STRATEGY,
            "strategy.Process",
            {"reviewer_public_id": "user"},
        ),
    }
    with patch(
        "snapper.application.process_manager.strategy_scope.get_registered_processes",
        return_value=registry,
    ):
        catalog = build_strategy_process_registry_catalog()

    with pytest.raises(StrategyScopeError, match="conflicting persisted process registry roles"):
        classify_strategy_process(
            raw_role=ProcessRoleEnum.CORE,
            class_path="core.Process",
            raw_parameters={"operator_public_id": "desk-a"},
            registry_context=_registry_context(catalog, "core", "strategy-template"),
        )

    classification = classify_strategy_process(
        raw_role=ProcessRoleEnum.CORE,
        class_path="core.Process",
        raw_parameters={"operator_public_id": "desk-a"},
        registry_context=_registry_context(catalog, "core", "strategy-template"),
        conservative_read_projection=True,
    )

    assert classification.treat_as_strategy is True
    assert classification.registry_role is ProcessRoleEnum.STRATEGY
    assert classification.reference_identity_params == {}


def test_launcher_read_projection_copies_conflicting_strategy_role() -> None:
    """Launcher summaries project a conflict with strategy signal as STRATEGY.

    Given: A core row whose fallback registry identity is a strategy.
    When: Launcher read projection classifies it conservatively.
    Then: The copied row carries the effective strategy role.
    """
    config = ProcessConfigModel(
        name="core",
        enabled=True,
        mode="thread",
        class_path="core.Process",
        method="start",
        parameters={"operator_public_id": "desk-a"},
        role=ProcessRoleEnum.CORE,
        template="strategy-template",
    )
    catalog = build_strategy_process_registry_catalog(
        {
            "core": _registry_entry(ProcessRoleEnum.CORE, "core.Process"),
            "strategy-template": _registry_entry(
                ProcessRoleEnum.STRATEGY,
                "strategy.Process",
            ),
        }
    )

    projected = _with_effective_process_role_for_read(config, catalog)

    assert projected is not config
    assert projected.role is ProcessRoleEnum.STRATEGY


def test_launcher_read_projection_isolates_unclassifiable_parameter_keys() -> None:
    """If strict and conservative classifiers fail, launcher reads keep the row.

    Given: A disabled row with non-string parameter keys.
    When: Launcher read projection cannot classify either mode safely.
    Then: It retains the original row for invalid-state visibility.
    """
    config = ProcessConfigModel(
        name="damaged_core",
        enabled=False,
        mode="thread",
        class_path="unregistered.Core",
        method="start",
        parameters=cast(JsonObject, {1: "bad"}),
        role=ProcessRoleEnum.CORE,
    )
    catalog = build_strategy_process_registry_catalog({})

    projected = _with_effective_process_role_for_read(config, catalog)

    assert projected is config


def test_conflicting_primary_strategy_is_read_scoped_but_runtime_rejected() -> None:
    """Primary strategy plus core fallbacks cannot choose a weak capability.

    Given: A strategy primary name plus core fallback, class, and persisted role.
    When: Runtime and conservative read classifications use one snapshot.
    Then: Runtime rejects the conflict while reads retain strategy metadata.
    """
    registry = {
        "strategy-primary": _registry_entry(
            ProcessRoleEnum.STRATEGY,
            "strategy.Process",
            {"reviewer_public_id": "user"},
        ),
        "core-template": _registry_entry(ProcessRoleEnum.CORE, "core.Process"),
    }
    with patch(
        "snapper.application.process_manager.strategy_scope.get_registered_processes",
        return_value=registry,
    ):
        catalog = build_strategy_process_registry_catalog()

    with pytest.raises(StrategyScopeError, match="conflicting persisted process registry roles"):
        classify_strategy_process(
            raw_role=ProcessRoleEnum.CORE,
            class_path="core.Process",
            raw_parameters={"operator_public_id": "desk-a"},
            registry_context=_registry_context(catalog, "strategy-primary", "core-template"),
        )

    classification = classify_strategy_process(
        raw_role=ProcessRoleEnum.CORE,
        class_path="core.Process",
        raw_parameters={"operator_public_id": "desk-a"},
        registry_context=_registry_context(catalog, "strategy-primary", "core-template"),
        conservative_read_projection=True,
    )

    assert classification.treat_as_strategy is True
    assert classification.registry_role is ProcessRoleEnum.STRATEGY
    assert classification.reference_identity_params == {"reviewer_public_id": "user"}


def test_malformed_registry_names_fail_runtime_but_remain_read_scoped() -> None:
    """Unhashable persisted names fail launch without leaking from reads.

    Given: A strategy row with malformed primary and fallback registry names.
    When: Runtime and conservative read classifications use its trusted class.
    Then: Runtime rejects the identities while reads retain strategy scope.
    """
    registry = {
        "strategy": _registry_entry(ProcessRoleEnum.STRATEGY, "strategy.Process"),
    }
    with patch(
        "snapper.application.process_manager.strategy_scope.get_registered_processes",
        return_value=registry,
    ):
        catalog = build_strategy_process_registry_catalog()

    with pytest.raises(
        StrategyScopeError,
        match="invalid persisted process registry identity",
    ):
        classify_strategy_process(
            raw_role=ProcessRoleEnum.CORE,
            class_path="strategy.Process",
            raw_parameters={"operator_public_id": "desk-a"},
            registry_context=_registry_context(
                catalog,
                ["malformed"],
                {"malformed": True},
            ),
        )

    classification = classify_strategy_process(
        raw_role=ProcessRoleEnum.CORE,
        class_path="strategy.Process",
        raw_parameters={"operator_public_id": "desk-a"},
        registry_context=_registry_context(
            catalog,
            ["malformed"],
            {"malformed": True},
        ),
        conservative_read_projection=True,
    )

    assert classification.treat_as_strategy is True
    assert classification.registry_role is ProcessRoleEnum.STRATEGY


def test_distinct_same_role_registry_classes_fail_runtime_identity_check() -> None:
    """Equal roles cannot hide mode-dependent runtime class selection.

    Given: Primary and fallback strategy entries backed by different classes.
    When: The same persisted row is classified for runtime and desk reads.
    Then: Runtime rejects it while conservative reads keep strategy scope.
    """
    primary_runtime = type("PrimaryStrategy", (), {})
    fallback_runtime = type("FallbackStrategy", (), {})
    registry = {
        "primary": _registry_entry(
            ProcessRoleEnum.STRATEGY,
            "strategy.Primary",
            class_ref=primary_runtime,
        ),
        "fallback": _registry_entry(
            ProcessRoleEnum.STRATEGY,
            "strategy.Fallback",
            class_ref=fallback_runtime,
        ),
    }
    with patch(
        "snapper.application.process_manager.strategy_scope.get_registered_processes",
        return_value=registry,
    ):
        catalog = build_strategy_process_registry_catalog()

    with pytest.raises(
        StrategyScopeError,
        match="conflicting persisted process registry identities",
    ):
        classify_strategy_process(
            raw_role=ProcessRoleEnum.STRATEGY,
            class_path="strategy.Fallback",
            raw_parameters={"operator_public_id": "desk-a"},
            registry_context=_registry_context(catalog, "primary", "fallback"),
        )

    classification = classify_strategy_process(
        raw_role=ProcessRoleEnum.STRATEGY,
        class_path="strategy.Fallback",
        raw_parameters={"operator_public_id": "desk-a"},
        registry_context=_registry_context(catalog, "primary", "fallback"),
        conservative_read_projection=True,
    )

    assert classification.treat_as_strategy is True


def test_registered_primary_rejects_different_dynamic_class_identity() -> None:
    """A registered primary cannot authorize a different subprocess class.

    Given: A registered strategy name with no usable template and another
        persisted dynamic class path.
    When: Runtime and conservative read classification run.
    Then: Runtime rejects the divergent identity and reads remain scoped.
    """
    registry = {
        "primary": _registry_entry(ProcessRoleEnum.STRATEGY, "strategy.Registered"),
    }
    with patch(
        "snapper.application.process_manager.strategy_scope.get_registered_processes",
        return_value=registry,
    ):
        catalog = build_strategy_process_registry_catalog()

    with pytest.raises(
        StrategyScopeError,
        match="conflicting persisted process registry identities",
    ):
        classify_strategy_process(
            raw_role=ProcessRoleEnum.STRATEGY,
            class_path="dynamic.OtherProcess",
            raw_parameters={"operator_public_id": "desk-a"},
            registry_context=_registry_context(catalog, "primary"),
        )

    classification = classify_strategy_process(
        raw_role=ProcessRoleEnum.STRATEGY,
        class_path="dynamic.OtherProcess",
        raw_parameters={"operator_public_id": "desk-a"},
        registry_context=_registry_context(catalog, "primary"),
        conservative_read_projection=True,
    )

    assert classification.treat_as_strategy is True


def test_identity_conflict_without_registry_strategy_stays_read_scoped() -> None:
    """A trusted core name cannot suppress a conflicting strategy shape.

    Given: A core primary name, a different dynamic class, and foreign
        strategy-shaped parameters.
    When: Strict and conservative classifications run.
    Then: Runtime rejects the identity while reads treat it as strategy.
    """
    registry = {
        "core-name": _registry_entry(ProcessRoleEnum.CORE, "trusted.Core"),
    }
    with patch(
        "snapper.application.process_manager.strategy_scope.get_registered_processes",
        return_value=registry,
    ):
        catalog = build_strategy_process_registry_catalog()
    parameters = {
        "inputs": ["candles.BTC-USD"],
        "outputs": ["signals.BTC-USD"],
        "operator_public_id": "desk-b",
    }

    with pytest.raises(
        StrategyScopeError,
        match="conflicting persisted process registry identities",
    ):
        classify_strategy_process(
            raw_role=ProcessRoleEnum.CORE,
            class_path="unregistered.Strategy",
            raw_parameters=parameters,
            registry_context=_registry_context(catalog, "core-name"),
        )

    classification = classify_strategy_process(
        raw_role=ProcessRoleEnum.CORE,
        class_path="unregistered.Strategy",
        raw_parameters=parameters,
        registry_context=_registry_context(catalog, "core-name"),
        conservative_read_projection=True,
    )

    assert classification.treat_as_strategy is True
    assert classification.registry_role is ProcessRoleEnum.CORE


def test_exact_trusted_core_with_strategy_shaped_parameters_stays_shared() -> None:
    """Incidental inputs and outputs do not desk-scope an exact trusted core.

    Given: An exact trusted core identity with strategy-shaped parameters.
    When: Strict and conservative classifiers use the same registry snapshot.
    Then: Both keep the process shared and classified as core.
    """
    registry = {
        "core-name": _registry_entry(ProcessRoleEnum.CORE, "trusted.Core"),
    }
    with patch(
        "snapper.application.process_manager.strategy_scope.get_registered_processes",
        return_value=registry,
    ):
        catalog = build_strategy_process_registry_catalog()
    parameters = {
        "inputs": ["candles.BTC-USD"],
        "outputs": ["metrics.BTC-USD"],
    }

    strict = classify_strategy_process(
        raw_role=ProcessRoleEnum.CORE,
        class_path="trusted.Core",
        raw_parameters=parameters,
        registry_context=_registry_context(catalog, "core-name"),
    )
    conservative = classify_strategy_process(
        raw_role=ProcessRoleEnum.CORE,
        class_path="trusted.Core",
        raw_parameters=parameters,
        registry_context=_registry_context(catalog, "core-name"),
        conservative_read_projection=True,
    )

    assert strict.treat_as_strategy is False
    assert conservative.treat_as_strategy is False
    assert conservative.registry_role is ProcessRoleEnum.CORE


def test_core_only_identity_conflict_remains_core_in_conservative_projection() -> None:
    """An identity conflict alone is not evidence that infrastructure is strategy.

    Given: A core-only registry identity with a mismatched persisted class.
    When: Strict and conservative classifications run.
    Then: Runtime rejects the mismatch while reads retain core scope.
    """
    registry = {
        "core-name": _registry_entry(ProcessRoleEnum.CORE, "trusted.Core"),
    }
    with patch(
        "snapper.application.process_manager.strategy_scope.get_registered_processes",
        return_value=registry,
    ):
        catalog = build_strategy_process_registry_catalog()

    with pytest.raises(
        StrategyScopeError,
        match="conflicting persisted process registry identities",
    ):
        classify_strategy_process(
            raw_role=ProcessRoleEnum.CORE,
            class_path="persisted.DifferentCore",
            raw_parameters={},
            registry_context=_registry_context(catalog, "core-name"),
        )

    classification = classify_strategy_process(
        raw_role=ProcessRoleEnum.CORE,
        class_path="persisted.DifferentCore",
        raw_parameters={},
        registry_context=_registry_context(catalog, "core-name"),
        conservative_read_projection=True,
    )

    assert classification.treat_as_strategy is False
    assert classification.registry_role is ProcessRoleEnum.CORE


def test_same_class_with_different_reference_metadata_fails_identity_check() -> None:
    """Scope metadata must agree when runtime modes share one class.

    Given: Primary and fallback strategy identities with conflicting metadata.
    When: Runtime classification compares their otherwise shared class.
    Then: It rejects the inconsistent registry identity.
    """
    shared_runtime = type("SharedStrategy", (), {})
    registry = {
        "primary": _registry_entry(
            ProcessRoleEnum.STRATEGY,
            "strategy.Shared",
            {"reviewer_public_id": "user"},
            shared_runtime,
        ),
        "fallback": _registry_entry(
            ProcessRoleEnum.STRATEGY,
            "strategy.Shared",
            {"operator_public_id": "operator"},
            shared_runtime,
        ),
    }
    with patch(
        "snapper.application.process_manager.strategy_scope.get_registered_processes",
        return_value=registry,
    ):
        catalog = build_strategy_process_registry_catalog()

    with pytest.raises(
        StrategyScopeError,
        match="conflicting persisted process registry identities",
    ):
        classify_strategy_process(
            raw_role=ProcessRoleEnum.STRATEGY,
            class_path="strategy.Shared",
            raw_parameters={"operator_public_id": "desk-a"},
            registry_context=_registry_context(catalog, "primary", "fallback"),
        )


def test_same_registry_identity_and_metadata_is_allowed() -> None:
    """Equivalent primary and fallback identities remain launchable.

    Given: Primary and fallback entries sharing class and scope metadata.
    When: Runtime classification compares both registry identities.
    Then: It accepts the strategy and preserves its reference metadata.
    """
    shared_runtime = type("SharedStrategy", (), {})
    metadata = {"reviewer_public_id": "user"}
    registry = {
        "primary": _registry_entry(
            ProcessRoleEnum.STRATEGY,
            "strategy.Shared",
            metadata,
            shared_runtime,
        ),
        "fallback": _registry_entry(
            ProcessRoleEnum.STRATEGY,
            "strategy.Shared",
            metadata,
            shared_runtime,
        ),
    }
    with patch(
        "snapper.application.process_manager.strategy_scope.get_registered_processes",
        return_value=registry,
    ):
        catalog = build_strategy_process_registry_catalog()

    classification = classify_strategy_process(
        raw_role=ProcessRoleEnum.STRATEGY,
        class_path="strategy.Shared",
        raw_parameters={"operator_public_id": "desk-a"},
        registry_context=_registry_context(catalog, "primary", "fallback"),
    )

    assert classification.treat_as_strategy is True
    assert classification.reference_identity_params == metadata


def test_registered_primary_with_matching_dynamic_class_path_is_allowed() -> None:
    """A primary name and exact registered dynamic path form one identity.

    Given: A primary strategy name and its exact registered class path.
    When: Runtime classification resolves the dynamic identity.
    Then: It accepts the process as a strategy.
    """
    registry = {
        "primary": _registry_entry(ProcessRoleEnum.STRATEGY, "strategy.Registered"),
    }
    with patch(
        "snapper.application.process_manager.strategy_scope.get_registered_processes",
        return_value=registry,
    ):
        catalog = build_strategy_process_registry_catalog()

    classification = classify_strategy_process(
        raw_role=ProcessRoleEnum.STRATEGY,
        class_path="strategy.Registered",
        raw_parameters={"operator_public_id": "desk-a"},
        registry_context=_registry_context(catalog, "primary"),
    )

    assert classification.treat_as_strategy is True


def test_conflicting_duplicate_class_roles_are_read_scoped_but_runtime_rejected() -> None:
    """A duplicate class cannot make runtime permission selection ambiguous.

    Given: Core and strategy registry entries sharing one class path.
    When: Runtime and conservative read classifications use one snapshot.
    Then: Runtime rejects the conflict while reads retain strategy scope.
    """
    registry = {
        "core": _registry_entry(ProcessRoleEnum.CORE, "shared.Process"),
        "strategy": _registry_entry(ProcessRoleEnum.STRATEGY, "shared.Process"),
    }
    with patch(
        "snapper.application.process_manager.strategy_scope.get_registered_processes",
        return_value=registry,
    ):
        catalog = build_strategy_process_registry_catalog()

    with pytest.raises(StrategyScopeError, match="conflicting persisted process registry roles"):
        classify_strategy_process(
            raw_role=ProcessRoleEnum.CORE,
            class_path="shared.Process",
            raw_parameters={"operator_public_id": "desk-a"},
            registry_context=_registry_context(catalog),
        )

    classification = classify_strategy_process(
        raw_role=ProcessRoleEnum.CORE,
        class_path="shared.Process",
        raw_parameters={"operator_public_id": "desk-a"},
        registry_context=_registry_context(catalog),
        conservative_read_projection=True,
    )

    assert classification.treat_as_strategy is True
    assert classification.registry_role is ProcessRoleEnum.STRATEGY


def test_persisted_strategy_cannot_override_trusted_non_strategy_runtime() -> None:
    """A strategy self-claim cannot weaken the actual runtime capability gate.

    Given: A persisted strategy role whose only trusted runtime role is core.
    When: Runtime and conservative read classifications use one snapshot.
    Then: Runtime rejects the mismatch while reads still scope the row.
    """
    registry = {
        "core": _registry_entry(ProcessRoleEnum.CORE, "core.Process"),
    }
    with patch(
        "snapper.application.process_manager.strategy_scope.get_registered_processes",
        return_value=registry,
    ):
        catalog = build_strategy_process_registry_catalog()

    with pytest.raises(StrategyScopeError, match="conflicting persisted process registry roles"):
        classify_strategy_process(
            raw_role=ProcessRoleEnum.STRATEGY,
            class_path="core.Process",
            raw_parameters={"operator_public_id": "desk-a"},
            registry_context=_registry_context(catalog, "core"),
        )

    classification = classify_strategy_process(
        raw_role=ProcessRoleEnum.STRATEGY,
        class_path="core.Process",
        raw_parameters={"operator_public_id": "desk-a"},
        registry_context=_registry_context(catalog, "core"),
        conservative_read_projection=True,
    )

    assert classification.treat_as_strategy is True
    assert classification.registry_role is ProcessRoleEnum.CORE


def test_conservative_read_projects_unregistered_strategy_shape() -> None:
    """Strategy-shaped rows remain scoped even without a registry identity.

    Given: A persisted core self-claim with the strategy I/O signature and no
        trusted registry match.
    When: Strict runtime and conservative read classifications run.
    Then: Runtime rejects the ambiguous launch while reads project STRATEGY
        and retain the parameter object for owner filtering.
    """
    parameters = {
        "inputs": ["candles.BTC-USD"],
        "outputs": ["signals.BTC-USD"],
        "operator_public_id": "desk-a",
    }
    catalog = build_strategy_process_registry_catalog({})

    with pytest.raises(
        StrategyScopeError,
        match="unable to classify persisted strategy process",
    ):
        classify_strategy_process(
            raw_role=ProcessRoleEnum.CORE,
            class_path="unregistered.Strategy",
            raw_parameters=parameters,
            registry_context=_registry_context(catalog),
        )

    classification = classify_strategy_process(
        raw_role=ProcessRoleEnum.CORE,
        class_path="unregistered.Strategy",
        raw_parameters=parameters,
        registry_context=_registry_context(catalog),
        conservative_read_projection=True,
    )

    assert classification.treat_as_strategy is True
    assert classification.parameters == parameters


def test_conservative_read_projects_registered_strategy_with_malformed_parameters() -> None:
    """A trusted strategy cannot fall back to raw CORE on malformed JSON shape.

    Given: A core row whose exact registry identity is STRATEGY but whose
        parameter container is a list.
    When: Strict runtime and conservative read classifications run.
    Then: Runtime rejects the launch while reads retain STRATEGY classification
        with an empty response-only parameter object.
    """
    registry = {
        "strategy": _registry_entry(ProcessRoleEnum.STRATEGY, "strategy.Process"),
    }
    catalog = build_strategy_process_registry_catalog(registry)

    with pytest.raises(
        StrategyScopeError,
        match="invalid persisted strategy parameters",
    ):
        classify_strategy_process(
            raw_role=ProcessRoleEnum.CORE,
            class_path="strategy.Process",
            raw_parameters=["malformed"],
            registry_context=_registry_context(catalog, "strategy"),
        )

    classification = classify_strategy_process(
        raw_role=ProcessRoleEnum.CORE,
        class_path="strategy.Process",
        raw_parameters=["malformed"],
        registry_context=_registry_context(catalog, "strategy"),
        conservative_read_projection=True,
    )

    assert classification.treat_as_strategy is True
    assert classification.parameters == {}


def test_catalog_groups_exact_duplicate_labels_without_mutation_api() -> None:
    """A full snapshot retains ambiguity and cannot be changed by consumers.

    Given: Active operators with one duplicate exact label.
    When: The read-projection catalogue is built.
    Then: Every public ID is retained and the mapping exposes no mutation API.
    """
    catalog = build_strategy_operator_catalog(
        [
            _operator("operator-a", "shared"),
            _operator("operator-b", "shared"),
            _operator("operator-c", "other"),
        ]
    )

    assert catalog.public_ids_by_label == {
        "shared": ("operator-a", "operator-b"),
        "other": ("operator-c",),
    }
    assert getattr(catalog.public_ids_by_label, "__setitem__", None) is None


def test_catalog_can_represent_an_empty_snapshot() -> None:
    """An empty active catalogue remains a valid immutable request snapshot.

    Given: No active operator rows.
    When: The read-projection catalogue is built.
    Then: It contains an empty label mapping.
    """
    catalog = build_strategy_operator_catalog([])

    assert catalog.public_ids_by_label == {}


def test_concrete_operator_id_is_returned_without_catalogue_membership() -> None:
    """Concrete IDs remain exact token-membership keys, including inactive IDs.

    Given: A concrete owner ID absent from the active catalogue.
    When: The owner is resolved for read projection.
    Then: The concrete ID is returned unchanged for token membership matching.
    """
    catalog = build_strategy_operator_catalog([])

    resolved = resolve_strategy_operator_public_id_from_catalog(
        {"operator_public_id": "operator-a"},
        catalog,
    )

    assert resolved == "operator-a"


@pytest.mark.parametrize(
    ("parameters", "expected"),
    [
        (None, False),
        (["not", "an", "object"], False),
        ({}, False),
        ({"operator_public_id": None}, False),
        ({"operator_public_id": "operator-a"}, False),
        ({"operator_public_id": "label:"}, False),
        ({"operator_public_id": "label:   "}, False),
        ({"operator_public_id": "label:desk-a"}, True),
    ],
)
def test_label_reference_detection_requires_a_non_blank_label(
    parameters: object,
    expected: bool,
) -> None:
    """Catalogue preloading occurs only for syntactically usable labels.

    Given: Missing, concrete, blank-label, and valid-label owner forms.
    When: Each form is inspected for catalogue requirements.
    Then: Only a non-blank ``label:`` reference requests a catalogue.
    """
    assert has_strategy_operator_label_reference(parameters) is expected


def test_non_mapping_strategy_parameters_fail_closed() -> None:
    """A persisted non-object parameter payload never reaches owner lookup.

    Given: A strategy row whose parameters were persisted as a JSON list.
    When: Read projection resolves its owning operator.
    Then: Resolution fails closed with a parameter-shape error.
    """
    catalog = build_strategy_operator_catalog([])

    with pytest.raises(StrategyScopeError, match="invalid persisted strategy parameters"):
        resolve_strategy_operator_public_id_from_catalog(["invalid"], catalog)


def test_unique_label_resolves_against_the_full_active_catalogue() -> None:
    """A unique active label resolves to its canonical public ID.

    Given: One active operator matching a persisted label reference.
    When: The owner is resolved from the request catalogue.
    Then: The operator's canonical public ID is returned.
    """
    catalog = build_strategy_operator_catalog([_operator("operator-a", "desk-a")])

    resolved = resolve_strategy_operator_public_id_from_catalog(
        {"operator_public_id": "label:desk-a"},
        catalog,
    )

    assert resolved == "operator-a"


@pytest.mark.parametrize(
    "parameters",
    [
        {},
        {"operator_public_id": None},
        {"operator_public_id": ""},
        {"operator_public_id": "   "},
    ],
)
def test_absent_non_string_and_blank_operator_ids_fail_closed(
    parameters: dict[str, object],
) -> None:
    """Malformed owner fields never become a visible scoped strategy.

    Given: An absent, non-string, empty, or whitespace-only owner field.
    When: Read projection resolves the owner.
    Then: Resolution fails closed with a strategy scope error.
    """
    catalog = build_strategy_operator_catalog([])

    with pytest.raises(StrategyScopeError, match="invalid strategy operator_public_id"):
        resolve_strategy_operator_public_id_from_catalog(parameters, catalog)


def test_blank_label_fails_closed() -> None:
    """A label reference with no non-whitespace name is invalid.

    Given: An owner using ``label:`` with a blank label.
    When: Read projection resolves the owner.
    Then: Resolution raises the specific invalid-label error.
    """
    catalog = build_strategy_operator_catalog([])

    with pytest.raises(StrategyLabelInvalidError, match="blank label reference"):
        resolve_strategy_operator_public_id_from_catalog(
            {"operator_public_id": "label:   "},
            catalog,
        )


def test_unknown_label_fails_closed() -> None:
    """A label absent from the active catalogue remains unresolved.

    Given: An owner label with no active catalogue match.
    When: Read projection resolves the owner.
    Then: Resolution raises the specific unresolved-label error.
    """
    catalog = build_strategy_operator_catalog([_operator("operator-a", "desk-a")])

    with pytest.raises(StrategyLabelUnresolvedError, match="no active operator"):
        resolve_strategy_operator_public_id_from_catalog(
            {"operator_public_id": "label:missing"},
            catalog,
        )


def test_globally_ambiguous_label_fails_closed() -> None:
    """Membership cannot disambiguate a label duplicated in the full catalogue.

    Given: Two active operators sharing the persisted owner label.
    When: Read projection resolves the owner before caller membership.
    Then: Resolution raises the specific ambiguous-label error.
    """
    catalog = build_strategy_operator_catalog(
        [
            _operator("operator-a", "shared"),
            _operator("operator-b", "shared"),
        ]
    )

    with pytest.raises(StrategyLabelAmbiguousError, match="matches 2 active operators"):
        resolve_strategy_operator_public_id_from_catalog(
            {"operator_public_id": "label:shared"},
            catalog,
        )
