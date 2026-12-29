"""Tests for built-in strategy visibility filtering (#1314)."""

import asyncio
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest

from snapper.application.process_manager.models import ProcessConfigModel
from snapper.application.process_manager.models import ProcessRegistryEntry
from snapper.application.process_manager.models import RegisterableProcess
from snapper.application.process_manager.registry import _PROCESS_REGISTRY
from snapper.application.process_manager.registry import register_process
from snapper.application.process_manager.registry import set_process_source_module
from snapper.application.process_manager.strategy_guard import StrategyExposure
from snapper.application.process_manager.strategy_visibility import find_hidden_strategy_names
from snapper.application.process_manager.strategy_visibility import find_hidden_template_names
from snapper.application.process_manager.strategy_visibility import is_builtin_registry_entry
from snapper.application.process_manager.strategy_visibility import is_builtin_source_module
from snapper.application.process_manager.strategy_visibility import is_builtin_strategy_config
from snapper.application.process_manager.strategy_visibility import is_hidden_candidate
from snapper.application.process_manager.strategy_visibility import (
    load_stored_process_configs_for_visibility,
)
from snapper.application.process_manager.strategy_visibility import parse_strategies_show_builtin
from snapper.application.process_manager.strategy_visibility import read_strategies_show_builtin
from snapper.application.process_manager.strategy_visibility import resolve_strategy_class_key
from snapper.application.process_manager.strategy_visibility import strategy_has_open_exposure
from snapper.application.process_manager.strategy_visibility import (
    validate_strategies_show_builtin_setting,
)
from snapper.core.types import ProcessLifecycleEnum
from snapper.core.types import ProcessRoleEnum
from snapper.data.repository import SQLAlchemyRepository
from snapper.strategies.base import BaseStrategy
from snapper.strategies.decorators import create_strategy_process as strategy_decorator
from snapper.strategies.factory import StrategyFactory
from snapper.strategies.process_wrapper import create_strategy_process as wrapper_create


class _DummyProcess(RegisterableProcess):
    """Minimal process stub for visibility registry tests."""

    async def start(self) -> None:
        """No-op start method."""


def _make_entry(
    *,
    role: ProcessRoleEnum = ProcessRoleEnum.STRATEGY,
    source_module: str | None = "snapper.strategies.rsi",
) -> ProcessRegistryEntry:
    """Build a ProcessRegistryEntry stub with an explicit pre-wrapper module."""
    return ProcessRegistryEntry(
        class_ref=_DummyProcess,
        class_path="snapper.strategies.process_wrapper.StrategyProcess",
        method="start",
        description="test",
        priority=50,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=role,
        tags=("strategy", "rsi"),
        parameters_model=None,
        parameters_schema=None,
        enabled=False,
        mode="thread",
        source_module=source_module,
    )


def _make_config(
    name: str,
    *,
    role: ProcessRoleEnum = ProcessRoleEnum.STRATEGY,
    enabled: bool = False,
    template: str | None = None,
    tags: tuple[str, ...] = (),
) -> ProcessConfigModel:
    """Build a ProcessConfigModel stub."""
    return ProcessConfigModel(
        name=name,
        enabled=enabled,
        mode="thread",
        class_path="snapper.strategies.process_wrapper.StrategyProcess",
        method="start",
        parameters={},
        role=role,
        template=template,
        tags=tags,
    )


def _make_strategy_cls(module_name: str) -> type[BaseStrategy]:
    """Construct a minimal BaseStrategy subclass assigned to ``module_name``."""
    return type(
        "FakeStrat",
        (BaseStrategy,),
        {
            "__module__": module_name,
            "REFERENCE_IDENTITY_PARAMS": {},
            "SEEDED_IDENTITY_PARAMS": (),
        },
    )


class TestParsingAndValidation:
    """Tests for parsing and validating ``strategies_show_builtin``."""

    def test_parse_boolean_and_string_tokens(self) -> None:
        """Explicit false tokens hide; missing or unknown tokens fail open to True."""
        assert parse_strategies_show_builtin(False) is False
        assert parse_strategies_show_builtin(True) is True
        assert parse_strategies_show_builtin("false") is False
        assert parse_strategies_show_builtin(" FALSE ") is False
        assert parse_strategies_show_builtin("0") is False
        assert parse_strategies_show_builtin("true") is True
        assert parse_strategies_show_builtin("1") is True
        assert parse_strategies_show_builtin("unexpected") is True
        assert parse_strategies_show_builtin(None) is True

    def test_validate_setting_tokens(self) -> None:
        """Valid boolean strings canonicalize; invalid values raise ValueError."""
        assert validate_strategies_show_builtin_setting(" TRUE ") == "true"
        assert validate_strategies_show_builtin_setting("1") == "true"
        assert validate_strategies_show_builtin_setting("False") == "false"
        assert validate_strategies_show_builtin_setting("0") == "false"
        with pytest.raises(ValueError, match="strategies_show_builtin"):
            validate_strategies_show_builtin_setting("maybe")

    def test_read_strategies_show_builtin_handles_missing_and_non_callable(self) -> None:
        """Absent settings service or missing getter defaults to True."""
        assert read_strategies_show_builtin(None) is True
        assert read_strategies_show_builtin(object()) is True
        svc = MagicMock()
        svc.get_setting.return_value = "false"
        assert read_strategies_show_builtin(svc) is False


class TestOriginClassification:
    """Tests for pre-wrapper module classification."""

    def test_is_builtin_source_module(self) -> None:
        """Only snapper.strategies and its submodules classify as built-in."""
        assert is_builtin_source_module(None) is False
        assert is_builtin_source_module("") is False
        assert is_builtin_source_module("snapper.strategies") is True
        assert is_builtin_source_module("snapper.strategies.rsi") is True
        assert is_builtin_source_module("snapper.strategies.process_wrapper") is False
        assert is_builtin_source_module("snapper.strategies_extra.foo") is False
        assert is_builtin_source_module("strategies.h11_trend_vol25") is False

    def test_late_registered_mounted_wrapper_stays_visible(self) -> None:
        """Keep wrapper entries visible when registered before their target class.

        Given: create_strategy_process runs before StrategyFactory knows the class.
        When: A mounted class is later registered under that strategy key.
        Then: Both template and configured strategy fail open and stay visible.
        """
        proc_name = "_test_late_mounted_wrapper"
        class_key = "_TestLateMountedStrategy"
        mounted_cls = _make_strategy_cls("strategies.late_mounted")
        try:
            wrapper_create(proc_name, class_key, {"name": "late"})
            entry = _PROCESS_REGISTRY[proc_name]
            cfg = _make_config(
                "late_inst",
                template=proc_name,
                tags=("strategy", class_key.lower()),
            )
            assert is_builtin_registry_entry(entry) is False
            assert is_builtin_strategy_config(cfg, _PROCESS_REGISTRY, {}) is False

            StrategyFactory.STRATEGY_CLASSES[class_key] = mounted_cls
            assert is_builtin_registry_entry(entry) is False
            assert (
                is_builtin_strategy_config(cfg, _PROCESS_REGISTRY, StrategyFactory.STRATEGY_CLASSES)
                is False
            )
        finally:
            _PROCESS_REGISTRY.pop(proc_name, None)
            StrategyFactory.STRATEGY_CLASSES.pop(class_key, None)

    def test_is_builtin_registry_entry(self) -> None:
        """Non-strategy roles stay visible; source_module beats wrapper class_ref."""
        assert is_builtin_registry_entry(_make_entry(role=ProcessRoleEnum.CORE)) is False
        assert (
            is_builtin_registry_entry(_make_entry(source_module="snapper.strategies.rsi")) is True
        )
        assert is_builtin_registry_entry(_make_entry(source_module="strategies.ny_orb")) is False
        entry_no_source = _make_entry(source_module=None)
        assert is_builtin_registry_entry(entry_no_source) is False

    def test_decorator_and_wrapper_record_pre_wrapper_source_module(self) -> None:
        """Mounted strategies keep their own module; wrapper fallback uses StrategyFactory."""
        saved_reg = dict(_PROCESS_REGISTRY)
        saved_cls = dict(StrategyFactory.STRATEGY_CLASSES)
        try:
            mounted_cls = _make_strategy_cls("strategies.custom_mounted")
            strategy_decorator("test_mounted_strat", {})(mounted_cls)
            assert (
                _PROCESS_REGISTRY["test_mounted_strat"].source_module == "strategies.custom_mounted"
            )
            assert is_builtin_registry_entry(_PROCESS_REGISTRY["test_mounted_strat"]) is False

            builtin_cls = _make_strategy_cls("snapper.strategies.sample_builtin")
            StrategyFactory.STRATEGY_CLASSES["SampleBuiltin"] = builtin_cls
            wrapper_create("test_builtin_strat", "SampleBuiltin", {})
            assert (
                _PROCESS_REGISTRY["test_builtin_strat"].source_module
                == "snapper.strategies.sample_builtin"
            )
            assert is_builtin_registry_entry(_PROCESS_REGISTRY["test_builtin_strat"]) is True

            wrapper_create("test_unknown_strat", "UnregisteredStrategy", {})
            assert (
                _PROCESS_REGISTRY["test_unknown_strat"].source_module
                == "snapper.strategies.process_wrapper"
            )

            @register_process("test_direct_proc", role=ProcessRoleEnum.CORE)
            class _DirectProc(RegisterableProcess):
                async def start(self) -> None:
                    """No-op."""

            assert _PROCESS_REGISTRY["test_direct_proc"].source_module == _DirectProc.__module__
            set_process_source_module("does_not_exist", "strategies.ignored")
        finally:
            _PROCESS_REGISTRY.clear()
            _PROCESS_REGISTRY.update(saved_reg)
            StrategyFactory.STRATEGY_CLASSES.clear()
            StrategyFactory.STRATEGY_CLASSES.update(saved_cls)

    def test_is_builtin_strategy_config_exact_lookup_order(self) -> None:
        """Name beats template; ambiguous tag collisions stay unknown and visible."""
        registry = {
            "builtin_tmpl": _make_entry(source_module="snapper.strategies.macd"),
            "mounted_tmpl": _make_entry(source_module="strategies.h11"),
        }
        classes: dict[str, type[BaseStrategy]] = {
            "BuiltinTag": _make_strategy_cls("snapper.strategies.rsi"),
            "MountedTag": _make_strategy_cls("strategies.custom"),
            "DupCase": _make_strategy_cls("snapper.strategies.rsi"),
            "dupcase": _make_strategy_cls("strategies.custom"),
        }
        assert resolve_strategy_class_key(("strategy", "builtintag"), classes) == "BuiltinTag"
        assert resolve_strategy_class_key(("strategy", "dupcase"), classes) is None
        assert resolve_strategy_class_key(("strategy", "missing"), classes) is None
        assert (
            is_builtin_strategy_config(
                _make_config("core", role=ProcessRoleEnum.CORE), registry, classes
            )
            is False
        )
        assert (
            is_builtin_strategy_config(
                _make_config("my_macd", template="builtin_tmpl"), registry, classes
            )
            is True
        )
        assert (
            is_builtin_strategy_config(
                _make_config("my_h11", template="mounted_tmpl"), registry, classes
            )
            is False
        )
        assert (
            is_builtin_strategy_config(
                _make_config("mounted_tmpl", template="builtin_tmpl"), registry, classes
            )
            is False
        )
        assert (
            is_builtin_strategy_config(
                _make_config("builtin_tmpl", template="mounted_tmpl"), registry, classes
            )
            is True
        )
        assert is_builtin_strategy_config(_make_config("builtin_tmpl"), registry, classes) is True
        assert (
            is_builtin_strategy_config(
                _make_config("tag_builtin", tags=("strategy", "builtintag")), registry, classes
            )
            is True
        )
        assert (
            is_builtin_strategy_config(
                _make_config("tag_mounted", tags=("strategy", "mountedtag")), registry, classes
            )
            is False
        )
        assert (
            is_builtin_strategy_config(
                _make_config("tag_ambiguous", tags=("strategy", "dupcase")), registry, classes
            )
            is False
        )
        assert (
            is_builtin_strategy_config(
                _make_config("unknown_strat", tags=("strategy", "unknown")), registry, classes
            )
            is False
        )


class TestExposureAndHiddenSets:
    """Tests for active/open-exposure guards and hidden name computation."""

    @pytest.mark.asyncio
    async def test_load_stored_configs_handles_missing_and_error(self) -> None:
        """Non-SQLAlchemy repo returns None; read errors fail safe to None."""
        assert await load_stored_process_configs_for_visibility(None) is None
        repo = MagicMock(spec=SQLAlchemyRepository)
        with patch(
            "snapper.application.process_manager.strategy_visibility.read_current_process_configs",
            AsyncMock(return_value={"s1": {"role": "strategy"}}),
        ):
            assert await load_stored_process_configs_for_visibility(repo) == {
                "s1": {"role": "strategy"}
            }
        with patch(
            "snapper.application.process_manager.strategy_visibility.read_current_process_configs",
            AsyncMock(side_effect=RuntimeError("db down")),
        ):
            assert await load_stored_process_configs_for_visibility(repo) is None

    @pytest.mark.asyncio
    async def test_strategy_has_open_exposure_guards(self) -> None:
        """Paper strategies return False; errors and live exposure return True."""
        repo = MagicMock(spec=SQLAlchemyRepository)
        assert await strategy_has_open_exposure(None, "s1", {}) is True
        assert await strategy_has_open_exposure(repo, "s1", None) is True
        assert await strategy_has_open_exposure(repo, "missing", {}) is True

        stored = {"s1": {"role": "strategy"}}
        with patch(
            "snapper.application.process_manager.strategy_visibility.read_live_configs",
            AsyncMock(return_value=[]),
        ):
            assert await strategy_has_open_exposure(repo, "s1", stored) is False

        with (
            patch(
                "snapper.application.process_manager.strategy_visibility.read_live_configs",
                AsyncMock(return_value=[{"role": "strategy"}]),
            ),
            patch(
                "snapper.application.process_manager.strategy_visibility.read_exposure",
                AsyncMock(return_value=StrategyExposure()),
            ),
        ):
            assert await strategy_has_open_exposure(repo, "s1", stored) is False

        with (
            patch(
                "snapper.application.process_manager.strategy_visibility.read_live_configs",
                AsyncMock(return_value=[{"role": "strategy"}]),
            ),
            patch(
                "snapper.application.process_manager.strategy_visibility.read_exposure",
                AsyncMock(return_value=StrategyExposure(holdings={"ETH-EUR": "0.1"})),
            ),
        ):
            assert await strategy_has_open_exposure(repo, "s1", stored) is True

        with patch(
            "snapper.application.process_manager.strategy_visibility.read_live_configs",
            AsyncMock(side_effect=RuntimeError("timeout")),
        ):
            assert await strategy_has_open_exposure(repo, "s1", stored) is True

    @pytest.mark.asyncio
    async def test_find_hidden_strategy_and_template_names(self) -> None:
        """Only idle flat built-ins are hidden; active/exposed/mounted stay shown."""
        registry = {
            "builtin_idle": _make_entry(source_module="snapper.strategies.rsi"),
            "builtin_exposed": _make_entry(source_module="snapper.strategies.macd"),
            "mounted_idle": _make_entry(source_module="strategies.h11"),
        }
        classes: dict[str, type[BaseStrategy]] = {}
        assert find_hidden_template_names(registry, show_builtin=True) == []
        assert find_hidden_template_names(registry, show_builtin=False) == [
            "builtin_exposed",
            "builtin_idle",
        ]
        items = [
            (_make_config("builtin_idle"), False),
            (_make_config("builtin_exposed"), False),
            (_make_config("builtin_idle_on", template="builtin_idle", enabled=True), False),
            (_make_config("builtin_idle_run", template="builtin_idle"), True),
            (_make_config("mounted_idle"), False),
        ]
        assert (
            is_hidden_candidate(
                items[0][0],
                running=False,
                show_builtin=True,
                registry=registry,
                strategy_classes=classes,
            )
            is False
        )
        assert (
            await find_hidden_strategy_names(
                items,
                show_builtin=True,
                registry=registry,
                strategy_classes=classes,
                repository=None,
            )
            == set()
        )
        repo = MagicMock(spec=SQLAlchemyRepository)
        with (
            patch(
                "snapper.application.process_manager.strategy_visibility.load_stored_process_configs_for_visibility",
                AsyncMock(return_value={"builtin_idle": {}, "builtin_exposed": {}}),
            ),
            patch(
                "snapper.application.process_manager.strategy_visibility.strategy_has_open_exposure",
                AsyncMock(side_effect=lambda _r, name, _s: name == "builtin_exposed"),
            ),
        ):
            hidden = await find_hidden_strategy_names(
                items,
                show_builtin=False,
                registry=registry,
                strategy_classes=classes,
                repository=repo,
            )
        assert hidden == {"builtin_idle"}

    @pytest.mark.asyncio
    async def test_find_hidden_strategy_names_keeps_unchecked_visible_on_budget_timeout(
        self,
    ) -> None:
        """Shared exposure timeout stops scanning multi-candidate chains and keeps all visible."""
        registry = {
            "builtin_a": _make_entry(source_module="snapper.strategies.rsi"),
            "builtin_b": _make_entry(source_module="snapper.strategies.macd"),
        }
        items = [(_make_config("builtin_a"), False), (_make_config("builtin_b"), False)]
        repo = MagicMock(spec=SQLAlchemyRepository)
        scanned: list[str] = []

        async def _slow_exposure(_r: object, name: str, _s: object) -> bool:
            """Record candidate order and exceed the shortened shared budget."""
            scanned.append(name)
            await asyncio.sleep(0.2)
            return False

        with (
            patch(
                "snapper.application.process_manager.strategy_visibility._VISIBILITY_EXPOSURE_BUDGET_S",
                0.03,
            ),
            patch(
                "snapper.application.process_manager.strategy_visibility.load_stored_process_configs_for_visibility",
                AsyncMock(return_value={"builtin_a": {}, "builtin_b": {}}),
            ),
            patch(
                "snapper.application.process_manager.strategy_visibility.strategy_has_open_exposure",
                _slow_exposure,
            ),
        ):
            hidden = await find_hidden_strategy_names(
                items,
                show_builtin=False,
                registry=registry,
                strategy_classes={},
                repository=repo,
            )
        assert hidden == set()
        assert scanned == ["builtin_a"]
